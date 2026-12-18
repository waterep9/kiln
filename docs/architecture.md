# Kiln 架构说明

本文档说明 Kiln 的分层职责、数据模型、核心状态机、事务与一致性边界、安全模型以及关键取舍。阅读顺序建议：分层总览 → 触发事务 → 执行器协议与围栏 → 缓存与产物 → 安全与可观测性 → 取舍与限制。

## 1. 分层与依赖方向

| 层 | 模块 | 职责 | 不做什么 |
| --- | --- | --- | --- |
| 接口层 | `api.py` | HTTP 路由、Bearer/`X-Runner-Token` 鉴权、作用域守卫、严格请求体模型、大小限制与计时中间件、错误码映射、lifespan 装配 sweeper | 不写 SQL、不判断领域规则 |
| 领域层 | `store.py` | 所有业务不变量：版本化、触发、状态机、租约、缓存、产物、幂等、总览；每个方法一个写事务或一组只读查询 | 不感知 HTTP 细节 |
| 领域辅助 | `spec.py`, `security.py`, `blobs.py`, `clock.py`, `ids.py` | spec 编译/路径 glob、密钥摘要/作用域/令牌桶/审计链/幂等存取、内容寻址 blob、可注入时钟、ID 生成 | 无可变共享状态（除令牌桶内部锁） |
| 执行器 | `runner.py`, `cli.py` | 拉取式 runner 协议客户端与命令行入口（serve/seed/verify/runner） | 不直接访问数据库 |
| 基础设施 | `db.py`, `metrics.py`, `static/index.html`, `seed.py` | SQLite 连接与写事务、手写 Prometheus 文本、无构建控制台、演示数据 | — |

依赖方向单向：`api → store → {spec, security, blobs, metrics, db}`，`runner → api (HTTP)`，测试既可以直接构造 `Store` 做领域测试，也可以通过 `TestClient` 走完整 HTTP 链路。

```mermaid
flowchart LR
    subgraph API["api.py"]
        direction TB
        R["路由 / 请求模型"] --> G["auth() 作用域 + _authenticate 限流"]
        G --> IDEM["parse_idem"]
    end
    subgraph CORE["store.py"]
        direction TB
        P["流水线/版本"] --> T["触发事务"]
        T --> J["作业状态机"]
        J --> L["租约/围栏"]
        L --> CA["缓存 staging→promote"]
        L --> AR["产物上传/下载"]
        SW["sweep()"] --> J
    end
    API --> CORE
    CORE --> SPEC["spec.py"]
    CORE --> SEC["security.py"]
    CORE --> BLOB["blobs.py"]
    CORE --> DB["db.py (SQLite WAL)"]
    CORE --> MET["metrics.py"]
```

## 2. 数据模型

建表语句在 `src/kiln/db.py`（全部 `CREATE TABLE IF NOT EXISTS`，启动时执行）。

| 表 | 关键列 | 说明 |
| --- | --- | --- |
| `meta` | key, value | 元信息 |
| `api_keys` | id, name, prefix, digest, scopes_json, revoked_at | 只存 sha256 摘要；`resolve_token` 按前缀查候选再常数时间比较摘要 |
| `pipelines` | id, project, name, description, default_branch, concurrency_json, latest_version_no | 唯一 `(project, name)`；并发组配置存 JSON |
| `pipeline_versions` | id, pipeline_id, version_no, spec_json, sha256, levels_json, jobs_json, actor | **只追加**；`(pipeline_id, version_no)` 唯一；spec 内容指纹与最新版本相同返回 409 |
| `runs` | id, pipeline_id, version_id, version_no, commit_sha, branch, changed_paths_json, priority, status, reason, superseded_by, retry_of | 触发时钉住版本号与版本行；记录触发快照 |
| `jobs` | id, run_id, position, name, level, needs_json, commands_json, required_labels_json, caches_json, artifacts_json, paths_json, timeout_sec, max_attempts, attempt, fence, lease_token, runner_id, lease_until, not_before, status, exit_code, tests_json, note, queued_at, started_at, finished_at | DAG 节点实例；`idx_jobs_queue(status, not_before)` 服务领取，`idx_jobs_runner(runner_id, status)` 服务心跳/容量，`idx_jobs_lease(status, lease_until)` 服务回收 |
| `runners` | id, name, labels_json, capacity, lease_sec, token_prefix, token_digest, last_heartbeat, registered_at | 注册时返回一次性明文令牌 |
| `job_logs` | job_id, attempt, seq, text, ts | 唯一 `(job_id, attempt, seq)`；`seq` 必须从 1 连续递增 |
| `cache_entries` | id, pipeline_id, name, branch, sha256, size, last_used_at, created_at | 物理条目，按 `(pipeline_id, name, branch)` 索引 |
| `cache_pointers` | pipeline_id, name, branch, entry_id | 当前生效指针，`(pipeline_id, name, branch)` 唯一 |
| `cache_staging` | job_id, name, sha256, size | 作业进行中保存的暂存，成功时提升，失败/取消/过期时删除 |
| `artifacts` | id, run_id, job_id, name, sha256, size, created_at | `(run_id, name)` 语义上唯一（同名替换时旧 blob 引用减一） |
| `idempotency` | key, method, path, body_sha256, status_code, body_json, created_at | 与业务写入同事务；键 + 方法 + 路径 + 请求指纹共同定位 |
| `audit` | id, ts, actor, action, target, detail_json, prev_hash, hash | 追加式哈希链 |

## 3. 请求生命周期

```mermaid
sequenceDiagram
    participant C as 客户端
    participant M as BodyLimit/Timing 中间件
    participant A as auth()
    participant S as Store
    participant D as SQLite(写事务)
    participant B as BlobStore
    C->>M: HTTP 请求
    M->>A: 读取 Content-Length，必要时截断检查
    A->>D: 查 api_keys（只读连接）+ 令牌桶 limit=1
    A-->>A: require(*scopes)（或 admin/*）
    alt 执行器协议
        A->>D: resolve_runner_token + 路径 runner_id 一致性校验
    end
    A->>S: 领域方法
    S->>D: with db.write(): BEGIN IMMEDIATE ... COMMIT
    S->>B: 事务外读/写 blob（写前校验租约）
    S-->>C: JSON 结果（201/200 等）
    M-->>C: 追加 X-Kiln-Duration-Ms 与指标
```

- `db.py` 为每个线程缓存一个 `sqlite3.Connection`（`check_same_thread=False`），写操作统一经 `db.write()` 上下文管理器获取进程级 `RLock` + `BEGIN IMMEDIATE`，可嵌套（内层复用同一事务）；读走独立只读连接。`PRAGMA journal_mode=WAL` 只在初始化时设置一次，`synchronous=NORMAL` 必须在每个连接上设置（SQLite 是 per-connection 设置）。
- 事务内不做文件删除：缓存淘汰、产物替换产生的待删 sha 列表在提交后调用 `_cleanup_blobs`，按全库引用计数（`cache_entries`、`cache_staging`、`artifacts`）决定是否真正 unlink，避免「事务回滚但文件已删」。
- 严格请求模型继承 `StrictModel`（`ConfigDict(strict=True)`），422 响应统一为 `{"error":"validation_error","detail":[{loc,msg,type}]}`；领域校验失败抛 `Invalid` 同样映射 422，但 `error="invalid"`。

## 4. 触发事务

`Store.trigger(actor, pipeline_id, payload, idem)` 全部在单个写事务内完成：

1. 校验 `commit_sha`（7–64 位小写十六进制）、`branch`、`changed_paths`（去重、拒绝绝对路径/反斜杠/`..`）、`priority`（0–9）。
2. 若带 `Idempotency-Key`，先用 `(key, method, path, body_sha256)` 查 `idempotency`；命中直接返回原响应体并置 `Idempotent-Replay: true`。同键不同请求指纹（或不同路径/方法）不匹配已有记录 → 409。
3. 解析目标版本：未指定 `version_no` 取流水线最新版本；指定则必须是该流水线的既有版本（否则 404）。**版本号和版本行在此时被钉住**。
4. 并发组检查（`group_by = pipeline | branch`）：
   - 存在同组 `queued/running` 运行且 `cancel_in_progress=false` → 409 `conflict`，`detail.active_runs` 列出现有运行；
   - `cancel_in_progress=true` → 对每个活跃运行调用 `_cancel_run(..., reason="superseded", superseded_by=新run_id)`：running 作业被置 `cancelled`、`fence+1`、清空 `lease_token/lease_until/runner_id`；`queued/blocked/awaiting_approval` 作业同样取消；随后新运行继续创建。
5. 按钉住的版本创建 `runs` 行与全部 `jobs` 行：
   - 路径过滤：对每个声明了 `paths` 的作业，若触发请求携带 `changed_paths` 且没有任何路径匹配其 glob，则作业初始为 `skipped`；未携带 `changed_paths` 时不做过滤（保守全跑）。`paths` 为空的作业始终参与。
   - 入口状态推导：无 `needs` 的作业：审批门 → `awaiting_approval`，否则 `queued`（`queued_at = now`）；有 `needs` 的作业 → `blocked`。
   - 若版本内所有作业都因路径过滤变为 `skipped`，运行立即置为 `success`（`finished_at = now`），否则 `queued`。
   - 写审计 `run.triggered`、指标 `kiln_runs_triggered_total`，并将完整 run detail 存入幂等表（同事务）。
6. 提交后返回 run detail。

`rerun` 复用同一版本、commit、branch、changed_paths、priority 调用 `_do_trigger`，并记录 `retry_of=原 run_id`；同样受当前并发组规则约束。

### 路径 glob 语义（`spec.py`）

- `*` 匹配任意非 `/` 字符序列；`?` 匹配单个非 `/` 字符；`**` 跨目录匹配任意字符（含 `/`）；`**/` 前缀可匹配零层目录。
- 完整 anchor：模式必须匹配整个路径；`.` 与 `..` 等非法模式在编译 spec 时被拒绝（fail-closed）。
- `paths` 过滤只在**触发时**求值一次，不随后续更新变化；运行详情返回 `changed_paths` 供追溯。

## 5. 作业状态机与 DAG 推进

```mermaid
stateDiagram-v2
    [*] --> blocked: 有 needs
    [*] --> queued: 入口作业(普通)
    [*] --> awaiting_approval: 入口作业(审批门)
    [*] --> skipped: 路径过滤不匹配
    blocked --> queued: 所有 needs 成功
    blocked --> cancelled: 上游失败/取消/顶替/租约过期
    queued --> running: runner claim(fence+1, attempt+1, 签发lease_token)
    queued --> cancelled: 取消/顶替/上游失败
    awaiting_approval --> queued: approve（通过即满足该节点）
    awaiting_approval --> failed: reject（级联取消下游）
    awaiting_approval --> cancelled: 取消/顶替
    running --> success: complete exit_code=0
    running --> queued: complete 失败且 attempt<max_attempts（退避 not_before）
    running --> failed: complete 失败且尝试耗尽 / 租约过期且无重试
    running --> cancelled: 取消/顶替（fence+1 清租约）
```

- **解除阻塞**：任一作业进入终态（`success/failed/cancelled`）后 `_recompute_run` 重算整个运行：`blocked` 作业在其所有 `needs` 均为 `success` 时变为 `queued`（或审批门理论不会出现在有 needs 的位置，但仍按状态处理）；如果任一 `needs` 为 `failed/cancelled`，该作业转为 `cancelled` 且 `note="upstream_failed"`（若它之前是 `queued` 也取消，防止继续消耗执行器）。
- **审批门**：`approve` 只对 `awaiting_approval` 作业有效（否则 409）。`decision=approve` → 作业直接 `success`（记录 `note`、`finished_at`，写审计 `job.approved`）；`reject` → `failed`，并级联取消全部下游。审批需要 `approve` 作用域，审计记录操作者。
- **运行终态推导**：所有作业都进入终态后，存在 `failed/cancelled` 则运行 `failed`（若全为 cancelled 且非失败导致则 `cancelled`，具体由 `_recompute_run` 统一规则处理），全部 `success/skipped` 则 `success`；`finished_at` 只在进入终态时写入。运行结束时对所有仍 `queued/blocked/running` 的作业做清理（理论上不会残留 running，因为外部取消会推进 fence）。
- **sweep 回收**：后台 sweeper 每 `KILN_SWEEP_INTERVAL` 秒调用 `store.sweep()`，查找 `status='running' AND lease_until < now` 的作业：
  - 若 `attempt < max_attempts`：退回 `queued`，`not_before = now + backoff * 2^(attempt-1)`，`fence+1`，清空租约与 runner_id，记录 `job.lease_expired`（`requeued=true`）；
  - 否则：`failed`，`exit_code=NULL`，`note="lease_expired"`，`finished_at=now`，级联取消下游，写审计。
  - 同时把 `last_heartbeat` 超时的执行器判为离线（overview/列表按心跳与租约计算在线数）。

## 6. 执行器协议与围栏

```mermaid
sequenceDiagram
    participant R as runner
    participant A as API
    participant S as Store
    R->>A: POST /api/runners (runners:write)
    A-->>R: runner_id + runner_token（仅一次）
    loop
        R->>A: POST /api/runners/{rid}/heartbeat (X-Runner-Token)
        A->>S: 续约执行器与其 running 作业 lease_until
        R->>A: POST /api/runners/{rid}/claim
        A->>S: BEGIN IMMEDIATE; 选标签匹配且 not_before<=now 的作业
        S-->>R: jobs[{job_id,fence,lease_token,commands,caches,artifacts,...}]
        R->>R: 执行 command（超时 exit 124）
        R->>A: POST .../logs {fence,lease_token,seq,text}
        R->>A: POST .../cache/{name}/restore|save
        R->>A: POST .../artifacts/{name}
        R->>A: POST .../complete {fence,lease_token,exit_code,tests,note}
        A->>S: 校验租约三元组 -> 状态转换/重试/提升缓存
    end
```

- **领取**（`runner_claim`）：在写事务内更新 `last_heartbeat`，统计该 runner 名下 `running` 作业数，剩余容量 = `capacity - running`（可被 `max_jobs` 再裁剪）；候选集为 `status='queued' AND not_before <= now AND run.status IN ('queued','running')`，按 `run.priority DESC, job.queued_at ASC, job.rowid ASC` 排序（同毫秒入队时行号保证 FIFO，避免随机 ID 破坏顺序）。逐个检查 `required_labels ⊆ runner.labels`，对匹配者：`attempt+1`、`fence+1`、生成一次性 `lease_token`、`lease_until = now + lease_sec`、`status='running'`，run 若为 `queued` 则置 `running` 并写 `started_at`。每次领取写审计 `job.claimed` 并递增 `kiln_jobs_claimed_total`。
- **租约校验**（`_check_lease`）：作业必须存在、属于当前 runner、`status='running'` 且 `fence` 与 `lease_token` 同时匹配；否则抛 `LeaseLost`（409，`error="lease_lost"`，`detail.reason` 精确给出 `job_not_found / job_{status} / runner_mismatch / fence_mismatch / token_mismatch` 等原因）。`complete`、`logs`、`cache restore/save`、`artifact upload` 全部先过此检查。
- **日志**：`append_log` 要求 `seq == 当前最大 seq + 1`（从 1 开始），乱序返回 409 并在 `detail` 给出 `expected_seq`；单条文本有长度限制。日志表唯一约束 `(job_id, attempt, seq)` 兜底。
- **完成**（`complete_job`）：`exit_code=0` 为成功：写入 `tests_json`（归一化 total/passed/failed/skipped/duration_ms 等）与 note，`finished_at=now`；**同一事务内**把该作业所有 `cache_staging` 条目提升为正式缓存并推进指针，随后删除 staging，再重算运行。失败时：先删除该作业的全部 staging；若 `attempt < max_attempts`，更新为 `queued`、`exit_code`/`tests_json`/`note`、`queued_at=now`、`not_before=now + retry_backoff * 2^(attempt-1)`、`fence+1`、清 lease，写 `job.retry_scheduled`；否则 `failed` + `finished_at`，写 `job.failed`。两种情况都会触发 `_recompute_run` 级联下游。
- **心跳**：`runner_heartbeat` 更新 runner 的 `last_heartbeat`，并把该 runner 名下所有 `running` 作业的 `lease_until` 延长为 `now + lease_sec`（不改变 fence/attempt）。这允许长作业通过心跳续约，而失联执行器会在租约到期后被 sweeper 回收。
- **runner 客户端**（`runner.py`）：`RunnerClient` 禁用环境代理（`trust_env=False`），循环心跳 → 领取 → 在工作目录执行命令 → 逐行分块（约 3800 字符切分，保证 seq 连续）上传日志 → 还原缓存 zip → 保存缓存 zip → 上传声明产物 → `complete`。任何接口返回 409 `lease_lost` 时抛 `LeaseLostSignal` 放弃当前作业并继续轮询。命令超时杀进程并返回退出码 124，交由服务端按 `exit_code` 判定失败/重试。

## 7. 缓存与产物

### 7.1 分支缓存

- 命名空间：`(pipeline_id, name, branch)`。`restore_cache` 先查当前分支的指针；未命中且 `branch != pipeline.default_branch` 时回退默认分支指针，并在响应里标 `fallback=true`（若默认分支也无条目则 `hit=false`）。命中时读取 blob、校验 sha256，更新 `last_used_at`，返回 `sha256/size/data_b64`（超限拒绝）。
- `save_cache` 只校验租约与声明（作业 spec 的 `caches` 中包含该 name）、数据大小，然后写入**新 blob** 并在 `cache_staging` upsert 一条记录；此时不会触碰 `cache_entries/cache_pointers`，其他运行看不到这份缓存。
- `_promote_cache`：作业成功时在同一事务内为 staging 记录写 `cache_entries` 行（同内容可复用已有条目），把 `cache_pointers` 指向新条目，并调用 `_evict_cache` 做配额与版本裁剪：保留最近 `cache_keep_versions - 1` 个历史版本（当前指针不在此列），超过 `cache_quota_bytes` 时按 `last_used_at` 淘汰最久未用条目（被指针引用的当前版本优先保留，必要时连带移除指针）。被淘汰条目的 sha 收集起来，提交后 `_cleanup_blobs` 在引用计数为 0 时删除文件。
- 失败、取消、顶替与租约过期都会 `DELETE FROM cache_staging WHERE job_id=?`；sweep 对过期作业同样清理 staging。

### 7.2 内容寻址产物

- `BlobStore(root)` 以 `sha256[:2]/sha256` 布局存储；`put` 先写临时文件并 `os.replace`，`get` 读回时重算 sha256，不匹配或缺失抛 `BlobCorrupted`（HTTP 500，`error="blob_corrupted"`）。
- `upload_artifact`：先解析 base64（受 `KILN_MAX_ARTIFACT_BYTES` 限制）、校验租约、`BlobStore.put`，再在事务内重新校验租约（防止上传期间被取消/顶替）；同名产物在同一个 run 内替换时，旧记录的 sha 进入清理列表，事务提交后按引用计数处理。产物只在作业 `running` 且租约有效时可写；取消后的迟到上传 409。
- 下载接口返回原始字节并带 `X-Content-Sha256`、`Content-Disposition: attachment`、`X-Content-Type-Options: nosniff`。

## 8. 安全模型

- **API Key**：`sk_<8hex>.<24hex>`；数据库只存 `prefix` 与 `sha256(whole_token)`，校验时按前缀取候选后常数时间比较摘要；`revoked_at` 非空即拒绝（401）。bootstrap 管理员令牌写入 `KILN_TOKEN_FILE`（0600，Windows 忽略 chmod 失败）。
- **Runner 令牌**：`rk_<8hex>.<secret>` 同构存储；`runner_auth` 校验令牌存在且未吊销，并要求 URL 中的 `{runner_id}` 与令牌归属一致，否则 403；执行器请求单独使用 `runner:{runner_id}` 的令牌桶。
- **作用域**：`read`, `trigger`, `cancel`, `approve`, `pipelines:write`, `runners:write`, `audit:read`, `metrics:read`, `admin`, `*`。`Principal.has()` 为「或」语义；`admin/*` 隐式全权。未知作用域创建时直接 403。
- **限流**：`TokenBucket(capacity, refill_per_sec)`，按 key_id（或 runner）独立计数；拒绝时抛 429，`Retry-After` 由 `retry_after` 向上取整且受中间件/异常处理器写入响应头；同时递增 `kiln_rate_limited_total{key=...}`。
- **请求体上限**：`BodyLimitMiddleware` 依据 `KILN_MAX_BODY_BYTES`，Content-Length 超限早退 413；无 Content-Length 或长度不实的情况下在读取阶段再次检查（流式累计）后 413。
- **幂等**：只对触发接口启用；键、方法、路径、规范化请求体 sha256 与业务写入同事务提交。重放直接返回首次的 201 响应体（状态码与 body 持久化在 `idempotency` 表），并加 `Idempotent-Replay: true`。
- **审计哈希链**：`hash = sha256(prev_hash | ts | actor | action | target | detail_json)`，`prev_hash` 首条为 `"genesis"`；`ts` 落库为 `round(ts, 6)` 的浮点数，校验时用落库值按同样格式拼接；`verify_audit_chain` 逐条重算并返回 `{ok, checked, head_hash}`，断链时 `{ok:false, broken_at, checked, expected?, actual?}`。`/api/audit/verify` 与 `kiln.cli verify` 使用同一实现。

## 9. 可观测性

- `MetricRegistry` 手写 Prometheus 文本格式：计数器（`kiln_runs_triggered_total`、`kiln_jobs_claimed_total`、`kiln_jobs_completed_total{result}`、`kiln_job_retries_total`、`kiln_http_requests_total{method,path,status}`、`kiln_http_request_duration_ms_sum/count`、`kiln_rate_limited_total{key}`、缓存命中/未命中/淘汰等）与 gauge（`kiln_jobs_running`、`kiln_jobs_queued`、`kiln_runners_online`、`kiln_runs_active` 等）。`/metrics` 需要 `metrics:read` 作用域。
- `/api/overview` 提供流水线/运行/作业状态统计、在线执行器、缓存条目与占用、产物数量、待审批数量、最近运行等，控制台首页直接消费它。
- `TimingMiddleware` 读取 `scope["app"].state.metrics` 并记录请求耗时与状态码；`/healthz` 返回时间与 `worker_running` 便于存活探测。

## 10. 关键取舍与失效模式

| 决策 | 收益 | 代价 / 失效模式 |
| --- | --- | --- |
| SQLite 单写事务 + 进程写锁 | 领域不变量极易写成原子操作；测试无需外部服务 | 写吞吐受单进程限制；多实例部署需更换存储并引入分布式锁 |
| 拉取式 runner + 租约 | 无长连接、天然容忍执行器重启 | 作业是「至少一次」语义；重复执行风险由脚本幂等性承担；租约过期后旧执行器若仍在跑，其结果会被 `lease_lost` 拒绝 |
| `fence + lease_token` 双令牌 | 迟到上报不可能覆盖新状态 | 每次状态推进都要显式递增 fence 并清空租约，代码路径需保持一致（已由测试覆盖） |
| 缓存 staging→promote | 失败构建不污染缓存 | 每次保存多一次 blob 写入与清理；取消/过期路径都要删 staging |
| 内容寻址 + 引用计数清理 | 天然去重，读取可校验完整性 | 引用计数查询在事务外做，极端并发下可能延迟清理文件，但不会产生错误读（读取总是重新校验 sha） |
| 幂等表存完整响应体 | 重放与首次响应字节一致 | 响应体较大时存储放大；仅覆盖触发接口 |
| 严格类型模型 | 边界清晰，拒绝静默强转 | 客户端必须发送正确 JSON 类型（例如不能把整数写成字符串） |
| 路径过滤在触发时求值 | 运行行为可追溯、不随流水线修改漂移 | 触发方需提供准确的 `changed_paths`；缺失时保守全跑 |

### 故障场景速查

- **执行器失联**：心跳停止 → 租约到期 → sweeper 重排或判失败；旧执行器恢复后任何上报 409 `lease_lost`。
- **用户取消与并发组顶替**：running 作业 fence 递增且清空租约，后续 complete/log/cache/artifact 全部 409；下游作业级联 `cancelled`。
- **缓存/产物 blob 损坏**：读取时重算 sha256 失败 → 500 `blob_corrupted`，不返回脏字节。
- **审计被改写**：`/api/audit/verify` 返回 `ok=false` 与 `broken_at`。
- **服务端进程重启**：所有状态在 SQLite 中；WAL 恢复后 sweeper 继续回收过期租约；进程内令牌桶计数清零，需要重新预热。
- **后台线程被关闭**（`KILN_WORKER=0`）：所有状态机与租约校验仍然有效，只是过期租约不会被自动回收（需要手动触发领取前先等租约过期或重启开启）。

## 11. 测试策略

- **领域单测**（`test_spec.py`, `test_pipelines.py`, `test_dag.py`, `test_cache_artifacts.py`, `test_runners.py`）：注入 `ManualClock` 精确推进时间，测试版本去重/回滚为新版本、DAG 编译与环、路径 glob、缓存回退与提升、租约过期、重试退避、围栏校验、blob 篡改与清理。
- **HTTP/安全测试**（`test_security_api.py`）：`TestClient` 覆盖鉴权、作用域、严格类型 422、限流 429、请求体 413、幂等重放/冲突、审计篡改检测、`/metrics` 与 `/overview`。
- **并发测试**（`test_concurrency.py`）：多线程共享同一 `Store`/数据库验证领取不重复、并发 complete 与 cancel 状态一致、缓存提升与产物替换的引用计数一致、并发同键幂等只落一次。
- **种子与演练**（`test_seed.py`、`scripts/scenarios.py`）：种子输出结构、审计链完整；真实 HTTP 进程上的 60 项端到端/故障断言，含真实 `kiln.cli runner` 子进程。
