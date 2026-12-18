# Kiln — 持续集成构建流水线平台

Kiln 是一个可本地运行、单进程部署的 CI/CD 构建编排平台：用不可变版本描述流水线 DAG，由拉取式（pull）runner 领取作业并以租约 + 围栏令牌上报状态；作业支持路径过滤、重试退避、人工审批门、分支级缓存与内容寻址产物；平台自身提供 API Key 作用域、幂等触发、令牌桶限流、审计哈希链、Prometheus 指标和原生 JS 单页控制台。

> 选题定位：CI/CD 构建流水线（与近期项目「动态配置中心、风控决策、数据目录、渐进发布、备份恢复、注册发现、推荐」在业务域上不重叠）。

![总览面板](docs/console-overview.png)

## 解决什么问题

传统 CI 的常见痛点在这套代码里都有对应的领域机制：

| 痛点 | Kiln 的做法 |
| --- | --- |
| 改流水线定义后历史构建结果不可复现 | 流水线定义按 `spec` 内容去重、版本号单调递增、版本不可变；运行钉住触发时的 `version_no` |
| 执行器失联后作业永久卡在 running | runner 领取作业获得租约（`lease_until`）；后台 sweeper 回收过期租约：可重试则退避重排，否则判失败并留审计 |
| 旧执行器迟到上报覆盖新结果 | 每次领取递增 `fence` 并签发一次性 `lease_token`；complete/log/cache/artifact 全部校验 `runner + fence + lease_token`，不匹配返回 `409 lease_lost` |
| 失败作业污染缓存 | 缓存保存只进入 `cache_staging`，作业**成功**时在同一事务内提升为正式条目并移动分支指针，失败/取消/过期全部丢弃 |
| 特性分支从零构建 | 缓存按 `(pipeline, name, branch)` 寻址，特性分支未命中时回退默认分支并标注 `fallback=true` |
| 重复提交产生重复构建 | `Idempotency-Key` 与业务写入同事务落库，键相同且请求体指纹相同重放原结果（`Idempotent-Replay: true`），指纹不同返回 409 |
| 产物被静默篡改 | 内容寻址 blob 存储（`sha256` 分片目录）；读取时重算摘要，不匹配或缺失抛 `BlobCorrupted`（500） |
| 审计日志可被悄悄改写 | 追加式哈希链 `sha256(prev_hash|ts|actor|action|target|detail_json)`，对落库字符串直接重算校验 |

## 核心能力

- **版本化流水线 DAG**：`pipelines` 保存元数据与并发组配置；`pipeline_versions` 只追加；`compile_spec` 在写入前完成校验（环检测带路径、自依赖、重名、审批门禁配命令/重试/缓存/产物、路径 glob 语法等），并计算 `levels` 与拓扑序。
- **运行与作业状态机**：`blocked → queued / awaiting_approval / cancelled`、`queued → running → success / failed /（可重试）queued`；失败级联取消下游（`note=upstream_failed`）；审批门 `approve / reject` 驱动状态转换；`changes` 路径过滤可将无关键目录变更的作业置为 `skipped`，全部跳过时运行立即成功。
- **拉取式 runner 协议**：注册后获得一次性 `rk_` 令牌；`claim` 按优先级 → 入队时间 → rowid 取作业；心跳续约执行器与其名下作业；支持标签匹配、容量上限、租约 TTL、日志顺序校验（`seq` 必须连续）、测试摘要、退出码与重试退避（`backoff * 2^(attempt-1)`）。仓库自带 `kiln.cli runner` 守护进程执行真实 shell 命令、回传日志、打包/还原缓存、上传产物。
- **分支缓存与配额**：分支指针 + 历史版本保留（`KILN_CACHE_KEEP_VERSIONS`）；超配额按 `last_used_at` LRU 淘汰；命中/回退/保存/淘汰全走事务与围栏校验。
- **内容寻址产物**：按大小与数量限制上传；同名产物替换时旧 blob 引用计数归零后在事务提交外清理；下载带 `X-Content-Sha256` 与 `Content-Disposition`，读取时校验完整性。
- **并发组**：`group_by = none | pipeline | branch`，`cancel_in_progress` 决定冲突时是 409 拒绝还是顶替前序运行（`reason=superseded`，记录 `superseded_by`；待审批的运行也会被顶替）。
- **安全与治理**：API Key 只存 `sha256` 摘要、明文仅创建时返回一次；作用域 `read / trigger / cancel / approve / pipelines:write / runners:write / audit:read / metrics:read / admin / *`；按 key 与 runner 各自独立的令牌桶限流（429 + `Retry-After`）；请求体大小上限（413）；严格类型模型拒绝隐式强转；审计哈希链与校验接口。
- **可观测性**：手写 Prometheus 文本指标（HTTP 计数/延迟、触发、领取、完成、重试、限流、队列与在线执行器 gauge 等）；`/healthz`；`/api/overview` 汇总；结构化错误响应。
- **单页控制台**：原生 JS 无构建依赖，包含总览、流水线、运行（DAG 分列 + 日志 + 产物 + 审批/取消/重跑）、执行器、缓存与产物、审计链校验；支持 `?token=&view=&id=&pipeline=&job=` 深链。

## 架构分层

```mermaid
flowchart TB
    subgraph Client["调用方"]
        UI["原生 JS 控制台<br/>src/kiln/static/index.html"]
        CLI["kiln.cli serve / seed / verify"]
        RUNNER["kiln.cli runner 守护进程"]
        OPS["运维：/metrics /healthz"]
    end

    subgraph API["接口层 src/kiln/api.py"]
        MW["BodyLimitMiddleware / TimingMiddleware"]
        AUTH["鉴权·作用域·限流·幂等解析<br/>security.py"]
        ROUTES["FastAPI 路由<br/>/api/*"]
        ERR["错误映射 KilnError → HTTP"]
    end

    subgraph DOMAIN["领域层"]
        STORE["Store（单写事务编排）<br/>src/kiln/store.py"]
        SPEC["spec.py 编译与校验<br/>DAG/环/路径 glob"]
        RUNCLI["runner.py<br/>拉取·执行·日志·缓存·产物"]
        SEED["seed.py 演示数据"]
    end

    subgraph INFRA["基础设施"]
        DB["db.py SQLite WAL<br/>线程局部连接 + 写锁 + BEGIN IMMEDIATE"]
        BLOB["blobs.py 内容寻址存储"]
        SEC["security.py 密钥/审计/幂等"]
        MET["metrics.py 手写 Prometheus"]
        SWEEP["Sweeper 后台线程<br/>回收过期租约"]
    end

    UI --> MW --> ROUTES
    CLI --> STORE
    RUNNER --> MW
    OPS --> MW
    ROUTES --> AUTH --> STORE
    ROUTES --> ERR
    STORE --> SPEC
    STORE --> DB
    STORE --> BLOB
    STORE --> SEC
    ROUTES --> SEC
    ROUTES --> MET
    STORE --> MET
    SWEEP --> STORE
```

更详细的分层职责、状态机、事务边界与时序见 [docs/architecture.md](docs/architecture.md)。

## 快速开始

环境要求：Python 3.10+（开发验证使用 3.12），无需外部数据库或消息队列。

```bash
python -m venv .venv
# Windows: .venv\Scripts\python.exe    Linux/macOS: .venv/bin/python
pip install -e ".[dev]"

# 1) 写入演示数据（4 条流水线、10 次运行、3 个执行器、5 个密钥角色、缓存与产物、审计链）
python -m kiln.cli seed --db data/kiln.db --blob-dir data/blobs --token-file data/admin.token

# 2) 启动服务
python -m kiln.cli serve --db data/kiln.db --blob-dir data/blobs --host 127.0.0.1 --port 8080
# 等价于：
# PYTHONPATH=src python -m uvicorn kiln.api:create_app --factory --host 127.0.0.1 --port 8080
```

打开 <http://127.0.0.1:8080/>，把 `data/admin.token` 里的 bootstrap 管理员令牌粘贴到登录框即可进入控制台；演示数据还会生成 `data/demo_tokens.json`（不同作用域的演示密钥，**仅用于本地演示**）。

常用环境变量：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `KILN_DB` | `data/kiln.db` | SQLite 文件路径 |
| `KILN_BLOB_DIR` | `data/blobs` | 内容寻址 blob 根目录 |
| `KILN_TOKEN_FILE` | `data/admin.token` | bootstrap 管理员令牌落盘位置（也用于 CLI） |
| `KILN_WORKER` | `1` | `0/false/no` 关闭租约回收后台线程 |
| `KILN_SWEEP_INTERVAL` | `0.2` | sweeper 巡检间隔（秒） |
| `KILN_RETRY_BACKOFF` | `0.25` | 重试基础退避（秒） |
| `KILN_RATE_CAPACITY` / `KILN_RATE_REFILL` | `1200` / `600` | 每个 key / runner 的令牌桶容量与每秒回填 |
| `KILN_MAX_BODY_BYTES` | `8388608` | 请求体上限（字节），超限 413 |
| `KILN_CACHE_KEEP_VERSIONS` | `5` | 每条缓存保留的历史版本数（另加当前指针） |
| `KILN_CACHE_QUOTA_BYTES` | `10485760` | 单流水线缓存总配额，超限 LRU 淘汰 |
| `KILN_MAX_CACHE_BYTES` | `2097152` | 单次缓存保存上限 |
| `KILN_MAX_ARTIFACT_BYTES` | `4194304` | 单次产物上传上限 |

### 运行真实执行器

```bash
# 注册一个执行器（admin 或 runners:write 作用域），响应里的 runner_token 只返回一次
curl -s -X POST http://127.0.0.1:8080/api/runners \
  -H "Authorization: Bearer $(cat data/admin.token)" -H 'Content-Type: application/json' \
  -d '{"name":"local-runner","labels":["linux"],"capacity":2,"lease_sec":30}'

# 启动守护进程：轮询领取 -> 执行 commands -> 回传日志 -> 还原/保存缓存 -> 上传产物 -> complete
python -m kiln.cli runner --base-url http://127.0.0.1:8080 \
  --runner-id <runner_id> --token <runner_token> --workdir data/runner-work --poll 0.2
```

`runner` 用 shell 执行作业命令（Windows 下为 `cmd /c`），默认超时写入退出码 124；判定 `409 lease_lost` 时放弃当前作业，不覆盖已被顶替/取消的结果。

## API 文档

完整 OpenAPI 文档在服务启动后的 `/docs` 与 `/openapi.json`。以下为关键约定。

### 鉴权

- 管理/触发 API：`Authorization: Bearer sk_<8hex>.<secret>`。密钥明文只在 `POST /api/keys` 时返回一次，库里只存 SHA-256 摘要与前缀；吊销立即生效（`DELETE /api/keys/{id}`）。
- 执行器协议：`X-Runner-Token: rk_<8hex>.<secret>`，只能访问路径中 `runner_id` 等于自己的接口，否则 403。
- 作用域按「或」语义匹配；`admin` 与 `*` 隐式拥有全部权限。
- 统一错误体：`{"error":"<code>","message":"<中文说明>","detail":{...}}`；常见 `error`：`unauthorized(401)`、`forbidden(403)`、`not_found(404)`、`conflict(409)`、`lease_lost(409)`、`rate_limited(429)`、`payload_too_large(413)`、`invalid(422)`、`validation_error(422)`、`blob_corrupted(500)`。

### 接口总览

| 方法 | 路径 | 作用域 / 令牌 | 说明 |
| --- | --- | --- | --- |
| GET | `/healthz` | 无 | 存活、版本、服务端时间、worker 是否运行 |
| GET | `/metrics` | `metrics:read` | Prometheus 文本指标 |
| GET | `/` | 无 | 单页控制台 |
| POST | `/api/keys` | `admin` | 创建 API Key（`name`, `scopes`） |
| GET | `/api/keys` | `admin` | 列出密钥（不含明文与摘要） |
| DELETE | `/api/keys/{key_id}` | `admin` | 吊销密钥（重复吊销 409） |
| POST | `/api/pipelines` | `pipelines:write` | 创建流水线并编译 v1（`project`, `name`, `spec`, 可选 `concurrency` 等） |
| GET | `/api/pipelines` | `read` | 流水线列表（含最新版本与统计） |
| GET | `/api/pipelines/{id}` | `read` | 详情：最新 spec + 版本历史 |
| PUT | `/api/pipelines/{id}/spec` | `pipelines:write` | 提交新版本；同内容 409，返回 `version_no` |
| PATCH | `/api/pipelines/{id}` | `pipelines:write` | 修改描述/默认分支/并发组（`concurrency`） |
| GET | `/api/pipelines/{id}/versions/{n}` | `read` | 读取不可变版本 |
| GET | `/api/pipelines/{id}/cache` | `read` | 缓存指针与条目历史 |
| POST | `/api/pipelines/{id}/trigger` | `trigger` | 触发运行；支持 `Idempotency-Key` |
| GET | `/api/runs` | `read` | 运行列表（`pipeline_id/status/branch/commit_sha/limit/offset`） |
| GET | `/api/runs/{run_id}` | `read` | 运行详情（DAG 作业、进度、产物） |
| POST | `/api/runs/{run_id}/cancel` | `cancel` | 取消运行（`reason`）：递增 running 作业 fence 并清租约，级联下游 |
| POST | `/api/runs/{run_id}/rerun` | `trigger` | 以原版本与提交重跑一次新运行 |
| POST | `/api/runs/{run_id}/jobs/{job_id}/approve` | `approve` | 审批门作业：`{"decision":"approve"|"reject","note":""}` |
| GET | `/api/runs/{run_id}/jobs/{job_id}/logs` | `read` | 作业日志（`attempt`, `after`, `limit`） |
| GET | `/api/runs/{run_id}/artifacts` | `read` | 运行产物元数据 |
| GET | `/api/artifacts/{id}/download` | `read` | 下载产物字节（带 `X-Content-Sha256`） |
| POST | `/api/runners` | `runners:write` | 注册执行器（`name`, `labels`, `capacity`, `lease_sec`） |
| GET | `/api/runners` | `read` | 执行器列表（在线状态、容量、心跳） |
| POST | `/api/runners/{rid}/heartbeat` | runner 令牌 | 续约执行器与其名下 running 作业 |
| POST | `/api/runners/{rid}/claim` | runner 令牌 | 领取就绪作业（可选 `max_jobs`） |
| POST | `/api/runners/{rid}/jobs/{jid}/complete` | runner 令牌 | 上报结果（`fence`, `lease_token`, `exit_code`, `tests`, `note`） |
| POST | `/api/runners/{rid}/jobs/{jid}/logs` | runner 令牌 | 追加日志（`fence`, `lease_token`, `seq`, `text`；`seq` 需连续） |
| POST | `/api/runners/{rid}/jobs/{jid}/cache/{name}/restore` | runner 令牌 | 还原缓存（返回 `hit/fallback/sha256/data_b64`） |
| POST | `/api/runners/{rid}/jobs/{jid}/cache/{name}/save` | runner 令牌 | 暂存缓存（`data_b64`，作业成功时提升） |
| POST | `/api/runners/{rid}/jobs/{jid}/artifacts/{name}` | runner 令牌 | 上传产物（`data_b64`） |
| GET | `/api/overview` | `read` | 总览统计 |
| GET | `/api/audit` | `audit:read` | 审计记录（`limit/action/target`） |
| GET | `/api/audit/verify` | `audit:read` | 校验审计哈希链（断链返回 `ok:false, broken_at`） |

### 流水线 spec

```json
{
  "jobs": [
    {"name": "docs", "paths": ["docs/**", "*.md"], "commands": ["echo docs"]},
    {"name": "build", "required_labels": ["linux"], "caches": ["npm"],
     "artifacts": ["dist"], "retries": 1, "timeout_sec": 600, "commands": ["npm ci", "npm run build"]},
    {"name": "test", "needs": ["build"], "required_labels": ["linux"], "caches": ["npm"], "commands": ["npm test"]},
    {"name": "package", "needs": ["build", "test"], "artifacts": ["bundle"], "commands": ["tar -czf bundle.tgz dist"]},
    {"name": "deploy", "needs": ["package"], "approval": true}
  ]
}
```

- 字段：`name`、`needs`（前置作业）、`commands`、`required_labels`、`paths`（触发路径过滤 glob：`*` 不跨 `/`，`**` 跨目录，支持 `**/` 零层前缀）、`retries`（额外尝试次数，`max_attempts = retries + 1`）、`timeout_sec`、`approval`（人工审批门，不许配置命令/重试/缓存/产物/路径）、`caches`、`artifacts`。
- 并发组写法：`"concurrency": {"group_by": "branch", "cancel_in_progress": true}`（也可 `pipeline` 或 `none`；`none` 不允许 `cancel_in_progress=true`）。

### 请求示例

```bash
TOKEN=$(cat data/admin.token)
AUTH="Authorization: Bearer $TOKEN"

# 触发（幂等重放会带 Idempotent-Replay: true）
curl -s -X POST http://127.0.0.1:8080/api/pipelines/<pipeline_id>/trigger \
  -H "$AUTH" -H 'Content-Type: application/json' -H 'Idempotency-Key: req-20261218-001' \
  -d '{"commit_sha":"9f3c2ab4d1","branch":"main","changed_paths":["src/app.py"],"version_no":1}'

# 执行器领取与完成（注意 fence 与 lease_token 必须来自最近一次 claim）
curl -s -X POST http://127.0.0.1:8080/api/runners/<rid>/claim \
  -H "X-Runner-Token: <runner_token>" -H 'Content-Type: application/json' -d '{}'

curl -s -X POST http://127.0.0.1:8080/api/runners/<rid>/jobs/<jid>/complete \
  -H "X-Runner-Token: <runner_token>" -H 'Content-Type: application/json' \
  -d '{"fence":1,"lease_token":"<token>","exit_code":0,"tests":{"total":210,"passed":208,"failed":0,"skipped":2}}'

# 审批门
curl -s -X POST http://127.0.0.1:8080/api/runs/<run_id>/jobs/<job_id>/approve \
  -H "$AUTH" -H 'Content-Type: application/json' -d '{"decision":"approve","note":"release ok"}'
```

## 测试与验证结果

以下为本机（Windows，Python 3.12）实测结果：

| 项目 | 命令 | 结果 |
| --- | --- | --- |
| 单元/集成测试 | `python -m pytest tests` | 363 passed，1 条 Starlette/httpx 弃用告警（约 47s） |
| 静态检查 | `python -m pyflakes src scripts tests` | 0 告警 |
| HTTP 故障/端到端演练 | `python scripts/scenarios.py ...` | 60/60 项通过（含真实 runner 子进程、审计篡改检测），详见下 |
| 基础压测 | `python scripts/bench.py ...` | 9 档 0 错误，结果见下表 |
| 打包验证 | `pip install --no-build-isolation --target ...` | 非可编辑安装包含 `static/index.html` 与 `kiln` 入口脚本 |

### `scripts/scenarios.py` 覆盖的 60 项断言

1. 健康检查与鉴权（无令牌/伪造令牌 401）
2. 流水线建模、DAG 编译、非法 spec 422、同 spec 409、版本不可变、只读密钥不能触发 403
3. 触发与幂等重放、同键异体 409、版本钉住、路径过滤（docs 跳过 / build 就绪 / 下游阻塞）、缺字段 422
4. 执行器注册与一次性令牌、错误令牌 401、他人令牌 403、标签不匹配不领取、日志乱序 409、过期 fence 409
5. 缓存暂存 / 作业失败丢弃暂存 / 退避后重新领取（attempt=2、fence 递增）/ 成功后才提升缓存指针
6. 产物上传与下载字节、sha256 校验
7. 审批门：只读密钥审批 403、批准后运行成功、结束后取消 409
8. 特性分支 build 成功、新分支回退命中默认分支缓存（`fallback=true`）
9. 取消运行：running 作业变 cancelled、迟到 complete/log 均 409 `lease_lost`
10. 租约过期：短租约 runner 领取后由 sweeper 判失败（无重试）并留痕；过期后上报 409
11. 并发组：同分支新提交顶替旧运行（`superseded` + `superseded_by`）、不同分支互不影响、互斥组第二次触发 409
12. 密钥吊销后 401、总览统计、Prometheus 指标、审计链校验、控制台 HTML
13. 真实 `kiln.cli runner` 子进程：执行 shell 命令、回传日志（"hello from kiln runner"）、上传 `report.txt` 且下载内容一致
14. 直接篡改 SQLite 中一条审计记录后 `/api/audit/verify` 返回 `ok=false` 且 `broken_at` 指向被改记录

> 演练建议对**独立实例**运行（脚本会创建 `qa/*` 流水线）；`--db` 的最后一项会故意改坏一条审计记录，请在一次性库上执行或运行前重新 `seed`。

### 基础压测（Windows 单进程回环，4 秒测量窗口，0 错误）

`read` = 总览/流水线/运行列表/执行器/运行详情混合；`cycle` = 触发→领取→完成闭环；`logs` = 每作业 60 条日志的完整闭环。

| 场景 | 并发 1 | 并发 4 | 并发 8 |
| --- | --- | --- | --- |
| read（req/s，p50 / p99） | 823.5，1.11 / 2.42 ms | 848.2，4.44 / 9.75 ms | 446.5，21.21 / 28.81 ms |
| cycle（req/s，cycles，p50 / p99） | 522.8，876，1.65 / 9.60 ms | 699.0，1156，4.99 / 18.10 ms | 668.2，1077，10.45 / 27.35 ms |
| logs（req/s，cycles，p50 / p99） | 677.2，54，1.31 / 3.00 ms | 1008.0，84，3.46 / 16.53 ms | 913.5，80，7.48 / 24.88 ms |

解读：所有请求 0 错误；吞吐在数百到一千 req/s 量级、延迟随并发线性上升，符合单进程 Python + SQLite 的 GIL/同机客户端竞争特征，而不是锁竞争（同一实例上 `cycle` 的 8 并发吞吐保持稳定）。`read` 在 8 并发下降明显，是因为响应体更大（列表 JSON 序列化）且与压测客户端共享同一台机器 CPU；生产化多实例与连接池化不在本项目当前目标内。

## 设计取舍

1. **SQLite WAL + 线程局部连接 + 进程级写锁 + `BEGIN IMMEDIATE`**，而不是引入 Postgres/Redis/Kafka。收益是单文件、零外部依赖、事务边界清晰（触发、领取、完成、取消、缓存提升等都在一个写事务内完成）；代价是写吞吐受单进程串行化限制，扩展需要替换存储层。
2. **拉取式 runner 而不是中心推送**：执行器主动 `claim`，平台不需要维护执行器连接，丢包/重启只会延迟而不会丢作业；配合租约 TTL 和 sweeper 实现至少一次执行 + 围栏防覆盖。命令执行由 runner 负责，平台不托管构建环境。
3. **围栏令牌三元校验**（`runner_id + fence + lease_token`）：取消、重试、过期回收、并发组顶替都会推进 `fence` 或清空 `lease_token`，任何迟到上报都必然 409，避免用时间戳猜测新旧。
4. **缓存两阶段（staging → promote）**：保存动作与作业结果解耦，只有成功的作业才改变缓存指针；缺点是多一张 staging 表和清理逻辑，换来失败构建不污染缓存。
5. **内容寻址 + 引用计数清理**：blob 以 sha256 命名天然去重；淘汰缓存条目/替换产物时把待删 sha 列表带到事务外统一按引用计数清理，避免在事务内做文件删除导致长事务与不一致。
6. **路径过滤只在触发时求值**：`changed_paths` 缺失时保守全跑，避免「不知道改了什么却跳过作业」；glob 语义在 `spec.py` 中自实现并测试（`*` 不跨 `/`、`**` 跨目录、`**/` 可匹配零层）。
7. **并发组用数据库状态直接判定**：`trigger` 事务内查询同组活跃运行，互斥冲突返回 409，顶替则把前序运行标记取消并级联，同时记录 `superseded_by` 便于追溯；不依赖外部锁服务。
8. **严格请求模型（Pydantic strict）**：拒绝 `"0"→0`、`true→1` 这类隐式转换，宁可 422 也不静默解释错误输入；配合请求体大小中间件保证边界。
9. **审计链对落库字符串直接哈希**：避免重新序列化 JSON 的键序/浮点差异导致误报；`/api/audit/verify` 与 `kiln.cli verify` 共享同一校验实现。
10. **控制台无构建链**：单体 `index.html` 原生 JS + fetch，零 npm 依赖，便于离线运行和作为架构演示；复杂交互（如 DAG 画布）不是当前重点。

## 项目结构

```
kiln/
├─ src/kiln/
│  ├─ api.py            # FastAPI 应用、路由、严格请求模型、中间件、错误映射、后台 sweeper 装配
│  ├─ store.py          # 领域核心：流水线/运行/作业/执行器/缓存/产物/幂等/总览
│  ├─ spec.py           # spec 编译校验、DAG、路径 glob
│  ├─ security.py       # API Key、作用域、令牌桶、审计哈希链、执行器令牌、幂等存取
│  ├─ blobs.py          # 内容寻址 blob 存储（sha256 校验）
│  ├─ db.py             # SQLite 连接/写事务/建表
│  ├─ runner.py         # 执行器客户端（拉取、shell 执行、日志、缓存 zip、产物上传）
│  ├─ metrics.py        # 手写 Prometheus 文本指标
│  ├─ seed.py           # 演示数据
│  ├─ cli.py            # serve / seed / verify / runner
│  ├─ errors.py / clock.py / ids.py
│  └─ static/index.html # 单页控制台
├─ tests/               # pytest：spec / pipelines / dag / runners / cache_artifacts / security_api / seed / concurrency
├─ scripts/scenarios.py # 60 项 HTTP 故障与端到端演练（含真实 runner 子进程）
├─ scripts/bench.py     # 基础压测：read / cycle / logs
├─ docs/architecture.md # 架构与状态机详解
├─ docs/console-*.png   # 控制台截图
├─ Dockerfile / docker-compose.yml / Makefile
```

## Docker 与部署

```bash
docker compose up --build
# 或
docker build -t kiln-ci .
docker run --rm -p 8080:8080 -v "$PWD/data:/app/data" kiln-ci
```

- 容器内以非 root 用户运行，数据目录挂载 `/app/data`；首次启动 `ensure_bootstrap_admin` 会在该目录生成 `data/admin.token`（权限 0600，控制台登录用）。
- 说明：本机开发环境没有可用的 Docker 守护进程，**镜像与 compose 未在本机实机运行**；已做的是 `docker-compose.yml` YAML 结构校验与 `pip install --no-build-isolation --target` 的打包验证（确认 `static/` 随包安装），容器首次启动请以实际日志为准。
- 水平扩展需要替换 SQLite 与本地 blob 目录为共享存储，当前版本目标是单节点可验证的完整领域实现。

## 已知限制

- 单进程 SQLite：写操作串行，压测吞吐受 GIL 限制；未实现多副本/高可用。
- runner 以执行宿主 shell 命令为信任边界，平台不提供沙箱隔离；请只在可信环境注册执行器。
- 缓存条目以 zip 形式回传，未做服务端解包校验，只校验整包 sha256；runner 侧解包由 `RunnerClient` 完成。
- 令牌桶状态在进程内，重启后清零；多实例部署需要外置限流。
- 演示与演练用的 `demo_tokens.json`、`admin.token` 不要提交到版本库或用于生产。

## License

MIT
