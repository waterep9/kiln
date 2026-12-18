"""HTTP 端到端演练：真实起服务后按剧本逐项校验（含真实 runner 子进程）。

用法：
    python scripts/scenarios.py --base-url http://127.0.0.1:8080 --token-file data/admin.token \
        --db data/kiln.db [--no-runner]

说明：
* 服务端建议用 `KILN_RETRY_BACKOFF=0.2` 启动，重试等待更短；
* `--db` 用于最后一项审计篡改检测（会改坏一条审计记录，放在最后）；
* 使用 `qa/scn-*` 前缀与时间戳后缀，不会与种子数据冲突。
"""

from __future__ import annotations

import argparse
import base64
import os
import secrets
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


class Scenario:
    def __init__(self, base_url: str, token: str) -> None:
        self.client = httpx.Client(base_url=base_url.rstrip("/"), timeout=20.0, trust_env=False)
        self.token = token
        self.passed = 0
        self.failed = 0
        self.failures: list[str] = []

    def auth(self, token: str | None = None) -> dict:
        return {"Authorization": f"Bearer {token or self.token}"}

    def check(self, name: str, cond: bool, detail: str = "") -> None:
        if cond:
            self.passed += 1
            print(f"  [PASS] {name}")
        else:
            self.failed += 1
            self.failures.append(name)
            print(f"  [FAIL] {name} {detail}")

    def req(self, method: str, path: str, expect: int | None = None, token: str | None = None,
            headers: dict | None = None, **kwargs):
        h = self.auth(token)
        if headers:
            h.update(headers)
        r = self.client.request(method, path, headers=h, **kwargs)
        if expect is not None and r.status_code != expect:
            raise RuntimeError(f"{method} {path} 期望 {expect}，实际 {r.status_code}: {r.text[:300]}")
        return r

    def jreq(self, method: str, path: str, expect: int = 200, **kwargs):
        return self.req(method, path, expect=expect, **kwargs).json()

    def close(self) -> None:
        self.client.close()


def section(title: str) -> None:
    print(f"\n== {title}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--token-file", default="data/admin.token")
    parser.add_argument("--db", default="", help="服务使用的 SQLite 文件（用于最后的审计篡改检测）")
    parser.add_argument("--workdir", default="data/scenario-runner")
    parser.add_argument("--no-runner", action="store_true")
    args = parser.parse_args()

    token = Path(args.token_file).read_text(encoding="utf-8").strip()
    s = Scenario(args.base_url, token)
    tag = secrets.token_hex(2)
    project = "qa"
    t0 = time.time()

    def make_pipeline(name: str, jobs: list[dict], **extra) -> dict:
        payload = {"project": project, "name": f"{name}-{tag}", "spec": {"jobs": jobs}}
        payload.update(extra)
        return s.jreq("POST", "/api/pipelines", expect=201, json=payload)

    def trigger(pid: str, commit: str, branch: str = "main", headers: dict | None = None,
                token: str | None = None, **extra) -> httpx.Response:
        payload = {"commit_sha": commit, "branch": branch}
        payload.update(extra)
        return s.req("POST", f"/api/pipelines/{pid}/trigger", json=payload,
                     headers=headers, token=token)

    def register(name: str, labels: list[str], capacity: int = 1, lease_sec: float = 30.0) -> dict:
        return s.jreq("POST", "/api/runners", expect=201, json={
            "name": f"{name}-{tag}", "labels": labels, "capacity": capacity, "lease_sec": lease_sec,
        })

    def rhead(runner: dict) -> dict:
        return {"X-Runner-Token": runner["runner_token"]}

    def claim(runner: dict, max_jobs: int | None = None) -> list[dict]:
        body = {} if max_jobs is None else {"max_jobs": max_jobs}
        r = s.req("POST", f"/api/runners/{runner['runner_id']}/claim", json=body, headers=rhead(runner), expect=200)
        return r.json()["jobs"]

    def complete(runner: dict, job: dict, exit_code: int = 0, tests: dict | None = None,
                 note: str = "", expect: int = 200, fence: int | None = None, lease_token: str | None = None):
        payload = {"fence": job["fence"] if fence is None else fence,
                   "lease_token": job["lease_token"] if lease_token is None else lease_token,
                   "exit_code": exit_code}
        if tests is not None:
            payload["tests"] = tests
        if note:
            payload["note"] = note
        return s.req("POST", f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/complete",
                     json=payload, headers=rhead(runner), expect=expect)

    def log(runner: dict, job: dict, seq: int, text: str, expect: int = 200):
        return s.req("POST", f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/logs",
                     json={"fence": job["fence"], "lease_token": job["lease_token"], "seq": seq, "text": text},
                     headers=rhead(runner), expect=expect)

    def cache_restore(runner: dict, job: dict, name: str, expect: int = 200):
        return s.req("POST", f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/cache/{name}/restore",
                     json={"fence": job["fence"], "lease_token": job["lease_token"]},
                     headers=rhead(runner), expect=expect)

    def cache_save(runner: dict, job: dict, name: str, data: bytes, expect: int = 200):
        return s.req("POST", f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/cache/{name}/save",
                     json={"fence": job["fence"], "lease_token": job["lease_token"],
                           "data_b64": base64.b64encode(data).decode()},
                     headers=rhead(runner), expect=expect)

    def artifact_up(runner: dict, job: dict, name: str, data: bytes, expect: int = 200):
        return s.req("POST", f"/api/runners/{runner['runner_id']}/jobs/{job['job_id']}/artifacts/{name}",
                     json={"fence": job["fence"], "lease_token": job["lease_token"],
                           "data_b64": base64.b64encode(data).decode()},
                     headers=rhead(runner), expect=expect)

    def job_of(run: dict, name: str) -> dict:
        return next(j for j in run["jobs"] if j["name"] == name)

    def wait_run(run_id: str, statuses: tuple[str, ...], timeout: float = 15.0) -> dict:
        deadline = time.time() + timeout
        detail = {}
        while time.time() < deadline:
            detail = s.jreq("GET", f"/api/runs/{run_id}")
            if detail["status"] in statuses:
                return detail
            time.sleep(0.15)
        raise RuntimeError(f"等待运行 {run_id} 进入 {statuses} 超时，当前 {detail.get('status')}")

    try:
        section("1. 健康检查与鉴权")
        hz = s.jreq("GET", "/healthz")
        s.check("healthz 返回 ok", hz["status"] == "ok" and hz["worker_running"] is True)
        s.check("无令牌访问 401", s.client.get("/api/overview").status_code == 401)
        s.check("伪造令牌 401", s.client.get("/api/overview", headers={"Authorization": "Bearer sk_00000000.bad"}).status_code == 401)

        section("2. 流水线建模、版本与校验")
        web_jobs = [
            {"name": "docs", "paths": ["docs/**", "*.md"], "commands": ["echo docs"]},
            {"name": "build", "required_labels": ["linux"], "caches": ["npm"], "artifacts": ["dist"],
             "retries": 1, "timeout_sec": 600, "commands": ["echo build"]},
            {"name": "test", "needs": ["build"], "required_labels": ["linux"], "caches": ["npm"],
             "retries": 1, "commands": ["echo test"]},
            {"name": "package", "needs": ["build", "test"], "required_labels": ["linux"],
             "artifacts": ["bundle"], "commands": ["echo package"]},
            {"name": "deploy", "needs": ["package"], "approval": True},
        ]
        created = make_pipeline("web", web_jobs)
        web_id = created["pipeline"]["id"]
        s.check("创建流水线 v1 并编译 DAG levels",
                created["version"]["version_no"] == 1
                and created["version"]["spec"]["levels"] == {"docs": 0, "build": 0, "test": 1, "package": 2, "deploy": 3})
        bad = s.req("POST", "/api/pipelines", json={"project": project, "name": f"bad-{tag}",
                                                    "spec": {"jobs": [{"name": "a", "needs": ["a"], "commands": ["x"]}]}},
                    expect=422)
        s.check("自依赖 spec 被 422 拒绝", bad.json()["error"] == "invalid")
        same = s.req("PUT", f"/api/pipelines/{web_id}/spec", json={"spec": {"jobs": web_jobs}}, expect=409)
        s.check("相同 spec 不产生新版本（409）", same.json()["detail"]["version_no"] == 1)
        v2_jobs = [dict(j) for j in web_jobs]
        v2_jobs[1] = dict(v2_jobs[1], commands=["echo build v2"])
        v2 = s.jreq("PUT", f"/api/pipelines/{web_id}/spec", json={"spec": {"jobs": v2_jobs}})
        v1 = s.jreq("GET", f"/api/pipelines/{web_id}/versions/1")
        s.check("新版本 v2 生成且 v1 不可变",
                v2["version_no"] == 2 and v1["spec"]["jobs"][1]["commands"] == ["echo build"])
        made_key = s.jreq("POST", "/api/keys", expect=201, json={"name": f"ro-{tag}", "scopes": ["read"]})
        ro_token = made_key["token"]
        s.check("read 作用域密钥不能触发", trigger(web_id, "abcdef1234", token=ro_token).status_code == 403)

        section("3. 触发、幂等与路径过滤")
        h = {"Idempotency-Key": f"idem-{tag}"}
        r1 = trigger(web_id, "9f3c2ab4d1", changed_paths=["src/app.py"], headers=h, version_no=1)
        s.check("触发运行 201", r1.status_code == 201)
        run1 = r1.json()
        replay = trigger(web_id, "9f3c2ab4d1", changed_paths=["src/app.py"], headers=h, version_no=1)
        s.check("同幂等键重放返回同一运行",
                replay.status_code == 201 and replay.json()["id"] == run1["id"]
                and replay.headers.get("Idempotent-Replay") == "true")
        conflict = trigger(web_id, "1234567890aa", changed_paths=["src/app.py"], headers=h, version_no=1)
        s.check("同幂等键不同请求体 409", conflict.status_code == 409)
        s.check("版本钉住 v1（jobs_total=5）", run1["version_no"] == 1 and run1["jobs_total"] == 5)
        s.check("路径过滤：docs 跳过、build 就绪、下游阻塞",
                run1["jobs"][0]["status"] == "skipped"
                and job_of(run1, "build")["status"] == "queued"
                and job_of(run1, "test")["status"] == "blocked"
                and job_of(run1, "deploy")["status"] == "blocked")
        bad_trigger = s.req("POST", f"/api/pipelines/{web_id}/trigger", json={"branch": "main"}, expect=422)
        s.check("触发缺字段 422 validation_error", bad_trigger.json()["error"] == "validation_error")

        section("4. 执行器注册、领取与围栏上报")
        linux = register("linux-builder", ["linux"], capacity=2, lease_sec=30)
        other = register("mac-builder", ["macos"], capacity=1, lease_sec=30)
        s.check("注册返回一次性 runner 令牌", linux["runner_token"].startswith("rk_"))
        s.check("错误 runner 令牌 401",
                s.client.post(f"/api/runners/{linux['runner_id']}/heartbeat", json={},
                              headers={**s.auth(), "X-Runner-Token": "rk_deadbeef.nope"}).status_code == 401)
        s.check("他人令牌访问 403",
                s.client.post(f"/api/runners/{linux['runner_id']}/heartbeat", json={},
                              headers={**s.auth(), **rhead(other)}).status_code == 403)
        s.check("标签不匹配领不到作业", claim(other) == [])
        jobs = claim(linux)
        s.check("领取仅拿到入口作业 build", len(jobs) == 1 and jobs[0]["name"] == "build")
        build = jobs[0]
        s.check("日志乱序（先 seq=2）409", log(linux, build, 2, "oops\n", expect=409).json()["detail"]["expected_seq"] == 1)
        log(linux, build, 1, "[build] npm ci\n")
        log(linux, build, 2, "[build] npm run build\n")
        s.check("过期 fence 上报 409 lease_lost",
                complete(linux, build, 0, fence=build["fence"] + 1, expect=409).json()["error"] == "lease_lost")
        log(linux, build, 3, "✓ built in 8.4s\n")
        done = complete(linux, build, 0, tests={"total": 210, "passed": 208, "failed": 0, "skipped": 2,
                                                "duration_ms": 18400}).json()
        s.check("build 成功后 test 解除阻塞",
                job_of(done, "test")["status"] == "queued" and done["status"] == "running")

        section("5. 缓存暂存 / 失败丢弃 / 重试成功提升")
        test_job = claim(linux)[0]
        s.check("领取到 test", test_job["name"] == "test" and test_job["attempt"] == 1)
        s.check("空缓存 restore miss", cache_restore(linux, test_job, "npm").json()["hit"] is False)
        npm_v1 = b"PK\x03\x04npm-cache-v1-" + b"x" * 64
        cache_save(linux, test_job, "npm", npm_v1)
        s.check("暂存未提升（流水线缓存仍为空）", s.jreq("GET", f"/api/pipelines/{web_id}/cache")["entries"] == [])
        complete(linux, test_job, 1, note="flake: 1 failed")  # attempt 1/2 失败 -> 退回队列
        s.check("失败作业旧租约作废 409", log(linux, test_job, 4, "late", expect=409).status_code == 409)
        time.sleep(0.35)
        test_job2 = claim(linux)[0]
        s.check("退避后重新领取 attempt=2 且 fence 递增",
                test_job2["name"] == "test" and test_job2["attempt"] == 2 and test_job2["fence"] > test_job["fence"])
        s.check("失败尝试的暂存已被丢弃", cache_restore(linux, test_job2, "npm").json()["hit"] is False)
        cache_save(linux, test_job2, "npm", npm_v1)
        done = complete(linux, test_job2, 0, tests={"total": 210, "passed": 210, "failed": 0, "skipped": 0,
                                                    "duration_ms": 25100}).json()
        s.check("test 重试成功，package 就绪", job_of(done, "package")["status"] == "queued")
        cache_view = s.jreq("GET", f"/api/pipelines/{web_id}/cache")
        s.check("成功后才提升缓存指针", len(cache_view["pointers"]) == 1 and cache_view["pointers"][0]["name"] == "npm")

        section("6. 产物上传与下载校验")
        pkg = claim(linux)[0]
        s.check("领取到 package", pkg["name"] == "package")
        artifact = artifact_up(linux, pkg, "bundle", b"bundle-bytes-9f3c2ab4").json()
        art_get = s.client.get(f"/api/artifacts/{artifact['id']}/download", headers=s.auth())
        s.check("产物下载字节与 sha256 一致",
                art_get.status_code == 200 and art_get.content == b"bundle-bytes-9f3c2ab4"
                and art_get.headers.get("X-Content-Sha256") == artifact["sha256"])
        done = complete(linux, pkg, 0).json()
        s.check("package 成功，deploy 进入待审批",
                job_of(done, "deploy")["status"] == "awaiting_approval"
                and done["awaiting_approval"] == [job_of(done, "deploy")["id"]])

        section("7. 审批门与作用域")
        gate_id = done["awaiting_approval"][0]
        denied = s.req("POST", f"/api/runs/{run1['id']}/jobs/{gate_id}/approve", json={"decision": "approve"},
                       token=ro_token, expect=403)
        s.check("read 密钥审批 403", denied.json()["error"] == "forbidden")
        approver = s.jreq("POST", "/api/keys", expect=201,
                          json={"name": f"rm-{tag}", "scopes": ["read", "approve"]})["token"]
        s.jreq("POST", f"/api/runs/{run1['id']}/jobs/{gate_id}/approve", token=approver,
               json={"decision": "approve", "note": "LGTM"})
        final = s.jreq("GET", f"/api/runs/{run1['id']}")
        s.check("批准后运行成功", final["status"] == "success" and job_of(final, "deploy")["status"] == "success")
        s.check("运行结束后取消 409",
                s.req("POST", f"/api/runs/{run1['id']}/cancel", json={}, expect=409).status_code == 409)

        section("8. 分支回退缓存与新分支提交")
        r2 = trigger(web_id, "c4d8e11f02", branch="feat/login", changed_paths=["src/login.ts"]).json()
        feat_build = claim(linux)[0]
        s.check("新分支领取到 build", feat_build["name"] == "build")
        hit = cache_restore(linux, feat_build, "npm").json()
        s.check("特性分支回退命中默认分支缓存",
                hit["hit"] is True and hit["from_branch"] == "main" and hit["fallback"] is True
                and base64.b64decode(hit["data_b64"]) == npm_v1)
        cache_save(linux, feat_build, "npm", b"PK\x03\x04feature-branch-cache")
        complete(linux, feat_build, 0)
        r2_after = s.jreq("GET", f"/api/runs/{r2['id']}")
        s.check("特性分支 build 成功", job_of(r2_after, "build")["status"] == "success")
        s.req("POST", f"/api/runs/{r2['id']}/cancel", json={"reason": "只验证缓存回退"}, expect=200)

        section("9. 取消与迟到上报")
        r3 = trigger(web_id, "77ab12c9e4", changed_paths=["src/checkout.ts"]).json()
        b3 = claim(linux)[0]
        s.check("领取 r3 的 build", b3["name"] == "build")
        cancelled = s.jreq("POST", f"/api/runs/{r3['id']}/cancel", json={"reason": "superseded by hotfix"})
        s.check("取消后作业与运行均为 cancelled",
                cancelled["status"] == "cancelled" and job_of(cancelled, "build")["status"] == "cancelled")
        s.check("迟到 complete 409 lease_lost", complete(linux, b3, 0, expect=409).json()["error"] == "lease_lost")
        s.check("迟到日志 409", log(linux, b3, 1, "late", expect=409).status_code == 409)

        section("10. 租约过期回收（无重试 → 直接失败）")
        expire_pipe = make_pipeline("expire", [{"name": "job", "required_labels": ["linux"], "commands": ["echo x"]}])
        exp_runner = register("short-lease", ["linux"], lease_sec=1.0)
        exp_run = trigger(expire_pipe["pipeline"]["id"], "aaaa111122").json()
        exp_job = claim(exp_runner)[0]
        s.check("短租约执行器领到作业", exp_job["name"] == "job")
        time.sleep(1.35)
        deadline = time.time() + 3.0
        exp_detail = {}
        while time.time() < deadline:
            exp_detail = s.jreq("GET", f"/api/runs/{exp_run['id']}")
            if exp_detail["status"] == "failed":
                break
            time.sleep(0.1)
        s.check("租约过期由 sweeper 判失败并留痕",
                exp_detail.get("status") == "failed"
                and exp_detail["jobs"][0]["note"] == "lease_expired"
                and exp_detail["jobs"][0]["exit_code"] is None)
        s.check("过期租约上报 409", complete(exp_runner, exp_job, 0, expect=409).json()["error"] == "lease_lost")

        section("11. 并发组：顶替与互斥")
        ml_pipe = make_pipeline("ml", [{"name": "train", "commands": ["echo train"]}],
                                concurrency={"group_by": "branch", "cancel_in_progress": True})
        a = trigger(ml_pipe["pipeline"]["id"], "1111aaaa22", branch="main").json()
        b = trigger(ml_pipe["pipeline"]["id"], "2222bbbb33", branch="main").json()
        a_after = s.jreq("GET", f"/api/runs/{a['id']}")
        s.check("同分支新提交顶替旧运行",
                a_after["status"] == "cancelled" and a_after["reason"] == "superseded"
                and a_after["superseded_by"] == b["id"])
        c = trigger(ml_pipe["pipeline"]["id"], "3333cccc44", branch="feat/x").json()
        s.check("不同分支互不影响", s.jreq("GET", f"/api/runs/{b['id']}")["status"] == "queued"
                and s.jreq("GET", f"/api/runs/{c['id']}")["status"] == "queued")
        excl_pipe = make_pipeline("excl", [{"name": "job", "commands": ["echo x"]}],
                                  concurrency={"group_by": "pipeline", "cancel_in_progress": False})
        trigger(excl_pipe["pipeline"]["id"], "aaaa000011")
        blocked = trigger(excl_pipe["pipeline"]["id"], "bbbb000022")
        s.check("互斥并发组第二次触发 409", blocked.status_code == 409)

        section("12. 密钥吊销、总览、指标与审计链")
        ro_id = next(k["id"] for k in s.jreq("GET", "/api/keys")["items"] if k["name"] == f"ro-{tag}")
        s.req("DELETE", f"/api/keys/{ro_id}", expect=200)
        s.check("吊销后的密钥 401",
                s.client.get("/api/overview", headers=s.auth(ro_token)).status_code == 401)
        ov = s.jreq("GET", "/api/overview")
        s.check("overview 汇总字段完整",
                ov["pipelines_total"] >= 4 and ov["runs_total"] >= 6 and "runs_by_status" in ov
                and ov["runners"]["online"] >= 1)
        metrics = s.req("GET", "/metrics", expect=200).text
        s.check("Prometheus 指标含计数与 gauge",
                "kiln_runs_triggered_total" in metrics and "kiln_jobs_claimed_total" in metrics
                and "kiln_jobs_running" in metrics and "kiln_http_requests_total" in metrics)
        verify = s.jreq("GET", "/api/audit/verify")
        s.check("审计哈希链校验通过", verify["ok"] is True and verify["checked"] >= 30)
        s.check("控制台 HTML 可访问", "Kiln" in s.req("GET", "/", expect=200).text)

    except Exception as exc:  # noqa: BLE001
        s.failed += 1
        s.failures.append("脚本中断")
        print(f"[ERROR] 演练中断：{exc}")
    # 真实 runner 与审计篡改单独执行，避免影响主流程异常处理
    try:
        if not args.no_runner:
            section("13. 真实 runner 守护进程端到端")
            hello_spec = {"jobs": [{
                "name": "hello", "required_labels": ["py"], "timeout_sec": 60,
                "commands": [
                    "python -c \"print('hello from kiln runner')\"",
                    "python -c \"import pathlib; pathlib.Path('artifacts').mkdir(exist_ok=True); "
                    "pathlib.Path('artifacts/report.txt').write_text('report-ok')\"",
                ],
                "artifacts": ["report.txt"],
            }]}
            hello = make_pipeline("hello", hello_spec["jobs"])
            hello_run = trigger(hello["pipeline"]["id"], "feedface12").json()
            py_runner = register("py-runner", ["py"], capacity=1, lease_sec=30)
            env = dict(os.environ)
            env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + env.get("PYTHONPATH", "")
            proc = subprocess.Popen(
                [sys.executable, "-m", "kiln.cli", "runner",
                 "--base-url", args.base_url, "--runner-id", py_runner["runner_id"],
                 "--token", py_runner["runner_token"], "--workdir", args.workdir,
                 "--poll", "0.1", "--idle-exit", "20"],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                final = wait_run(hello_run["id"], ("success", "failed", "cancelled"), timeout=25.0)
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
            s.check("真实 runner 执行成功", final["status"] == "success")
            hello_job = job_of(final, "hello")
            logs = s.jreq("GET", f"/api/runs/{hello_run['id']}/jobs/{hello_job['id']}/logs")
            joined = "".join(line["text"] for line in logs["lines"])
            s.check("真实 runner 日志回传", "hello from kiln runner" in joined and "[kiln] 开始执行" in joined)
            s.check("真实 runner 上传产物", len(final["artifacts"]) == 1
                    and final["artifacts"][0]["name"] == "report.txt")
            if final["artifacts"]:
                href = f"/api/artifacts/{final['artifacts'][0]['id']}/download"
                got = httpx.get(args.base_url.rstrip("/") + href, headers=s.auth(), trust_env=False)
                s.check("真实 runner 产物内容正确", got.status_code == 200 and got.content == b"report-ok")
    except Exception as exc:  # noqa: BLE001
        s.failed += 1
        s.failures.append("真实 runner 阶段失败")
        print(f"[ERROR] 真实 runner 阶段：{exc}")
    finally:
        try:
            s.client.close()
        except Exception:
            pass

    if args.db and Path(args.db).exists():
        section("14. 审计篡改检测（会改坏一条审计记录）")
        try:
            conn = sqlite3.connect(args.db, timeout=5)
            try:
                row = conn.execute("SELECT id, detail_json FROM audit ORDER BY id LIMIT 1").fetchone()
                conn.execute("UPDATE audit SET detail_json=? WHERE id=?", ('{"tampered":true}', row[0]))
                conn.commit()
            finally:
                conn.close()
            client = httpx.Client(base_url=args.base_url, timeout=10.0, trust_env=False)
            v = client.get("/api/audit/verify", headers={"Authorization": f"Bearer {token}"}).json()
            client.close()
            s.check("篡改审计记录被校验发现", v["ok"] is False and v["broken_at"] == row[0])
            s.check("(收尾) 篡改后需重置演示库，脚本不会再改回", True)
        except Exception as exc:  # noqa: BLE001
            s.failed += 1
            print(f"[ERROR] 审计篡改阶段：{exc}")

    total = s.passed + s.failed
    print(f"\n结果：{s.passed}/{total} 项通过，耗时 {time.time() - t0:.1f}s")
    if s.failures:
        print("失败项：")
        for name in s.failures:
            print(" -", name)
    return 0 if s.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
