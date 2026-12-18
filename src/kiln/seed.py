"""演示数据种子：4 条流水线、3 个执行器、4 个 API Key 与一段有起伏的运行历史。

要求写入空库；整个剧本走可注入的 ManualClock，让时间线（构建耗时、失败重试间隔、
审批等待、分支并发顶替、租约）看起来像真实发生过。
"""

from __future__ import annotations

import base64
import io
import json
import os
import time
import zipfile
from pathlib import Path

from . import security
from .blobs import BlobStore
from .clock import ManualClock
from .db import Database
from .errors import Conflict
from .store import Store


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode("ascii")


def _zip_b64(files: dict[str, str]) -> str:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        for name, content in files.items():
            zf.writestr(name, content)
    return _b64(buf.getvalue())


WEB_SPEC = {
    "jobs": [
        {"name": "docs", "paths": ["docs/**", "*.md"], "commands": ["echo building docs"]},
        {
            "name": "build",
            "required_labels": ["linux"],
            "caches": ["npm"],
            "artifacts": ["dist"],
            "retries": 1,
            "timeout_sec": 600,
            "commands": ["npm ci", "npm run build"],
        },
        {
            "name": "test",
            "needs": ["build"],
            "required_labels": ["linux"],
            "caches": ["npm"],
            "retries": 1,
            "commands": ["npm test"],
        },
        {
            "name": "package",
            "needs": ["build", "test"],
            "required_labels": ["linux"],
            "artifacts": ["bundle"],
            "commands": ["tar -czf bundle.tgz dist"],
        },
        {"name": "deploy", "needs": ["package"], "approval": True},
    ]
}

ML_SPEC = {
    "jobs": [
        {"name": "prepare", "required_labels": ["gpu"], "caches": ["dataset"], "commands": ["python prepare.py"]},
        {
            "name": "train",
            "needs": ["prepare"],
            "required_labels": ["gpu"],
            "caches": ["dataset"],
            "artifacts": ["model"],
            "retries": 1,
            "timeout_sec": 1200,
            "commands": ["python train.py"],
        },
        {"name": "evaluate", "needs": ["train"], "required_labels": ["gpu"], "commands": ["python evaluate.py"]},
    ]
}

LIB_SPEC = {
    "jobs": [
        {
            "name": "lint",
            "required_labels": ["linux", "python"],
            "caches": ["pip"],
            "commands": ["ruff check ."],
        },
        {
            "name": "unit",
            "needs": ["lint"],
            "required_labels": ["linux", "python"],
            "caches": ["pip"],
            "commands": ["pytest -q"],
        },
    ]
}

NIGHTLY_SPEC = {
    "jobs": [
        {
            "name": "cleanup",
            "required_labels": ["linux"],
            "caches": ["tmp"],
            "commands": ["python scripts/cleanup.py"],
        }
    ]
}


def seed_demo(db_path: str = "data/kiln.db", blob_dir: str = "data/blobs",
              token_file: str = "data/admin.token") -> dict:
    db = Database(db_path)
    if int(db.scalar("SELECT COUNT(*) FROM pipelines", default=0) or 0) > 0:
        db.close()
        raise Conflict("数据库里已有流水线，seed 需要空库；请先移走 data/kiln.db* 再执行")
    blobs = BlobStore(blob_dir)
    clock = ManualClock(start=time.time() - 212.0)
    store = Store(db, clock=clock, blobs=blobs, retry_backoff=6.0)
    admin_token = security.ensure_bootstrap_admin(db, clock.now(), token_file)

    tokens: dict[str, str] = {"bootstrap-admin": admin_token}
    key_defs = [
        ("demo-readonly", ["read"]),
        ("ci-bot", ["read", "trigger", "cancel", "pipelines:write", "runners:write"]),
        ("release-manager", ["read", "approve"]),
        ("observer", ["read", "audit:read", "metrics:read"]),
    ]
    for name, scopes in key_defs:
        tokens[name] = security.create_api_key(db, clock.now(), name, scopes)["token"]

    def tick(seconds: float = 8.0) -> None:
        clock.advance(seconds)

    def claim(runner_id: str, expect: str | None = None, n: int = 1) -> dict:
        jobs = store.runner_claim(runner_id, n)
        if not jobs:
            raise RuntimeError(f"seed: runner {runner_id} 没领到作业（期望 {expect}）")
        if expect is not None:
            names = [j["name"] for j in jobs]
            if expect not in names:
                raise RuntimeError(f"seed: 期望领取 {expect}，实际 {names}")
            return next(j for j in jobs if j["name"] == expect)
        return jobs[0]

    def logs(runner_id: str, job: dict, *lines: str) -> None:
        for i, line in enumerate(lines, start=1):
            clock.advance(0.5)
            store.append_log(runner_id, job["job_id"], job["fence"], job["lease_token"], i, line + "\n")

    def finish_success(runner_id: str, job: dict, tests: dict | None = None) -> None:
        tick(2.0)
        store.complete_job(runner_id, job["job_id"], job["fence"], job["lease_token"], 0, tests)

    def _trigger(pipeline_id: str, payload: dict) -> str:
        detail, _ = store.trigger("ci-bot", pipeline_id, payload)
        return detail["id"]

    # ---- 执行器 ----------------------------------------------------------
    linux = store.register_runner("ci-bot", {
        "name": "linux-01", "labels": ["linux", "python"], "capacity": 2, "lease_sec": 120,
    })
    gpu = store.register_runner("ci-bot", {
        "name": "gpu-01", "labels": ["linux", "gpu"], "capacity": 1, "lease_sec": 120,
    })
    mac = store.register_runner("ci-bot", {
        "name": "mac-01", "labels": ["macos", "go"], "capacity": 1, "lease_sec": 30,
    })
    linux_id, gpu_id = linux["runner_id"], gpu["runner_id"]

    # ---- 流水线 ----------------------------------------------------------
    web = store.create_pipeline("ci-bot", {
        "project": "acme", "name": "web-app", "description": "前端 SPA：构建、测试、打包与人工审批发布",
        "default_branch": "main", "concurrency": {"group_by": "none", "cancel_in_progress": False},
        "spec": WEB_SPEC,
    })["pipeline"]["id"]
    ml = store.create_pipeline("ci-bot", {
        "project": "acme", "name": "ml-train", "description": "GPU 训练流水线：同一分支新提交顶替旧运行",
        "default_branch": "main", "concurrency": {"group_by": "branch", "cancel_in_progress": True},
        "spec": ML_SPEC,
    })["pipeline"]["id"]
    lib = store.create_pipeline("ci-bot", {
        "project": "acme", "name": "lib-core", "description": "核心库：流水线级互斥，不自动取消前序运行",
        "default_branch": "main", "concurrency": {"group_by": "pipeline", "cancel_in_progress": False},
        "spec": LIB_SPEC,
    })["pipeline"]["id"]
    nightly = store.create_pipeline("ci-bot", {
        "project": "acme", "name": "nightly", "description": "夜间清理任务",
        "default_branch": "main", "spec": NIGHTLY_SPEC,
    })["pipeline"]["id"]

    # ---- lib-core：一次已完成的运行 --------------------------------------
    tick(4)
    l1 = _trigger(lib, {
        "commit_sha": "6c1f0aa21b", "branch": "main", "changed_paths": ["src/core.py", "tests/test_core.py"],
    })
    tick(3)
    job = claim(linux_id, "lint")
    logs(linux_id, job, "[lint] ruff check .", "All checks passed!")
    finish_success(linux_id, job)
    tick(4)
    job = claim(linux_id, "unit")
    logs(linux_id, job, "[unit] pytest -q", "86 passed in 1.42s")
    finish_success(linux_id, job, {"total": 86, "passed": 86, "failed": 0, "skipped": 0, "duration_ms": 1420})

    # ---- web-app：一条全绿（含审批）的运行 --------------------------------
    tick(6)
    w1 = _trigger(web, {
        "commit_sha": "9f3c2ab4d1", "branch": "main",
        "changed_paths": ["src/app.py", "src/styles.css", "package.json"],
    })
    tick(3)
    job = claim(linux_id, "build")
    logs(linux_id, job,
         "[build] npm ci", "added 842 packages in 11s",
         "[build] npm run build", "vite v5.4.2 building for production...",
         "dist/assets/index-a1b2c3.js   184.32 kB │ gzip: 58.71 kB", "✓ built in 8.40s")
    clock.advance(1)
    store.save_cache(linux_id, job["job_id"], "npm", job["fence"], job["lease_token"],
                     _zip_b64({"package-lock.json": '{"lockfileVersion":3,"packages":{}}',
                               "node_modules/.vite/deps.json": '{"cached":true}'}))
    store.upload_artifact(linux_id, job["job_id"], "dist", job["fence"], job["lease_token"],
                          _b64(b"<!doctype html><html><body>acme web-app v1.8.0</body></html>"))
    finish_success(linux_id, job, {"total": 0, "passed": 0, "failed": 0, "skipped": 0, "duration_ms": 18400})
    tick(5)
    job = claim(linux_id, "test")
    logs(linux_id, job, "[test] npm test", "Test Files  14 passed (14)", "Tests  208 passed | 2 skipped (210)")
    finish_success(linux_id, job, {"total": 210, "passed": 208, "failed": 0, "skipped": 2, "duration_ms": 26100})
    tick(4)
    job = claim(linux_id, "package")
    logs(linux_id, job, "[package] tar -czf bundle.tgz dist", "bundle.tgz 412.6 KiB")
    store.upload_artifact(linux_id, job["job_id"], "bundle", job["fence"], job["lease_token"],
                          _b64(b"PK\x03\x04 fake-tarball-of-dist-9f3c2ab4d1"))
    finish_success(linux_id, job)
    tick(6)
    run_w1 = store.get_run(w1)
    deploy_job = next(j for j in run_w1["jobs"] if j["name"] == "deploy")
    store.approve_job("release-manager", w1, deploy_job["id"], "approve", "LGTM，发布窗口已确认")

    # ---- web-app：一条构建失败 → 重试 → 失败级联取消下游的运行 ------------
    tick(10)
    w2 = _trigger(web, {
        "commit_sha": "c4d8e11f02", "branch": "main", "changed_paths": ["src/api.ts", "package.json"],
    })
    tick(2)
    job = claim(linux_id, "build")
    logs(linux_id, job, "[build] npm ci", "[build] npm run build",
         "src/api.ts:42:17 - error TS2345: Argument of type 'string' is not assignable to parameter of type 'number'.")
    clock.advance(1)
    store.complete_job(linux_id, job["job_id"], job["fence"], job["lease_token"], 1,
                       note="command exited 1")
    tick(7)
    job = claim(linux_id, "build")
    logs(linux_id, job, "[build] npm run build", "error Command failed with exit code 1.")
    clock.advance(1)
    store.complete_job(linux_id, job["job_id"], job["fence"], job["lease_token"], 1,
                       note="command exited 1")

    # ---- web-app：构建/测试/打包完成，等待人工审批（deploy 在等待）--------
    tick(12)
    w4 = _trigger(web, {
        "commit_sha": "e1f2a3b4c5", "branch": "main", "changed_paths": ["src/checkout.ts"],
    })
    tick(3)
    job = claim(linux_id, "build")
    logs(linux_id, job, "[build] npm ci", "[build] npm run build", "✓ built in 9.10s")
    clock.advance(1)
    store.save_cache(linux_id, job["job_id"], "npm", job["fence"], job["lease_token"],
                     _zip_b64({"package-lock.json": '{"lockfileVersion":3,"packages":{"dayjs":"1.11.13"}}',
                               "node_modules/.vite/deps.json": '{"cached":true,"v":2}'}))
    store.upload_artifact(linux_id, job["job_id"], "dist", job["fence"], job["lease_token"],
                          _b64(b"<!doctype html><html><body>acme web-app v1.9.0</body></html>"))
    finish_success(linux_id, job, {"total": 0, "passed": 0, "failed": 0, "skipped": 0, "duration_ms": 19100})
    tick(5)
    job = claim(linux_id, "test")
    logs(linux_id, job, "[test] npm test", "Test Files  15 passed (15)", "Tests  223 passed (223)")
    finish_success(linux_id, job, {"total": 223, "passed": 223, "failed": 0, "skipped": 0, "duration_ms": 24800})
    tick(4)
    job = claim(linux_id, "package")
    logs(linux_id, job, "[package] tar -czf bundle.tgz dist", "bundle.tgz 425.9 KiB")
    store.upload_artifact(linux_id, job["job_id"], "bundle", job["fence"], job["lease_token"],
                          _b64(b"PK\x03\x04 fake-tarball-of-dist-e1f2a3b4c5"))
    finish_success(linux_id, job)

    # ---- ml-train：一次成功训练（含重试一次） ----------------------------
    tick(10)
    m1 = _trigger(ml, {
        "commit_sha": "3b7e912cd0", "branch": "main", "changed_paths": ["training/train.py"],
    })
    tick(3)
    job = claim(gpu_id, "prepare")
    logs(gpu_id, job, "[prepare] python prepare.py", "tokenized 1,204,882 samples → shards/")
    clock.advance(1)
    store.save_cache(gpu_id, job["job_id"], "dataset", job["fence"], job["lease_token"],
                     _zip_b64({"shards/manifest.json": '{"shards": 8, "rows": 1204882}'}))
    finish_success(gpu_id, job)
    tick(5)
    job = claim(gpu_id, "train")
    logs(gpu_id, job, "[train] python train.py", "CUDA OOM on batch 512")
    clock.advance(1)
    store.complete_job(gpu_id, job["job_id"], job["fence"], job["lease_token"], 137,
                       note="command exited 137")
    tick(8)
    job = claim(gpu_id, "train")
    logs(gpu_id, job, "[train] python train.py --micro-batch 128",
         "epoch 1/3 loss=0.482", "epoch 2/3 loss=0.311", "epoch 3/3 loss=0.254")
    clock.advance(1)
    store.upload_artifact(gpu_id, job["job_id"], "model", job["fence"], job["lease_token"],
                          _b64(b"KILN-MODEL\x00" + b"w" * 256))
    finish_success(gpu_id, job, {"total": 43, "passed": 42, "failed": 0, "skipped": 1, "duration_ms": 41200})
    tick(4)
    job = claim(gpu_id, "evaluate")
    logs(gpu_id, job, "[evaluate] python evaluate.py", "macro-F1 = 0.873  (baseline 0.861)")
    finish_success(gpu_id, job, {"total": 64, "passed": 64, "failed": 0, "skipped": 0, "duration_ms": 6800})

    # ---- ml-train：同分支新提交顶替旧运行 --------------------------------
    tick(12)
    m2 = _trigger(ml, {
        "commit_sha": "8badf00d11", "branch": "exp/lr", "changed_paths": ["configs/lr.yaml"],
    })
    tick(6)
    m3 = _trigger(ml, {
        "commit_sha": "8badf01d22", "branch": "exp/lr", "changed_paths": ["configs/lr.yaml", "training/train.py"],
    })

    # ---- web-app：一条进行中的运行（docs 与 build 已完成，test 正在跑）----
    tick(12)
    w3 = _trigger(web, {
        "commit_sha": "77ab12c9e4", "branch": "main", "changed_paths": ["docs/guide.md", "src/app.py"],
    })
    tick(2)
    claimed = store.runner_claim(linux_id, 2)
    by_name = {j["name"]: j for j in claimed}
    for name in ("docs", "build"):
        job = by_name[name]
        logs(linux_id, job, f"[{name}] staring {name} for 77ab12c9e4",
             f"[{name}] done")
        finish_success(linux_id, job)
    tick(3)
    job = claim(linux_id, "test")
    logs(linux_id, job, "[test] npm test", "Test Files  3 passed (3)", "Tests  37 passed (37)", "正在运行剩余用例…")

    # ---- lib-core 与 nightly：排队等待中的新运行 -------------------------
    tick(10)
    l2 = _trigger(lib, {
        "commit_sha": "1f2e3d4c5b", "branch": "main", "changed_paths": ["src/core.py"],
    })
    tick(6)
    n1 = _trigger(nightly, {
        "commit_sha": "0a0b0c1d2e", "branch": "main", "changed_paths": ["scripts/cleanup.py"],
    })

    # 刷新一次心跳，让进行中作业的租约从现在起算
    clock.advance(2)
    store.runner_heartbeat(linux_id)

    db.close()

    tokens_file = os.path.join(os.path.dirname(os.path.abspath(token_file)), "demo_tokens.json")
    payload = {
        "admin": admin_token,
        "keys": tokens,
        "runners": {
            "linux-01": {"runner_id": linux_id, "token": linux["runner_token"]},
            "gpu-01": {"runner_id": gpu_id, "token": gpu["runner_token"]},
            "mac-01": {"runner_id": mac["runner_id"], "token": mac["runner_token"]},
        },
    }
    Path(tokens_file).write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    try:
        os.chmod(tokens_file, 0o600)
    except OSError:  # pragma: no cover - Windows
        pass

    return {
        "pipelines": [f"acme/web-app ({web})", f"acme/ml-train ({ml})",
                      f"acme/lib-core ({lib})", f"acme/nightly ({nightly})"],
        "runs": {"web_green": w1, "web_failed": w2, "web_awaiting_approval": w4, "web_running": w3,
                 "ml_green": m1, "ml_superseded": m2, "ml_superseding": m3,
                 "lib_completed": l1, "lib_queued": l2, "nightly_queued": n1},
        "tokens": tokens,
        "runners": {"linux-01": linux_id, "gpu-01": gpu_id, "mac-01": mac["runner_id"]},
        "tokens_file": tokens_file,
    }


if __name__ == "__main__":  # pragma: no cover
    print(json.dumps(seed_demo(), ensure_ascii=False, indent=2, default=str))
