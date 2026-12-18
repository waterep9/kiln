"""FastAPI 接口层。

路由只做鉴权、作用域守卫、请求体校验、幂等头解析与错误映射；
全部领域逻辑在 Store 里，CLI、演练脚本与 pytest 可以脱离 HTTP 调用同一套服务。
"""

from __future__ import annotations

import hashlib
import os
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse, Response
from pydantic import BaseModel, ConfigDict

from . import __version__, security
from .blobs import BlobStore
from .clock import Clock
from .db import Database
from .errors import (
    Forbidden,
    KilnError,
    NotFound,
    RateLimited,
    Unauthorized,
)
from .metrics import MetricRegistry
from .store import Store
from .spec import canonical_json


def _env_str(key: str, default: str) -> Any:
    return field(default_factory=lambda: os.environ.get(key, default))


@dataclass
class Settings:
    db_path: str = _env_str("KILN_DB", "data/kiln.db")
    blob_dir: str = _env_str("KILN_BLOB_DIR", "data/blobs")
    token_file: str = _env_str("KILN_TOKEN_FILE", "data/admin.token")
    start_worker: bool = field(
        default_factory=lambda: os.environ.get("KILN_WORKER", "1") not in ("0", "false", "no")
    )
    sweep_interval: float = field(
        default_factory=lambda: float(os.environ.get("KILN_SWEEP_INTERVAL", "0.2"))
    )
    retry_backoff: float = field(
        default_factory=lambda: float(os.environ.get("KILN_RETRY_BACKOFF", "0.25"))
    )
    rate_capacity: float = field(
        default_factory=lambda: float(os.environ.get("KILN_RATE_CAPACITY", "1200"))
    )
    rate_refill: float = field(
        default_factory=lambda: float(os.environ.get("KILN_RATE_REFILL", "600"))
    )
    max_body_bytes: int = field(
        default_factory=lambda: int(os.environ.get("KILN_MAX_BODY_BYTES", str(8 * 1024 * 1024)))
    )
    cache_keep_versions: int = field(
        default_factory=lambda: int(os.environ.get("KILN_CACHE_KEEP_VERSIONS", "5"))
    )
    cache_quota_bytes: int = field(
        default_factory=lambda: int(os.environ.get("KILN_CACHE_QUOTA_BYTES", str(10 * 1024 * 1024)))
    )
    max_cache_bytes: int = field(
        default_factory=lambda: int(os.environ.get("KILN_MAX_CACHE_BYTES", str(2 * 1024 * 1024)))
    )
    max_artifact_bytes: int = field(
        default_factory=lambda: int(os.environ.get("KILN_MAX_ARTIFACT_BYTES", str(4 * 1024 * 1024)))
    )
    static_dir: str = field(
        default_factory=lambda: os.path.join(os.path.dirname(__file__), "static")
    )


# ---------------------------------------------------------------------------
# 请求体模型（strict：拒绝 "0"→0、true→1 这类隐式强转）
# ---------------------------------------------------------------------------


class StrictModel(BaseModel):
    model_config = ConfigDict(strict=True)


class KeyIn(StrictModel):
    name: str
    scopes: list[str]


class PipelineIn(StrictModel):
    project: str
    name: str
    description: str = ""
    default_branch: str = "main"
    concurrency: dict[str, Any] | None = None
    spec: dict[str, Any]


class SpecIn(StrictModel):
    spec: dict[str, Any]


class PipelineMetaIn(StrictModel):
    description: str | None = None
    default_branch: str | None = None
    concurrency: dict[str, Any] | None = None


class TriggerIn(StrictModel):
    commit_sha: str
    branch: str
    changed_paths: list[str] | None = None
    priority: int = 0
    version_no: int | None = None


class CancelIn(StrictModel):
    reason: str = ""


class ApproveIn(StrictModel):
    decision: str
    note: str = ""


class RunnerIn(StrictModel):
    name: str
    labels: list[str] = []
    capacity: int = 1
    lease_sec: float = 15.0


class ClaimIn(StrictModel):
    max_jobs: int | None = None


class LeaseIn(StrictModel):
    fence: int
    lease_token: str


class CompleteIn(LeaseIn):
    exit_code: int
    tests: dict[str, Any] | None = None
    note: str = ""


class LogIn(LeaseIn):
    seq: int
    text: str


class DataIn(LeaseIn):
    data_b64: str


# ---------------------------------------------------------------------------
# 鉴权与辅助
# ---------------------------------------------------------------------------


def _authenticate(request: Request) -> security.Principal:
    state = request.app.state
    header = request.headers.get("authorization") or ""
    if not header.lower().startswith("bearer "):
        raise Unauthorized("缺少 Bearer 令牌")
    principal = security.resolve_token(state.db, header[7:].strip())
    allowed, retry_after = state.buckets.allow(principal.key_id, 1.0, time.monotonic())
    if not allowed:
        state.metrics.inc("kiln_rate_limited_total", {"key": principal.name})
        raise RateLimited("请求过于频繁", retry_after=round(retry_after, 3))
    request.state.principal = principal
    return principal


def auth(request: Request, *scopes: str) -> security.Principal:
    principal = _authenticate(request)
    if scopes:
        security.require(principal, *scopes)
    return principal


def runner_auth(request: Request, runner_id: str):
    state = request.app.state
    token = request.headers.get("x-runner-token") or ""
    if not token:
        raise Unauthorized("缺少 X-Runner-Token")
    row = security.resolve_runner_token(state.db, token)
    if str(row["id"]) != runner_id:
        raise Forbidden("执行器令牌与路径不匹配")
    allowed, retry_after = state.buckets.allow(f"runner:{runner_id}", 1.0, time.monotonic())
    if not allowed:
        state.metrics.inc("kiln_rate_limited_total", {"key": f"runner:{row['name']}"})
        raise RateLimited("执行器请求过于频繁", retry_after=round(retry_after, 3))
    return row


def parse_idem(request: Request, body: BaseModel) -> tuple[str, str, str, str] | None:
    key = request.headers.get("idempotency-key")
    if key is None:
        return None
    key = key.strip()
    if not key or len(key) > 128:
        raise KilnError("Idempotency-Key 长度需在 1-128 之间")
    body_sha = hashlib.sha256(canonical_json(body.model_dump()).encode("utf-8")).hexdigest()
    return (key, request.method.upper(), request.url.path, body_sha)


# ---------------------------------------------------------------------------
# 中间件：请求体上限 + HTTP 指标
# ---------------------------------------------------------------------------


async def _send_json(send, status: int, payload: dict) -> None:
    import json

    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    await send({
        "type": "http.response.start",
        "status": status,
        "headers": [(b"content-type", b"application/json; charset=utf-8"),
                    (b"content-length", str(len(body)).encode("ascii"))],
    })
    await send({"type": "http.response.body", "body": body})


class BodyLimitMiddleware:
    """在读入 body 时计数，超过上限直接 413，不进入路由。"""

    def __init__(self, app, max_bytes: int) -> None:
        self.app = app
        self.max_bytes = int(max_bytes)

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = {k.lower(): v for k, v in scope.get("headers") or []}
        cl = headers.get(b"content-length")
        if cl and cl.isdigit() and int(cl) > self.max_bytes:
            return await _send_json(send, 413, {
                "error": "payload_too_large", "message": "请求体超过大小上限",
                "detail": {"limit_bytes": self.max_bytes},
            })
        body = b""
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            if message["type"] != "http.request":
                continue
            body += message.get("body", b"")
            if len(body) > self.max_bytes:
                return await _send_json(send, 413, {
                    "error": "payload_too_large", "message": "请求体超过大小上限",
                    "detail": {"limit_bytes": self.max_bytes},
                })
            if not message.get("more_body", False):
                break
        done = False

        async def replay():
            nonlocal done
            if not done:
                done = True
                return {"type": "http.request", "body": body, "more_body": False}
            return await receive()

        return await self.app(scope, replay, send)


class TimingMiddleware:
    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        start = time.perf_counter()
        status = 500

        async def send_wrapper(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = int(message["status"])
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            state = getattr(scope.get("app"), "state", None)
            metrics = getattr(state, "metrics", None)
            if metrics is not None:
                metrics.observe_http(
                    str(scope.get("method", "GET")), status,
                    (time.perf_counter() - start) * 1000.0,
                )


# ---------------------------------------------------------------------------
# 后台巡检线程
# ---------------------------------------------------------------------------


def _sweeper_loop(store: Store, stop_event: threading.Event, interval: float) -> None:  # pragma: no cover
    while not stop_event.is_set():
        try:
            store.sweep()
        except Exception:
            pass
        stop_event.wait(interval)


def create_app(
    db_path: str | None = None,
    token_file: str | None = None,
    blob_dir: str | None = None,
    clock: Clock | None = None,
    start_worker: bool | None = None,
) -> FastAPI:
    settings = Settings()
    if db_path is not None:
        settings.db_path = db_path
    if token_file is not None:
        settings.token_file = token_file
    if blob_dir is not None:
        settings.blob_dir = blob_dir
    if start_worker is not None:
        settings.start_worker = start_worker

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db = Database(settings.db_path)
        metrics = MetricRegistry("kiln")
        blobs = BlobStore(settings.blob_dir)
        store = Store(
            db, clock=clock or Clock(), metrics=metrics, blobs=blobs,
            retry_backoff=settings.retry_backoff,
            cache_keep_versions=settings.cache_keep_versions,
            cache_quota_bytes=settings.cache_quota_bytes,
            max_cache_bytes=settings.max_cache_bytes,
            max_artifact_bytes=settings.max_artifact_bytes,
        )
        buckets = security.TokenBucket(settings.rate_capacity, settings.rate_refill)
        token = security.ensure_bootstrap_admin(db, store.clock.now(), settings.token_file)
        app.state.db = db
        app.state.metrics = metrics
        app.state.blobs = blobs
        app.state.store = store
        app.state.buckets = buckets
        app.state.clock = store.clock
        app.state.boot_token = token
        app.state.worker_running = False
        stop_event = threading.Event()
        threads: list[threading.Thread] = []
        if settings.start_worker:
            t = threading.Thread(
                target=_sweeper_loop, args=(store, stop_event, settings.sweep_interval),
                name="kiln-sweeper", daemon=True,
            )
            t.start()
            threads.append(t)
            app.state.worker_running = True
        try:
            yield
        finally:
            stop_event.set()
            for t in threads:
                t.join(timeout=2.0)
            app.state.worker_running = False
            db.close()

    app = FastAPI(
        title="Kiln 持续集成构建流水线平台",
        version=__version__,
        description="版本化 DAG 流水线 · 拉取式 runner 租约与 fence 围栏 · 分支回退缓存 · 内容寻址产物 · 审批门",
        lifespan=lifespan,
    )
    app.add_middleware(TimingMiddleware)
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)

    @app.exception_handler(KilnError)
    async def _kiln_error(request: Request, exc: KilnError):
        headers = {}
        if isinstance(exc, RateLimited) and "retry_after" in exc.detail:
            import math

            headers["Retry-After"] = str(max(1, math.ceil(float(exc.detail["retry_after"]))))
        return JSONResponse(status_code=exc.status, content=exc.as_dict(), headers=headers)

    @app.exception_handler(RequestValidationError)
    async def _validation_error(request: Request, exc: RequestValidationError):
        errors = [
            {"loc": list(e.get("loc", [])), "msg": e.get("msg", ""), "type": e.get("type", "")}
            for e in exc.errors()
        ]
        return JSONResponse(
            status_code=422,
            content={"error": "validation_error", "message": "请求体校验失败", "detail": errors},
        )

    # ------------------------------------------------------------------
    # 基础端点
    # ------------------------------------------------------------------

    @app.get("/healthz", include_in_schema=False)
    def healthz(request: Request):
        return {
            "status": "ok",
            "version": __version__,
            "time": request.app.state.clock.now(),
            "worker_running": bool(getattr(request.app.state, "worker_running", False)),
        }

    @app.get("/metrics", include_in_schema=False)
    def metrics_endpoint(request: Request):
        auth(request, "metrics:read")
        state = request.app.state
        text = state.metrics.render(state.store.gauges())
        return PlainTextResponse(text, media_type="text/plain; version=0.0.4; charset=utf-8")

    @app.get("/", include_in_schema=False)
    def console(request: Request):
        index = Path(settings.static_dir) / "index.html"
        if not index.is_file():
            return JSONResponse(status_code=404, content={"error": "not_found", "message": "控制台未构建"})
        return FileResponse(str(index), media_type="text/html; charset=utf-8",
                            headers={"Cache-Control": "no-store"})

    @app.get("/favicon.ico", include_in_schema=False)
    def favicon():
        return Response(status_code=204)

    # ------------------------------------------------------------------
    # 密钥管理
    # ------------------------------------------------------------------

    @app.post("/api/keys", status_code=201)
    def create_key(request: Request, body: KeyIn):
        principal = auth(request, "admin")
        state = request.app.state
        created = security.create_api_key(state.db, state.clock.now(), body.name, body.scopes)
        with state.db.write() as conn:
            security.audit(conn, state.clock.now(), principal.name, "key.created", created["key_id"],
                           {"name": created["name"], "scopes": created["scopes"]})
        return created

    @app.get("/api/keys")
    def list_keys(request: Request):
        auth(request, "admin")
        rows = security.list_api_keys(request.app.state.db)
        return {
            "items": [
                {k: v for k, v in r.items() if k not in ("key_id",)} | {"id": r["key_id"]}
                for r in rows
            ],
            "total": len(rows),
        }

    @app.delete("/api/keys/{key_id}")
    def revoke_key(request: Request, key_id: str):
        principal = auth(request, "admin")
        state = request.app.state
        now = state.clock.now()
        with state.db.write() as conn:
            row = conn.execute("SELECT name, revoked_at FROM api_keys WHERE id=?", (key_id,)).fetchone()
            if row is None:
                raise NotFound("密钥不存在", key_id=key_id)
            if row["revoked_at"] is not None:
                raise KilnErrorKeyRevoked("密钥已吊销", key_id=key_id)
            name = security.revoke_api_key(state.db, now, key_id)
            security.audit(conn, now, principal.name, "key.revoked", key_id, {"name": name})
        return {"revoked": True, "key_id": key_id, "name": name}

    # ------------------------------------------------------------------
    # 流水线
    # ------------------------------------------------------------------

    @app.post("/api/pipelines", status_code=201)
    def create_pipeline(request: Request, body: PipelineIn):
        principal = auth(request, "pipelines:write")
        return request.app.state.store.create_pipeline(principal.name, body.model_dump())

    @app.get("/api/pipelines")
    def list_pipelines(request: Request):
        auth(request, "read")
        items = request.app.state.store.list_pipelines()
        return {"items": items, "total": len(items)}

    @app.get("/api/pipelines/{pipeline_id}")
    def get_pipeline(request: Request, pipeline_id: str):
        auth(request, "read")
        return request.app.state.store.get_pipeline(pipeline_id)

    @app.put("/api/pipelines/{pipeline_id}/spec")
    def update_spec(request: Request, pipeline_id: str, body: SpecIn):
        principal = auth(request, "pipelines:write")
        return request.app.state.store.update_spec(principal.name, pipeline_id, body.spec)

    @app.patch("/api/pipelines/{pipeline_id}")
    def update_meta(request: Request, pipeline_id: str, body: PipelineMetaIn):
        principal = auth(request, "pipelines:write")
        return request.app.state.store.update_meta(
            principal.name, pipeline_id, body.model_dump(exclude_unset=True)
        )

    @app.get("/api/pipelines/{pipeline_id}/versions/{version_no}")
    def get_version(request: Request, pipeline_id: str, version_no: int):
        auth(request, "read")
        return request.app.state.store.get_version(pipeline_id, version_no)

    @app.get("/api/pipelines/{pipeline_id}/cache")
    def pipeline_cache(request: Request, pipeline_id: str):
        auth(request, "read")
        return request.app.state.store.get_cache_view(pipeline_id)

    # ------------------------------------------------------------------
    # 触发 / 运行
    # ------------------------------------------------------------------

    @app.post("/api/pipelines/{pipeline_id}/trigger", status_code=201)
    def trigger_run(request: Request, pipeline_id: str, body: TriggerIn):
        principal = auth(request, "trigger")
        idem = parse_idem(request, body)
        detail, replayed = request.app.state.store.trigger(
            principal.name, pipeline_id, body.model_dump(), idem=idem
        )
        resp = JSONResponse(status_code=201, content=detail)
        if replayed:
            resp.headers["Idempotent-Replay"] = "true"
        return resp

    @app.get("/api/runs")
    def list_runs(
        request: Request,
        pipeline_id: str | None = None,
        status: str | None = None,
        branch: str | None = None,
        commit_sha: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ):
        auth(request, "read")
        return request.app.state.store.list_runs(
            pipeline_id=pipeline_id, status=status, branch=branch,
            commit_sha=commit_sha, limit=limit, offset=offset,
        )

    @app.get("/api/runs/{run_id}")
    def get_run(request: Request, run_id: str):
        auth(request, "read")
        return request.app.state.store.get_run(run_id)

    @app.post("/api/runs/{run_id}/cancel")
    def cancel_run(request: Request, run_id: str, body: CancelIn):
        principal = auth(request, "cancel")
        return request.app.state.store.cancel_run(principal.name, run_id, body.reason)

    @app.post("/api/runs/{run_id}/rerun", status_code=201)
    def rerun(request: Request, run_id: str):
        principal = auth(request, "trigger")
        return request.app.state.store.rerun(principal.name, run_id)

    @app.post("/api/runs/{run_id}/jobs/{job_id}/approve")
    def approve_job(request: Request, run_id: str, job_id: str, body: ApproveIn):
        principal = auth(request, "approve")
        return request.app.state.store.approve_job(
            principal.name, run_id, job_id, body.decision, body.note
        )

    @app.get("/api/runs/{run_id}/jobs/{job_id}/logs")
    def job_logs(
        request: Request,
        run_id: str,
        job_id: str,
        attempt: int | None = None,
        after: int = 0,
        limit: int = 500,
    ):
        auth(request, "read")
        return request.app.state.store.get_logs(run_id, job_id, attempt, after, limit)

    @app.get("/api/runs/{run_id}/artifacts")
    def run_artifacts(request: Request, run_id: str):
        auth(request, "read")
        items = request.app.state.store.list_artifacts(run_id)
        return {"items": items, "total": len(items)}

    @app.get("/api/artifacts/{artifact_id}/download")
    def download_artifact(request: Request, artifact_id: str):
        auth(request, "read")
        result = request.app.state.store.download_artifact(artifact_id)
        art = result["artifact"]
        return Response(
            content=result["data"],
            media_type="application/octet-stream",
            headers={
                "X-Content-Sha256": art["sha256"],
                "X-Content-Type-Options": "nosniff",
                "Content-Disposition": f'attachment; filename="{art["name"]}"',
            },
        )

    # ------------------------------------------------------------------
    # 执行器管理
    # ------------------------------------------------------------------

    @app.post("/api/runners", status_code=201)
    def register_runner(request: Request, body: RunnerIn):
        principal = auth(request, "runners:write")
        return request.app.state.store.register_runner(principal.name, body.model_dump())

    @app.get("/api/runners")
    def list_runners(request: Request):
        auth(request, "read")
        items = request.app.state.store.list_runners()
        return {"items": items, "total": len(items)}

    # ------------------------------------------------------------------
    # 执行器协议（X-Runner-Token）
    # ------------------------------------------------------------------

    @app.post("/api/runners/{runner_id}/heartbeat")
    def runner_heartbeat(request: Request, runner_id: str):
        runner_auth(request, runner_id)
        return request.app.state.store.runner_heartbeat(runner_id)

    @app.post("/api/runners/{runner_id}/claim")
    def runner_claim(request: Request, runner_id: str, body: ClaimIn):
        runner_auth(request, runner_id)
        jobs = request.app.state.store.runner_claim(runner_id, body.max_jobs)
        return {"jobs": jobs, "count": len(jobs)}

    @app.post("/api/runners/{runner_id}/jobs/{job_id}/complete")
    def runner_complete(request: Request, runner_id: str, job_id: str, body: CompleteIn):
        runner_auth(request, runner_id)
        return request.app.state.store.complete_job(
            runner_id, job_id, body.fence, body.lease_token, body.exit_code, body.tests, body.note
        )

    @app.post("/api/runners/{runner_id}/jobs/{job_id}/logs")
    def runner_logs(request: Request, runner_id: str, job_id: str, body: LogIn):
        runner_auth(request, runner_id)
        return request.app.state.store.append_log(
            runner_id, job_id, body.fence, body.lease_token, body.seq, body.text
        )

    @app.post("/api/runners/{runner_id}/jobs/{job_id}/cache/{name}/restore")
    def runner_cache_restore(request: Request, runner_id: str, job_id: str, name: str, body: LeaseIn):
        runner_auth(request, runner_id)
        return request.app.state.store.restore_cache(
            runner_id, job_id, name, body.fence, body.lease_token
        )

    @app.post("/api/runners/{runner_id}/jobs/{job_id}/cache/{name}/save")
    def runner_cache_save(request: Request, runner_id: str, job_id: str, name: str, body: DataIn):
        runner_auth(request, runner_id)
        return request.app.state.store.save_cache(
            runner_id, job_id, name, body.fence, body.lease_token, body.data_b64
        )

    @app.post("/api/runners/{runner_id}/jobs/{job_id}/artifacts/{name}")
    def runner_artifact(request: Request, runner_id: str, job_id: str, name: str, body: DataIn):
        runner_auth(request, runner_id)
        return request.app.state.store.upload_artifact(
            runner_id, job_id, name, body.fence, body.lease_token, body.data_b64
        )

    # ------------------------------------------------------------------
    # 总览 / 审计
    # ------------------------------------------------------------------

    @app.get("/api/overview")
    def overview(request: Request):
        auth(request, "read")
        return request.app.state.store.overview()

    @app.get("/api/audit")
    def audit_list(request: Request, limit: int = 50, action: str | None = None, target: str | None = None):
        auth(request, "audit:read")
        items = security.list_audit(request.app.state.db, limit=limit, action=action, target=target)
        return {"items": items, "total": len(items)}

    @app.get("/api/audit/verify")
    def audit_verify(request: Request):
        auth(request, "audit:read")
        return security.verify_audit_chain(request.app.state.db)

    return app


class KilnErrorKeyRevoked(KilnError):
    status = 409
    code = "conflict"


__all__ = ["create_app", "Settings"]
