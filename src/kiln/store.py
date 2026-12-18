"""领域服务层：流水线版本、触发与 DAG 推进、runner 租约与围栏、日志、缓存、产物。

核心不变量（全部由单事务 + 状态机保证）：
1. run 内 jobs 沿 DAG 单向推进：blocked → (queued | awaiting_approval | cancelled)；
   queued → running → (success | failed | queued[重试]) → …；取消是唯一的外部打断，
   取消会递增 running 作业的 fence 并清空租约，使迟到上报必然 409 lease_lost。
2. 每次发放租约（claim / 重试 / 租约过期回收）都 `fence += 1` 并换新 `lease_token`；
   runner 的所有写操作（complete / logs / cache / artifacts）都校验二者。
3. 缓存保存先入 `cache_staging`，只在作业 **成功** 的同一事务里提升为 entries + 指针；
   失败 / 取消 / 租约过期一律丢弃。
4. 内容寻址 blob 文件在事务外写入（先写文件、再在事务内校验租约），DB 只存 sha256；
   文件删除只发生在事务提交后且全库引用计数为 0 时。
"""

from __future__ import annotations

import base64
import binascii
import json
import re
import sqlite3
from typing import Any

from . import ids, security
from .blobs import BlobStore
from .clock import Clock
from .db import Database
from .errors import (
    Conflict,
    Invalid,
    LeaseLost,
    NotFound,
    PayloadTooLarge,
)
from .metrics import MetricRegistry
from .spec import (
    ARTIFACT_NAME_RE,
    LABEL_RE,
    compile_spec,
    should_skip,
)

SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,47}$")
BRANCH_RE = re.compile(r"^[A-Za-z0-9._/-]{1,64}$")
COMMIT_RE = re.compile(r"^[0-9a-f]{7,64}$")

GROUP_BY = ("none", "pipeline", "branch")
RUN_ACTIVE = ("queued", "running")
RUN_TERMINAL = ("success", "failed", "cancelled")
JOB_TERMINAL = ("success", "failed", "cancelled", "skipped")
JOB_ACTIVE = ("blocked", "queued", "running", "awaiting_approval")
RUN_STATUSES = RUN_ACTIVE + RUN_TERMINAL
TEST_KEYS = ("total", "passed", "failed", "skipped", "duration_ms")
MAX_CHANGED_PATHS = 200
MAX_LOG_CHARS = 65536


def _loads(text: str, default: Any) -> Any:
    try:
        return json.loads(text) if text else default
    except (TypeError, ValueError):
        return default


def _dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def normalize_concurrency(raw: Any) -> dict:
    if raw is None:
        return {"group_by": "none", "cancel_in_progress": False}
    if not isinstance(raw, dict):
        raise Invalid("concurrency 必须是对象")
    unknown = sorted(set(raw) - {"group_by", "cancel_in_progress"})
    if unknown:
        raise Invalid("concurrency 含未知字段", unknown=unknown)
    group_by = raw.get("group_by", "none")
    if group_by not in GROUP_BY:
        raise Invalid("concurrency.group_by 非法", allowed=list(GROUP_BY))
    cancel = raw.get("cancel_in_progress", False)
    if not isinstance(cancel, bool):
        raise Invalid("concurrency.cancel_in_progress 必须是布尔值")
    if group_by == "none" and cancel:
        raise Invalid("group_by=none 时 cancel_in_progress 无意义")
    return {"group_by": group_by, "cancel_in_progress": cancel}


def _check_slug(value: Any, field: str) -> str:
    if not isinstance(value, str) or not SLUG_RE.match(value):
        raise Invalid(f"{field} 非法（小写字母/数字开头，[a-z0-9_.-]{{0,47}}）", field=field)
    return value


def _normalize_tests(tests: Any) -> dict | None:
    if tests is None:
        return None
    if not isinstance(tests, dict):
        raise Invalid("tests 必须是对象")
    unknown = sorted(set(tests) - set(TEST_KEYS))
    if unknown:
        raise Invalid("tests 含未知字段", unknown=unknown, allowed=list(TEST_KEYS))
    out: dict[str, int] = {}
    for key in TEST_KEYS:
        value = tests.get(key, 0)
        if isinstance(value, bool) or not isinstance(value, int):
            raise Invalid(f"tests.{key} 必须是非负整数", field=key)
        if value < 0 or value > 1_000_000_000:
            raise Invalid(f"tests.{key} 越界", field=key)
        out[key] = value
    if out["passed"] + out["failed"] > out["total"]:
        raise Invalid("tests.passed + tests.failed 不能超过 tests.total")
    if out["skipped"] > out["total"]:
        raise Invalid("tests.skipped 不能超过 tests.total")
    return out


class Store:
    def __init__(
        self,
        db: Database,
        clock: Clock | None = None,
        metrics: MetricRegistry | None = None,
        blobs: BlobStore | None = None,
        retry_backoff: float = 0.25,
        cache_keep_versions: int = 5,
        cache_quota_bytes: int = 10 * 1024 * 1024,
        max_cache_bytes: int = 2 * 1024 * 1024,
        max_artifact_bytes: int = 4 * 1024 * 1024,
    ) -> None:
        self.db = db
        self.clock = clock or Clock()
        self.metrics = metrics or MetricRegistry()
        self.blobs = blobs or BlobStore("data/blobs")
        self.retry_backoff = max(0.0, float(retry_backoff))
        self.cache_keep_versions = max(1, int(cache_keep_versions))
        self.cache_quota_bytes = max(1, int(cache_quota_bytes))
        self.max_cache_bytes = max(1, int(max_cache_bytes))
        self.max_artifact_bytes = max(1, int(max_artifact_bytes))

    # ------------------------------------------------------------------
    # 通用读取辅助
    # ------------------------------------------------------------------

    def _pipeline_row(self, conn, pipeline_id: str):
        row = conn.execute("SELECT * FROM pipelines WHERE id=?", (pipeline_id,)).fetchone()
        if row is None:
            raise NotFound("流水线不存在", pipeline_id=pipeline_id)
        return row

    def _run_row(self, conn, run_id: str):
        row = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        if row is None:
            raise NotFound("运行不存在", run_id=run_id)
        return row

    def _job_row(self, conn, job_id: str, run_id: str | None = None):
        if run_id is None:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM jobs WHERE id=? AND run_id=?", (job_id, run_id)
            ).fetchone()
        if row is None:
            raise NotFound("作业不存在", job_id=job_id)
        return row

    @staticmethod
    def _pipeline_dict(row: sqlite3.Row, latest_version_no: int | None = None) -> dict:
        concurrency = _loads(row["concurrency_json"], {"group_by": "none", "cancel_in_progress": False})
        out = {
            "id": row["id"],
            "project": row["project"],
            "name": row["name"],
            "description": row["description"],
            "default_branch": row["default_branch"],
            "concurrency": concurrency,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }
        if latest_version_no is not None:
            out["latest_version_no"] = latest_version_no
        return out

    @staticmethod
    def _version_dict(row: sqlite3.Row) -> dict:
        compiled = compile_spec(_loads(row["spec_json"], {"jobs": []}))
        return {
            "id": row["id"],
            "pipeline_id": row["pipeline_id"],
            "version_no": row["version_no"],
            "spec_sha256": row["spec_sha256"],
            "created_by": row["created_by"],
            "created_at": row["created_at"],
            "spec": {
                "jobs": compiled["jobs"],
                "levels": compiled["levels"],
                "order": compiled["order"],
                "job_count": compiled["job_count"],
            },
        }

    @staticmethod
    def _run_dict(row: sqlite3.Row) -> dict:
        return {
            "id": row["id"],
            "pipeline_id": row["pipeline_id"],
            "project": row["project"],
            "pipeline_name": row["pipeline_name"],
            "version_id": row["version_id"],
            "version_no": row["version_no"],
            "commit_sha": row["commit_sha"],
            "branch": row["branch"],
            "actor": row["actor"],
            "priority": row["priority"],
            "changed_paths": _loads(row["changed_paths_json"], []),
            "status": row["status"],
            "reason": row["reason"],
            "superseded_by": row["superseded_by"],
            "retry_of": row["retry_of"],
            "jobs_total": row["jobs_total"],
            "jobs_done": row["jobs_done"],
            "created_at": row["created_at"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }

    @staticmethod
    def _job_dict(row: sqlite3.Row, log_attempts: list[int] | None = None) -> dict:
        out = {
            "id": row["id"],
            "run_id": row["run_id"],
            "name": row["name"],
            "position": row["position"],
            "level": row["level"],
            "needs": _loads(row["needs_json"], []),
            "commands": _loads(row["commands_json"], []),
            "required_labels": _loads(row["required_labels_json"], []),
            "timeout_sec": row["timeout_sec"],
            "max_attempts": row["max_attempts"],
            "attempt": row["attempt"],
            "approval": bool(row["approval"]),
            "caches": _loads(row["caches_json"], []),
            "artifacts": _loads(row["artifacts_json"], []),
            "paths": _loads(row["paths_json"], []),
            "status": row["status"],
            "fence": row["fence"],
            "runner_id": row["runner_id"],
            "exit_code": row["exit_code"],
            "tests": _loads(row["tests_json"], None) if row["tests_json"] else None,
            "note": row["note"],
            "log_seq": row["log_seq"],
            "started_at": row["started_at"],
            "finished_at": row["finished_at"],
        }
        if log_attempts is not None:
            out["log_attempts"] = log_attempts
        return out

    @staticmethod
    def _runner_dict(row: sqlite3.Row, now: float, running_jobs: int = 0) -> dict:
        last = row["last_heartbeat"]
        online = bool(last is not None and (float(now) - float(last)) <= float(row["lease_sec"]))
        return {
            "id": row["id"],
            "name": row["name"],
            "labels": _loads(row["labels_json"], []),
            "capacity": row["capacity"],
            "lease_sec": row["lease_sec"],
            "status": "online" if online else "offline",
            "running_jobs": running_jobs,
            "free_slots": max(0, int(row["capacity"]) - running_jobs) if online else int(row["capacity"]) - running_jobs,
            "last_heartbeat": last,
            "created_at": row["created_at"],
        }

    # ------------------------------------------------------------------
    # 流水线与版本
    # ------------------------------------------------------------------

    def create_pipeline(self, actor: str, payload: dict) -> dict:
        project = _check_slug(payload.get("project"), "project")
        name = _check_slug(payload.get("name"), "name")
        description = payload.get("description") or ""
        if not isinstance(description, str) or len(description) > 500:
            raise Invalid("description 非法")
        default_branch = payload.get("default_branch") or "main"
        if not isinstance(default_branch, str) or not BRANCH_RE.match(default_branch):
            raise Invalid("default_branch 非法")
        concurrency = normalize_concurrency(payload.get("concurrency"))
        compiled = compile_spec(payload.get("spec"))
        spec_json = _dumps({"jobs": compiled["jobs"]})
        sha = compiled["spec_sha256"]
        now = self.clock.now()
        pid = ids.pipeline_id()
        vid = ids.version_id()
        with self.db.write() as conn:
            dup = conn.execute(
                "SELECT id FROM pipelines WHERE project=? AND name=?", (project, name)
            ).fetchone()
            if dup is not None:
                raise Conflict("流水线已存在", project=project, name=name)
            conn.execute(
                "INSERT INTO pipelines(id, project, name, description, default_branch, concurrency_json, "
                "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?)",
                (pid, project, name, description, default_branch, _dumps(concurrency), now, now),
            )
            conn.execute(
                "INSERT INTO pipeline_versions(id, pipeline_id, version_no, spec_json, spec_sha256, "
                "created_by, created_at) VALUES (?,?,?,?,?,?,?)",
                (vid, pid, 1, spec_json, sha, actor, now),
            )
            security.audit(
                conn, now, actor, "pipeline.created", pid,
                {"project": project, "name": name, "version_no": 1, "spec_sha256": sha,
                 "jobs": compiled["job_count"]},
            )
        return {"pipeline": self.get_pipeline(pid), "version": self.get_version(pid, 1)}

    def update_spec(self, actor: str, pipeline_id: str, spec: Any) -> dict:
        compiled = compile_spec(spec)
        spec_json = _dumps({"jobs": compiled["jobs"]})
        sha = compiled["spec_sha256"]
        now = self.clock.now()
        vid = ids.version_id()
        with self.db.write() as conn:
            prow = self._pipeline_row(conn, pipeline_id)
            latest = conn.execute(
                "SELECT version_no, spec_sha256 FROM pipeline_versions WHERE pipeline_id=? "
                "ORDER BY version_no DESC LIMIT 1",
                (pipeline_id,),
            ).fetchone()
            if latest is not None and str(latest["spec_sha256"]) == sha:
                raise Conflict(
                    "spec 与当前版本内容相同，不产生新版本",
                    version_no=int(latest["version_no"]),
                )
            version_no = (int(latest["version_no"]) + 1) if latest else 1
            conn.execute(
                "INSERT INTO pipeline_versions(id, pipeline_id, version_no, spec_json, spec_sha256, "
                "created_by, created_at) VALUES (?,?,?,?,?,?,?)",
                (vid, pipeline_id, version_no, spec_json, sha, actor, now),
            )
            conn.execute("UPDATE pipelines SET updated_at=? WHERE id=?", (now, pipeline_id))
            security.audit(
                conn, now, actor, "pipeline.version_created", pipeline_id,
                {"version_no": version_no, "spec_sha256": sha, "jobs": compiled["job_count"]},
            )
            _ = prow
        return self.get_version(pipeline_id, version_no)

    def update_meta(self, actor: str, pipeline_id: str, payload: dict) -> dict:
        now = self.clock.now()
        with self.db.write() as conn:
            prow = self._pipeline_row(conn, pipeline_id)
            description = prow["description"]
            default_branch = prow["default_branch"]
            concurrency = _loads(prow["concurrency_json"], {})
            changes: dict[str, Any] = {}
            if "description" in payload and payload["description"] is not None:
                if not isinstance(payload["description"], str) or len(payload["description"]) > 500:
                    raise Invalid("description 非法")
                description = payload["description"]
                changes["description"] = description
            if "default_branch" in payload and payload["default_branch"] is not None:
                if not isinstance(payload["default_branch"], str) or not BRANCH_RE.match(payload["default_branch"]):
                    raise Invalid("default_branch 非法")
                default_branch = payload["default_branch"]
                changes["default_branch"] = default_branch
            if "concurrency" in payload and payload["concurrency"] is not None:
                concurrency = normalize_concurrency(payload["concurrency"])
                changes["concurrency"] = concurrency
            if not changes:
                raise Invalid("没有可更新的字段")
            conn.execute(
                "UPDATE pipelines SET description=?, default_branch=?, concurrency_json=?, updated_at=? WHERE id=?",
                (description, default_branch, _dumps(concurrency), now, pipeline_id),
            )
            security.audit(conn, now, actor, "pipeline.updated", pipeline_id, changes)
        return self.get_pipeline(pipeline_id)

    def get_pipeline(self, pipeline_id: str) -> dict:
        conn = self.db.conn()
        prow = self._pipeline_row(conn, pipeline_id)
        versions = conn.execute(
            "SELECT version_no, spec_sha256, created_by, created_at, spec_json FROM pipeline_versions "
            "WHERE pipeline_id=? ORDER BY version_no DESC",
            (pipeline_id,),
        ).fetchall()
        latest = versions[0] if versions else None
        out = self._pipeline_dict(prow, int(latest["version_no"]) if latest else 0)
        if latest is not None:
            compiled = compile_spec(_loads(latest["spec_json"], {"jobs": []}))
            out["spec"] = {
                "jobs": compiled["jobs"],
                "levels": compiled["levels"],
                "order": compiled["order"],
                "job_count": compiled["job_count"],
            }
            out["spec_sha256"] = latest["spec_sha256"]
        out["versions"] = [
            {"version_no": r["version_no"], "spec_sha256": r["spec_sha256"],
             "created_by": r["created_by"], "created_at": r["created_at"]}
            for r in versions
        ]
        active = conn.execute(
            "SELECT COUNT(*) FROM runs WHERE pipeline_id=? AND status IN ('queued','running')",
            (pipeline_id,),
        ).fetchone()[0]
        out["active_runs"] = int(active)
        last = conn.execute(
            "SELECT id, status, commit_sha, branch, created_at FROM runs WHERE pipeline_id=? "
            "ORDER BY created_at DESC, id DESC LIMIT 1",
            (pipeline_id,),
        ).fetchone()
        out["last_run"] = dict(last) if last else None
        return out

    def list_pipelines(self) -> list[dict]:
        conn = self.db.conn()
        rows = conn.execute("SELECT * FROM pipelines ORDER BY project, name").fetchall()
        out: list[dict] = []
        for prow in rows:
            latest = conn.execute(
                "SELECT MAX(version_no) AS v FROM pipeline_versions WHERE pipeline_id=?",
                (prow["id"],),
            ).fetchone()
            item = self._pipeline_dict(prow, int(latest["v"]) if latest and latest["v"] else 0)
            item["runs_total"] = int(
                conn.execute("SELECT COUNT(*) FROM runs WHERE pipeline_id=?", (prow["id"],)).fetchone()[0]
            )
            item["active_runs"] = int(
                conn.execute(
                    "SELECT COUNT(*) FROM runs WHERE pipeline_id=? AND status IN ('queued','running')",
                    (prow["id"],),
                ).fetchone()[0]
            )
            last = conn.execute(
                "SELECT id, status, commit_sha, branch, created_at FROM runs WHERE pipeline_id=? "
                "ORDER BY created_at DESC, id DESC LIMIT 1",
                (prow["id"],),
            ).fetchone()
            item["last_run"] = dict(last) if last else None
            out.append(item)
        return out

    def get_version(self, pipeline_id: str, version_no: int) -> dict:
        conn = self.db.conn()
        self._pipeline_row(conn, pipeline_id)
        row = conn.execute(
            "SELECT * FROM pipeline_versions WHERE pipeline_id=? AND version_no=?",
            (pipeline_id, int(version_no)),
        ).fetchone()
        if row is None:
            raise NotFound("流水线版本不存在", pipeline_id=pipeline_id, version_no=version_no)
        return self._version_dict(row)

    # ------------------------------------------------------------------
    # 触发 / 重跑 / 取消
    # ------------------------------------------------------------------

    def trigger(
        self,
        actor: str,
        pipeline_id: str,
        payload: dict,
        idem: tuple[str, str, str, str] | None = None,
    ) -> tuple[dict, bool]:
        """返回 (run_detail, replayed)。idem = (key, method, path, body_sha256)。"""
        now = self.clock.now()
        commit_sha = payload.get("commit_sha")
        if not isinstance(commit_sha, str) or not COMMIT_RE.match(commit_sha):
            raise Invalid("commit_sha 必须是 7-64 位小写十六进制")
        branch = payload.get("branch")
        if not isinstance(branch, str) or not BRANCH_RE.match(branch):
            raise Invalid("branch 非法")
        raw_paths = payload.get("changed_paths")
        changed_paths: list[str] = []
        if raw_paths is not None:
            if not isinstance(raw_paths, list) or len(raw_paths) > MAX_CHANGED_PATHS:
                raise Invalid(f"changed_paths 必须是最多 {MAX_CHANGED_PATHS} 项的字符串数组")
            for item in raw_paths:
                if not isinstance(item, str) or not item or len(item) > 256:
                    raise Invalid("changed_paths 含非法路径")
                if item.startswith("/") or "\\" in item or ".." in item.split("/"):
                    raise Invalid("changed_paths 不能是绝对路径或包含 ..", path=item)
                if item not in changed_paths:
                    changed_paths.append(item)
        priority = payload.get("priority", 0)
        if isinstance(priority, bool) or not isinstance(priority, int) or priority < 0 or priority > 9:
            raise Invalid("priority 必须是 0..9 的整数")
        version_no = payload.get("version_no")

        with self.db.write() as conn:
            prow = self._pipeline_row(conn, pipeline_id)
            if idem is not None:
                key, method, path, body_sha = idem
                hit = security.idem_lookup(conn, key, method, path, body_sha)
                if hit is not None:
                    return hit["body"], True
            if version_no is None:
                vrow = conn.execute(
                    "SELECT * FROM pipeline_versions WHERE pipeline_id=? ORDER BY version_no DESC LIMIT 1",
                    (pipeline_id,),
                ).fetchone()
            else:
                vrow = conn.execute(
                    "SELECT * FROM pipeline_versions WHERE pipeline_id=? AND version_no=?",
                    (pipeline_id, int(version_no)),
                ).fetchone()
            if vrow is None:
                raise NotFound("流水线版本不存在", pipeline_id=pipeline_id, version_no=version_no)
            run_id = ids.run_id()
            self._do_trigger(
                conn, actor, prow, vrow, commit_sha, branch, changed_paths, priority, now,
                run_id=run_id, retry_of=None,
            )
            body = self._run_detail_conn(conn, run_id)
            if idem is not None:
                security.idem_store(
                    conn, now, idem[0], idem[1], idem[2], idem[3], 201, body
                )
        return body, False

    def rerun(self, actor: str, run_id: str) -> dict:
        now = self.clock.now()
        with self.db.write() as conn:
            orig = self._run_row(conn, run_id)
            prow = self._pipeline_row(conn, orig["pipeline_id"])
            vrow = conn.execute(
                "SELECT * FROM pipeline_versions WHERE id=?", (orig["version_id"],)
            ).fetchone()
            if vrow is None:  # pragma: no cover - 版本不可变，不应发生
                raise NotFound("版本不存在", version_id=orig["version_id"])
            new_run_id = ids.run_id()
            self._do_trigger(
                conn, actor, prow, vrow, orig["commit_sha"], orig["branch"],
                _loads(orig["changed_paths_json"], []), int(orig["priority"]), now,
                run_id=new_run_id, retry_of=run_id,
            )
            return self._run_detail_conn(conn, new_run_id)

    def _do_trigger(
        self,
        conn,
        actor: str,
        prow: sqlite3.Row,
        vrow: sqlite3.Row,
        commit_sha: str,
        branch: str,
        changed_paths: list[str],
        priority: int,
        now: float,
        run_id: str,
        retry_of: str | None,
    ) -> str:
        pipeline_id = prow["id"]
        concurrency = _loads(prow["concurrency_json"], {"group_by": "none", "cancel_in_progress": False})
        group_by = concurrency.get("group_by", "none")
        if group_by in ("pipeline", "branch"):
            if group_by == "pipeline":
                active = conn.execute(
                    "SELECT * FROM runs WHERE pipeline_id=? AND status IN ('queued','running') "
                    "ORDER BY created_at ASC",
                    (pipeline_id,),
                ).fetchall()
            else:
                active = conn.execute(
                    "SELECT * FROM runs WHERE pipeline_id=? AND branch=? AND status IN ('queued','running') "
                    "ORDER BY created_at ASC",
                    (pipeline_id, branch),
                ).fetchall()
            if active:
                if not concurrency.get("cancel_in_progress"):
                    raise Conflict(
                        "并发组内已有进行中的运行",
                        group_by=group_by,
                        active_runs=[r["id"] for r in active],
                    )
                for old in active:
                    self._cancel_run(
                        conn, old, now, actor, reason="superseded", superseded_by=run_id
                    )

        compiled = compile_spec(_loads(vrow["spec_json"], {"jobs": []}))
        version_no = int(vrow["version_no"])
        jobs = compiled["jobs"]
        skipped = 0
        conn.execute(
            "INSERT INTO runs(id, pipeline_id, version_id, version_no, project, pipeline_name, commit_sha, "
            "branch, actor, priority, changed_paths_json, status, retry_of, jobs_total, jobs_done, created_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, pipeline_id, vrow["id"], version_no, prow["project"], prow["name"], commit_sha,
             branch, actor, int(priority), _dumps(changed_paths), "queued", retry_of, len(jobs), 0, now),
        )
        for position, job in enumerate(jobs):
            skip = should_skip(job["paths"], changed_paths)
            if skip:
                status = "skipped"
                note = "paths_filtered"
                skipped += 1
            elif job["approval"] and not job["needs"]:
                status = "awaiting_approval"
                note = ""
            elif not job["needs"]:
                status = "queued"
                note = ""
            else:
                status = "blocked"
                note = ""
            conn.execute(
                "INSERT INTO jobs(id, run_id, name, position, level, needs_json, commands_json, "
                "required_labels_json, timeout_sec, max_attempts, attempt, approval, caches_json, "
                "artifacts_json, paths_json, status, fence, queued_at, not_before, note, finished_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,0,?,?,?,?,?,0,?,0,?,?)",
                (ids.job_id(), run_id, job["name"], position, int(compiled["levels"][job["name"]]),
                 _dumps(job["needs"]), _dumps(job["commands"]), _dumps(job["required_labels"]),
                 int(job["timeout_sec"]), int(job["retries"]) + 1, 1 if job["approval"] else 0,
                 _dumps(job["caches"]), _dumps(job["artifacts"]), _dumps(job["paths"]), status,
                 now if status in ("queued", "awaiting_approval") else 0.0, note,
                 now if status in ("skipped",) else None),
            )
        security.audit(
            conn, now, actor, "run.triggered", run_id,
            {"pipeline_id": pipeline_id, "version_no": version_no, "commit_sha": commit_sha,
             "branch": branch, "priority": priority, "jobs_total": len(jobs), "skipped": skipped,
             "retry_of": retry_of},
        )
        self.metrics.inc("kiln_runs_triggered_total")
        self._recompute_run(conn, run_id, now)
        return run_id

    def _cancel_run(
        self, conn, run_row: sqlite3.Row, now: float, actor: str, reason: str,
        superseded_by: str | None = None,
    ) -> None:
        run_id = run_row["id"]
        for jrow in conn.execute(
            "SELECT id FROM jobs WHERE run_id=? AND status='running'", (run_id,)
        ).fetchall():
            conn.execute(
                "UPDATE jobs SET status='cancelled', fence=fence+1, lease_token=NULL, runner_id=NULL, "
                "lease_until=NULL, finished_at=?, note=? WHERE id=?",
                (now, reason, jrow["id"]),
            )
        conn.execute(
            "UPDATE jobs SET status='cancelled', lease_token=NULL, lease_until=NULL, runner_id=NULL, "
            "finished_at=?, note=? WHERE run_id=? AND status IN ('blocked','queued','awaiting_approval')",
            (now, reason, run_id),
        )
        conn.execute(
            "DELETE FROM cache_staging WHERE job_id IN (SELECT id FROM jobs WHERE run_id=?)",
            (run_id,),
        )
        conn.execute(
            "UPDATE runs SET status='cancelled', finished_at=?, reason=?, superseded_by=?, "
            "jobs_done=(SELECT COUNT(*) FROM jobs WHERE run_id=? AND status IN "
            "('success','failed','cancelled','skipped')) WHERE id=?",
            (now, reason, superseded_by, run_id, run_id),
        )
        action = "run.superseded" if superseded_by else "run.cancelled"
        security.audit(
            conn, now, actor, action, run_id,
            {"reason": reason, "superseded_by": superseded_by},
        )
        self.metrics.inc("kiln_runs_finished_total", {"status": "cancelled"})

    def cancel_run(self, actor: str, run_id: str, reason: str = "") -> dict:
        now = self.clock.now()
        reason = (reason or "user_cancelled").strip()[:200] or "user_cancelled"
        with self.db.write() as conn:
            run = self._run_row(conn, run_id)
            if run["status"] not in RUN_ACTIVE:
                raise Conflict("运行已结束，无法取消", status=run["status"])
            self._cancel_run(conn, run, now, actor, reason=reason)
            return self._run_detail_conn(conn, run_id)

    def _recompute_run(self, conn, run_id: str, now: float) -> None:
        """按 DAG 推进 blocked 作业并结算 run 状态；可在同一事务内反复调用（幂等）。"""
        run = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        if run is None or run["status"] not in RUN_ACTIVE:
            return
        while True:
            jobs = conn.execute(
                "SELECT * FROM jobs WHERE run_id=? ORDER BY position", (run_id,)
            ).fetchall()
            by_name = {j["name"]: j for j in jobs}
            changed = False
            for job in jobs:
                if job["status"] != "blocked":
                    continue
                needs = _loads(job["needs_json"], [])
                dep_status = [by_name[n]["status"] for n in needs if n in by_name]
                if any(s in ("failed", "cancelled") for s in dep_status):
                    conn.execute(
                        "UPDATE jobs SET status='cancelled', finished_at=?, note='upstream_failed' WHERE id=?",
                        (now, job["id"]),
                    )
                    changed = True
                elif all(s in ("success", "skipped") for s in dep_status):
                    new_status = "awaiting_approval" if job["approval"] else "queued"
                    conn.execute(
                        "UPDATE jobs SET status=?, queued_at=?, not_before=0 WHERE id=?",
                        (new_status, now, job["id"]),
                    )
                    changed = True
            if not changed:
                break

        statuses = [j["status"] for j in jobs]
        done = sum(1 for s in statuses if s in JOB_TERMINAL)
        run = conn.execute("SELECT * FROM runs WHERE id=?", (run_id,)).fetchone()
        if run["status"] not in RUN_ACTIVE:
            return
        if done >= len(jobs):
            new_status = "failed" if any(s == "failed" for s in statuses) else "success"
            finished = run["finished_at"] if run["finished_at"] is not None else now
            conn.execute(
                "UPDATE runs SET status=?, finished_at=?, jobs_done=? WHERE id=?",
                (new_status, finished, done, run_id),
            )
            security.audit(
                conn, now, "system", "run.finished", run_id,
                {"status": new_status, "jobs_total": len(jobs), "jobs_done": done,
                 "duration": round(max(0.0, now - float(run["created_at"])), 6)},
            )
            self.metrics.inc("kiln_runs_finished_total", {"status": new_status})
        else:
            conn.execute("UPDATE runs SET jobs_done=? WHERE id=?", (done, run_id))

    # ------------------------------------------------------------------
    # 运行 / 作业读取
    # ------------------------------------------------------------------

    def _run_detail_conn(self, conn, run_id: str) -> dict:
        run = self._run_row(conn, run_id)
        out = self._run_dict(run)
        jobs = conn.execute(
            "SELECT * FROM jobs WHERE run_id=? ORDER BY position", (run_id,)
        ).fetchall()
        log_rows = conn.execute(
            "SELECT DISTINCT job_id, attempt FROM job_logs WHERE job_id IN "
            "(SELECT id FROM jobs WHERE run_id=?) ORDER BY attempt",
            (run_id,),
        ).fetchall()
        attempts_by_job: dict[str, list[int]] = {}
        for r in log_rows:
            attempts_by_job.setdefault(r["job_id"], []).append(int(r["attempt"]))
        out["jobs"] = [self._job_dict(j, attempts_by_job.get(j["id"], [])) for j in jobs]
        out["awaiting_approval"] = [j["id"] for j in out["jobs"] if j["status"] == "awaiting_approval"]
        arts = conn.execute(
            "SELECT a.id, a.run_id, a.job_id, j.name AS job_name, a.name, a.sha256, a.size, a.created_at "
            "FROM artifacts a JOIN jobs j ON j.id=a.job_id WHERE a.run_id=? ORDER BY a.created_at, a.id",
            (run_id,),
        ).fetchall()
        out["artifacts"] = [dict(r) for r in arts]
        return out

    def get_run(self, run_id: str) -> dict:
        return self._run_detail_conn(self.db.conn(), run_id)

    def list_runs(
        self,
        pipeline_id: str | None = None,
        status: str | None = None,
        branch: str | None = None,
        commit_sha: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        if status is not None and status not in RUN_STATUSES:
            raise Invalid("status 非法", allowed=list(RUN_STATUSES))
        limit = max(1, min(int(limit), 200))
        offset = max(0, int(offset))
        clauses: list[str] = []
        params: list[Any] = []
        if pipeline_id:
            clauses.append("pipeline_id=?")
            params.append(pipeline_id)
        if status:
            clauses.append("status=?")
            params.append(status)
        if branch:
            clauses.append("branch=?")
            params.append(branch)
        if commit_sha:
            clauses.append("commit_sha=?")
            params.append(commit_sha)
        where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
        conn = self.db.conn()
        total = int(conn.execute(f"SELECT COUNT(*) FROM runs{where}", params).fetchone()[0])
        rows = conn.execute(
            f"SELECT * FROM runs{where} ORDER BY created_at DESC, id DESC LIMIT ? OFFSET ?",
            (*params, limit, offset),
        ).fetchall()
        return {"items": [self._run_dict(r) for r in rows], "total": total, "limit": limit, "offset": offset}

    def get_logs(
        self, run_id: str, job_id: str, attempt: int | None = None, after: int = 0, limit: int = 500
    ) -> dict:
        conn = self.db.conn()
        self._run_row(conn, run_id)
        job = self._job_row(conn, job_id, run_id)
        attempts = [
            int(r["attempt"])
            for r in conn.execute(
                "SELECT DISTINCT attempt FROM job_logs WHERE job_id=? ORDER BY attempt", (job_id,)
            ).fetchall()
        ]
        if attempt is None:
            chosen = attempts[-1] if attempts else 0
        else:
            chosen = int(attempt)
            if chosen < 0:
                raise Invalid("attempt 必须是非负整数")
        after = max(0, int(after))
        limit = max(1, min(int(limit), 2000))
        lines: list[dict] = []
        has_more = False
        if chosen > 0 and chosen in attempts:
            rows = conn.execute(
                "SELECT seq, ts, text FROM job_logs WHERE job_id=? AND attempt=? AND seq>? "
                "ORDER BY seq ASC LIMIT ?",
                (job_id, chosen, after, limit + 1),
            ).fetchall()
            has_more = len(rows) > limit
            rows = rows[:limit]
            lines = [{"seq": int(r["seq"]), "ts": r["ts"], "text": r["text"]} for r in rows]
        next_after = lines[-1]["seq"] if lines else after
        return {
            "run_id": run_id,
            "job_id": job_id,
            "job_status": job["status"],
            "attempt": chosen,
            "attempts": attempts,
            "lines": lines,
            "next_after": next_after,
            "has_more": has_more,
        }

    # ------------------------------------------------------------------
    # 审批门
    # ------------------------------------------------------------------

    def approve_job(self, actor: str, run_id: str, job_id: str, decision: str, note: str = "") -> dict:
        if decision not in ("approve", "reject"):
            raise Invalid("decision 必须是 approve 或 reject")
        note = (note or "").strip()
        if len(note) > 200:
            raise Invalid("note 不能超过 200 字符")
        now = self.clock.now()
        with self.db.write() as conn:
            run = self._run_row(conn, run_id)
            job = self._job_row(conn, job_id, run_id)
            if run["status"] not in RUN_ACTIVE:
                raise Conflict("运行已结束", status=run["status"])
            if job["status"] != "awaiting_approval":
                raise Conflict("作业不在待审批状态", status=job["status"])
            if decision == "approve":
                text = f"approved by {actor}" + (f": {note}" if note else "")
                conn.execute(
                    "UPDATE jobs SET status='success', attempt=1, started_at=COALESCE(started_at, ?), "
                    "finished_at=?, note=? WHERE id=?",
                    (now, now, text[:200], job_id),
                )
                security.audit(conn, now, actor, "job.approved", job_id,
                               {"run_id": run_id, "note": note})
            else:
                text = f"rejected by {actor}" + (f": {note}" if note else "")
                conn.execute(
                    "UPDATE jobs SET status='failed', attempt=1, started_at=COALESCE(started_at, ?), "
                    "finished_at=?, note=? WHERE id=?",
                    (now, now, text[:200], job_id),
                )
                security.audit(conn, now, actor, "job.rejected", job_id,
                               {"run_id": run_id, "note": note})
                self.metrics.inc("kiln_jobs_completed_total", {"result": "approval_rejected"})
            self._recompute_run(conn, run_id, now)
            return self._run_detail_conn(conn, run_id)

    # ------------------------------------------------------------------
    # 执行器注册 / 心跳 / 领取 / 上报
    # ------------------------------------------------------------------

    def register_runner(self, actor: str, payload: dict) -> dict:
        name = _check_slug(payload.get("name"), "name")
        raw_labels = payload.get("labels") or []
        if not isinstance(raw_labels, list) or len(raw_labels) > 16:
            raise Invalid("labels 必须是最多 16 项的字符串数组")
        labels: list[str] = []
        for label in raw_labels:
            if not isinstance(label, str) or not LABEL_RE.match(label):
                raise Invalid("labels 含非法标签", label=label)
            if label not in labels:
                labels.append(label)
        capacity = payload.get("capacity", 1)
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1 or capacity > 16:
            raise Invalid("capacity 必须是 1..16 的整数")
        lease_sec = payload.get("lease_sec", 15.0)
        if isinstance(lease_sec, bool) or not isinstance(lease_sec, (int, float)):
            raise Invalid("lease_sec 必须是数字")
        if lease_sec < 1 or lease_sec > 120:
            raise Invalid("lease_sec 必须在 1..120 秒")
        now = self.clock.now()
        rid = ids.runner_id()
        prefix, digest, plaintext = security.new_runner_credentials()
        with self.db.write() as conn:
            dup = conn.execute("SELECT id FROM runners WHERE name=?", (name,)).fetchone()
            if dup is not None:
                raise Conflict("执行器名称已存在", name=name)
            conn.execute(
                "INSERT INTO runners(id, name, labels_json, capacity, lease_sec, token_prefix, token_digest, "
                "created_at, last_heartbeat) VALUES (?,?,?,?,?,?,?,?,NULL)",
                (rid, name, _dumps(labels), capacity, float(lease_sec), prefix, digest, now),
            )
            security.audit(conn, now, actor, "runner.registered", rid,
                           {"name": name, "labels": labels, "capacity": capacity, "lease_sec": float(lease_sec)})
        return {
            "runner_id": rid,
            "name": name,
            "labels": labels,
            "capacity": capacity,
            "lease_sec": float(lease_sec),
            "runner_token": plaintext,
            "created_at": now,
        }

    def runner_heartbeat(self, runner_id: str) -> dict:
        now = self.clock.now()
        with self.db.write() as conn:
            rrow = conn.execute("SELECT * FROM runners WHERE id=?", (runner_id,)).fetchone()
            if rrow is None:
                raise NotFound("执行器不存在", runner_id=runner_id)
            conn.execute("UPDATE runners SET last_heartbeat=? WHERE id=?", (now, runner_id))
            until = now + float(rrow["lease_sec"])
            row = conn.execute(
                "UPDATE jobs SET lease_until=? WHERE runner_id=? AND status='running'",
                (until, runner_id),
            )
            security.audit(conn, now, f"runner:{rrow['name']}", "runner.heartbeat", runner_id,
                           {"running_jobs": row.rowcount})
            return {
                "runner_id": runner_id,
                "server_time": now,
                "lease_sec": float(rrow["lease_sec"]),
                "lease_until": until,
                "running_jobs": int(row.rowcount),
                "status": "online",
            }

    def runner_claim(self, runner_id: str, max_jobs: int | None = None) -> list[dict]:
        if max_jobs is not None and (isinstance(max_jobs, bool) or not isinstance(max_jobs, int) or max_jobs < 1):
            raise Invalid("max_jobs 必须是正整数")
        now = self.clock.now()
        payloads: list[dict] = []
        with self.db.write() as conn:
            rrow = conn.execute("SELECT * FROM runners WHERE id=?", (runner_id,)).fetchone()
            if rrow is None:
                raise NotFound("执行器不存在", runner_id=runner_id)
            conn.execute("UPDATE runners SET last_heartbeat=? WHERE id=?", (now, runner_id))
            running = int(conn.execute(
                "SELECT COUNT(*) FROM jobs WHERE runner_id=? AND status='running'", (runner_id,)
            ).fetchone()[0])
            free = int(rrow["capacity"]) - running
            if max_jobs is not None:
                free = min(free, max_jobs)
            if free <= 0:
                return []
            labels = set(_loads(rrow["labels_json"], []))
            candidates = conn.execute(
                "SELECT j.*, r.priority AS run_priority, r.branch AS run_branch, "
                "r.commit_sha AS run_commit, r.version_no AS run_version_no, r.pipeline_id AS run_pipeline, "
                "r.project AS run_project, r.pipeline_name AS run_pipeline_name, r.status AS run_status "
                "FROM jobs j JOIN runs r ON r.id=j.run_id "
                "WHERE j.status='queued' AND j.not_before<=? AND r.status IN ('queued','running') "
                "ORDER BY r.priority DESC, j.queued_at ASC, j.rowid ASC LIMIT 500",
                (now,),
            ).fetchall()
            for cand in candidates:
                if len(payloads) >= free:
                    break
                need = set(_loads(cand["required_labels_json"], []))
                if not need.issubset(labels):
                    continue
                token = ids.token(24)
                fence = int(cand["fence"]) + 1
                attempt = int(cand["attempt"]) + 1
                lease_until = now + float(rrow["lease_sec"])
                conn.execute(
                    "UPDATE jobs SET status='running', attempt=?, fence=?, lease_token=?, runner_id=?, "
                    "lease_until=?, log_seq=0, started_at=COALESCE(started_at, ?) WHERE id=?",
                    (attempt, fence, token, runner_id, lease_until, now, cand["id"]),
                )
                conn.execute(
                    "UPDATE runs SET started_at=COALESCE(started_at, ?), "
                    "status=CASE WHEN status='queued' THEN 'running' ELSE status END WHERE id=?",
                    (now, cand["run_id"]),
                )
                security.audit(
                    conn, now, f"runner:{rrow['name']}", "job.claimed", cand["id"],
                    {"run_id": cand["run_id"], "attempt": attempt, "fence": fence},
                )
                self.metrics.inc("kiln_jobs_claimed_total")
                payloads.append({
                    "job_id": cand["id"],
                    "run_id": cand["run_id"],
                    "pipeline_id": cand["run_pipeline"],
                    "project": cand["run_project"],
                    "pipeline_name": cand["run_pipeline_name"],
                    "name": cand["name"],
                    "attempt": attempt,
                    "max_attempts": int(cand["max_attempts"]),
                    "fence": fence,
                    "lease_token": token,
                    "lease_until": lease_until,
                    "lease_sec": float(rrow["lease_sec"]),
                    "commands": _loads(cand["commands_json"], []),
                    "timeout_sec": int(cand["timeout_sec"]),
                    "caches": _loads(cand["caches_json"], []),
                    "artifacts": _loads(cand["artifacts_json"], []),
                    "env": {
                        "KILN_RUN_ID": cand["run_id"],
                        "KILN_PIPELINE": f"{cand['run_project']}/{cand['run_pipeline_name']}",
                        "KILN_JOB": cand["name"],
                        "KILN_ATTEMPT": str(attempt),
                        "KILN_COMMIT_SHA": cand["run_commit"],
                        "KILN_BRANCH": cand["run_branch"],
                    },
                })
        return payloads

    def _check_lease(self, conn, runner_id: str, job_id: str, fence: Any, lease_token: Any) -> sqlite3.Row:
        job = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        reason = None
        if job is None:
            reason = "job_not_found"
        elif job["status"] != "running":
            reason = f"job_{job['status']}"
        elif job["runner_id"] != runner_id:
            reason = "runner_mismatch"
        elif isinstance(fence, bool) or not isinstance(fence, int) or int(fence) != int(job["fence"]):
            reason = "fence_mismatch"
        elif not isinstance(lease_token, str) or not security.hmac.compare_digest(
            str(job["lease_token"] or ""), lease_token
        ):
            reason = "token_mismatch"
        if reason:
            self.metrics.inc("kiln_leases_lost_total", {"reason": reason})
            raise LeaseLost("租约已失效", reason=reason, job_id=job_id)
        return job

    def complete_job(
        self,
        runner_id: str,
        job_id: str,
        fence: Any,
        lease_token: Any,
        exit_code: Any,
        tests: Any = None,
        note: str = "",
    ) -> dict:
        if isinstance(exit_code, bool) or not isinstance(exit_code, int):
            raise Invalid("exit_code 必须是整数")
        if exit_code < -1 or exit_code > 255:
            raise Invalid("exit_code 必须在 -1..255")
        normalized_tests = _normalize_tests(tests)
        note = (note or "").strip()
        if len(note) > 200:
            raise Invalid("note 不能超过 200 字符")
        now = self.clock.now()
        evicted: list[str] = []
        with self.db.write() as conn:
            job = self._check_lease(conn, runner_id, job_id, fence, lease_token)
            run = self._run_row(conn, job["run_id"])
            stage = conn.execute(
                "SELECT * FROM cache_staging WHERE job_id=?", (job_id,)
            ).fetchall()
            if exit_code == 0:
                conn.execute(
                    "UPDATE jobs SET status='success', exit_code=0, tests_json=?, note=?, finished_at=?, "
                    "lease_token=NULL, lease_until=NULL, runner_id=NULL WHERE id=?",
                    (_dumps(normalized_tests) if normalized_tests is not None else None, note, now, job_id),
                )
                for st in stage:
                    evicted.extend(self._promote_cache(
                        conn, job, run, st["name"], st["sha256"], int(st["size"]), now
                    ))
                conn.execute("DELETE FROM cache_staging WHERE job_id=?", (job_id,))
                security.audit(conn, now, f"runner:{runner_id}", "job.succeeded", job_id,
                               {"run_id": job["run_id"], "attempt": int(job["attempt"]),
                                "fence": int(job["fence"]), "caches_saved": [s["name"] for s in stage]})
                self.metrics.inc("kiln_jobs_completed_total", {"result": "success"})
            else:
                conn.execute("DELETE FROM cache_staging WHERE job_id=?", (job_id,))
                if int(job["attempt"]) < int(job["max_attempts"]):
                    delay = self.retry_backoff * (2 ** max(0, int(job["attempt"]) - 1))
                    not_before = now + delay
                    conn.execute(
                        "UPDATE jobs SET status='queued', exit_code=?, tests_json=?, note=?, "
                        "lease_token=NULL, lease_until=NULL, runner_id=NULL, queued_at=?, not_before=?, "
                        "fence=fence+1 WHERE id=?",
                        (exit_code, _dumps(normalized_tests) if normalized_tests is not None else None,
                         note, now, not_before, job_id),
                    )
                    security.audit(
                        conn, now, f"runner:{runner_id}", "job.retry_scheduled", job_id,
                        {"run_id": job["run_id"], "attempt": int(job["attempt"]),
                         "exit_code": exit_code, "next_attempt_at": round(not_before, 6)},
                    )
                    self.metrics.inc("kiln_job_retries_total")
                else:
                    conn.execute(
                        "UPDATE jobs SET status='failed', exit_code=?, tests_json=?, note=?, finished_at=?, "
                        "lease_token=NULL, lease_until=NULL, runner_id=NULL WHERE id=?",
                        (exit_code, _dumps(normalized_tests) if normalized_tests is not None else None,
                         note, now, job_id),
                    )
                    security.audit(
                        conn, now, f"runner:{runner_id}", "job.failed", job_id,
                        {"run_id": job["run_id"], "attempt": int(job["attempt"]),
                         "exit_code": exit_code, "fence": int(job["fence"])},
                    )
                    self.metrics.inc("kiln_jobs_completed_total", {"result": "failed"})
            self._recompute_run(conn, job["run_id"], now)
            detail = self._run_detail_conn(conn, job["run_id"])
        self._cleanup_blobs(evicted)
        return detail

    # ------------------------------------------------------------------
    # 日志
    # ------------------------------------------------------------------

    def append_log(self, runner_id: str, job_id: str, fence: Any, lease_token: Any,
                   seq: Any, text: Any) -> dict:
        if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
            raise Invalid("seq 必须是正整数")
        if not isinstance(text, str) or not text:
            raise Invalid("日志内容不能为空")
        if len(text) > MAX_LOG_CHARS:
            raise PayloadTooLarge("单条日志超过上限", max_chars=MAX_LOG_CHARS)
        now = self.clock.now()
        with self.db.write() as conn:
            job = self._check_lease(conn, runner_id, job_id, fence, lease_token)
            expected = int(job["log_seq"]) + 1
            if seq != expected:
                raise Conflict("日志序号不连续", expected_seq=expected, got=seq)
            conn.execute(
                "INSERT INTO job_logs(job_id, attempt, seq, ts, text) VALUES (?,?,?,?,?)",
                (job_id, int(job["attempt"]), seq, now, text),
            )
            conn.execute("UPDATE jobs SET log_seq=? WHERE id=?", (seq, job_id))
            return {"job_id": job_id, "attempt": int(job["attempt"]), "seq": seq,
                    "expected_next": seq + 1}

    # ------------------------------------------------------------------
    # 缓存
    # ------------------------------------------------------------------

    @staticmethod
    def _decode_b64(data_b64: Any, limit: int) -> bytes:
        if not isinstance(data_b64, str):
            raise Invalid("data_b64 必须是 base64 字符串")
        if len(data_b64) > (limit * 4) // 3 + 16:
            raise PayloadTooLarge("数据超过大小上限", limit_bytes=limit)
        try:
            data = base64.b64decode(data_b64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise Invalid("data_b64 不是合法 base64") from exc
        if len(data) > limit:
            raise PayloadTooLarge("数据超过大小上限", limit_bytes=limit)
        return data

    def _require_declared(self, job: sqlite3.Row, field: str, name: Any) -> str:
        if not isinstance(name, str):
            raise Invalid(f"{field} 名称非法")
        declared = _loads(job[f"{field}_json"], [])
        if name not in declared:
            raise Invalid(f"作业未声明该{('缓存' if field == 'caches' else '产物')}", name=name, declared=declared)
        return name

    def restore_cache(self, runner_id: str, job_id: str, name: str,
                      fence: Any, lease_token: Any) -> dict:
        now = self.clock.now()
        with self.db.write() as conn:
            job = self._check_lease(conn, runner_id, job_id, fence, lease_token)
            self._require_declared(job, "caches", name)
            run = self._run_row(conn, job["run_id"])
            prow = self._pipeline_row(conn, run["pipeline_id"])
            branch = run["branch"]
            default_branch = prow["default_branch"]
            entry = conn.execute(
                "SELECT e.*, p.branch AS ptr_branch FROM cache_pointers p JOIN cache_entries e "
                "ON e.id=p.entry_id WHERE p.pipeline_id=? AND p.name=? AND p.branch=?",
                (run["pipeline_id"], name, branch),
            ).fetchone()
            fallback = False
            if entry is None and branch != default_branch:
                entry = conn.execute(
                    "SELECT e.*, p.branch AS ptr_branch FROM cache_pointers p JOIN cache_entries e "
                    "ON e.id=p.entry_id WHERE p.pipeline_id=? AND p.name=? AND p.branch=?",
                    (run["pipeline_id"], name, default_branch),
                ).fetchone()
                fallback = entry is not None
            if entry is None:
                self.metrics.inc("kiln_cache_restore_total", {"result": "miss"})
                return {"hit": False, "name": name, "branch": branch}
            data = self.blobs.get(entry["sha256"])
            conn.execute(
                "UPDATE cache_entries SET hits=hits+1, last_used_at=? WHERE id=?",
                (now, entry["id"]),
            )
            self.metrics.inc("kiln_cache_restore_total", {"result": "fallback" if fallback else "hit"})
            return {
                "hit": True,
                "name": name,
                "branch": branch,
                "entry_id": entry["id"],
                "from_branch": entry["ptr_branch"],
                "fallback": fallback,
                "sha256": entry["sha256"],
                "size": int(entry["size"]),
                "data_b64": base64.b64encode(data).decode("ascii"),
            }

    def save_cache(self, runner_id: str, job_id: str, name: str,
                   fence: Any, lease_token: Any, data_b64: Any) -> dict:
        now = self.clock.now()
        # 先在事务外写 blob（避免持写锁做文件 IO），随后在事务内校验租约与声明
        check_conn = self.db.conn()
        pre_job = check_conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if pre_job is None:
            raise LeaseLost("租约已失效", reason="job_not_found", job_id=job_id)
        self._require_declared(pre_job, "caches", name)
        data = self._decode_b64(data_b64, self.max_cache_bytes)
        sha, size = self.blobs.put(data)
        try:
            with self.db.write() as conn:
                job = self._check_lease(conn, runner_id, job_id, fence, lease_token)
                self._require_declared(job, "caches", name)
                conn.execute(
                    "INSERT INTO cache_staging(job_id, name, sha256, size, created_at) VALUES (?,?,?,?,?) "
                    "ON CONFLICT(job_id, name) DO UPDATE SET sha256=excluded.sha256, size=excluded.size, "
                    "created_at=excluded.created_at",
                    (job_id, name, sha, size, now),
                )
                return {"staged": True, "name": name, "sha256": sha, "size": size}
        except Exception:
            self._cleanup_blobs([sha])
            raise

    def _promote_cache(self, conn, job: sqlite3.Row, run: sqlite3.Row,
                       name: str, sha: str, size: int, now: float) -> list[str]:
        pipeline_id = run["pipeline_id"]
        branch = run["branch"]
        entry_id = ids.cache_id()
        conn.execute(
            "INSERT INTO cache_entries(id, pipeline_id, name, branch, sha256, size, job_id, "
            "created_at, last_used_at, hits) VALUES (?,?,?,?,?,?,?,?,?,0)",
            (entry_id, pipeline_id, name, branch, sha, size, job["id"], now, now),
        )
        conn.execute(
            "INSERT INTO cache_pointers(pipeline_id, name, branch, entry_id, updated_at) VALUES (?,?,?,?,?) "
            "ON CONFLICT(pipeline_id, name, branch) DO UPDATE SET entry_id=excluded.entry_id, "
            "updated_at=excluded.updated_at",
            (pipeline_id, name, branch, entry_id, now),
        )
        return self._evict_cache(conn, pipeline_id, name)

    def _evict_cache(self, conn, pipeline_id: str, name: str) -> list[str]:
        entries = conn.execute(
            "SELECT * FROM cache_entries WHERE pipeline_id=? AND name=? ORDER BY created_at DESC, id DESC",
            (pipeline_id, name),
        ).fetchall()
        if not entries:
            return []
        referenced = {
            r["entry_id"]
            for r in conn.execute(
                "SELECT entry_id FROM cache_pointers WHERE pipeline_id=? AND name=?",
                (pipeline_id, name),
            ).fetchall()
        }
        evicted: dict[str, sqlite3.Row] = {}
        keep_history = self.cache_keep_versions - 1
        by_branch: dict[str, list[sqlite3.Row]] = {}
        for e in entries:
            by_branch.setdefault(e["branch"], []).append(e)
        for items in by_branch.values():
            history = [e for e in items if e["id"] not in referenced]
            for e in history[keep_history:]:
                evicted[e["id"]] = e
        remaining = [e for e in entries if e["id"] not in evicted]

        def total_size(rows: list[sqlite3.Row]) -> int:
            return sum(int(e["size"]) for e in rows)

        while remaining and total_size(remaining) > self.cache_quota_bytes:
            unref = [e for e in remaining if e["id"] not in referenced]
            pool = unref if unref else remaining
            victim = min(pool, key=lambda e: (float(e["last_used_at"]), float(e["created_at"]), e["id"]))
            evicted[victim["id"]] = victim
            remaining = [e for e in remaining if e["id"] != victim["id"]]
            if victim["id"] in referenced:
                conn.execute(
                    "DELETE FROM cache_pointers WHERE pipeline_id=? AND name=? AND entry_id=?",
                    (pipeline_id, name, victim["id"]),
                )
                referenced.discard(victim["id"])
        shas: list[str] = []
        for eid, entry in evicted.items():
            conn.execute("DELETE FROM cache_entries WHERE id=?", (eid,))
            conn.execute(
                "DELETE FROM cache_pointers WHERE pipeline_id=? AND name=? AND entry_id=?",
                (pipeline_id, name, eid),
            )
            shas.append(entry["sha256"])
        if evicted:
            self.metrics.inc("kiln_cache_evictions_total", value=len(evicted))
        return shas

    def _cleanup_blobs(self, shas: list[str]) -> None:
        seen: set[str] = set()
        for sha in shas:
            if not sha or sha in seen:
                continue
            seen.add(sha)
            refs = int(self.db.scalar(
                "SELECT (SELECT COUNT(*) FROM cache_entries WHERE sha256=?) + "
                "(SELECT COUNT(*) FROM artifacts WHERE sha256=?) + "
                "(SELECT COUNT(*) FROM cache_staging WHERE sha256=?)",
                (sha, sha, sha), 0,
            ) or 0)
            if refs == 0:
                self.blobs.delete(sha)

    # ------------------------------------------------------------------
    # 产物
    # ------------------------------------------------------------------

    def upload_artifact(self, runner_id: str, job_id: str, name: str,
                        fence: Any, lease_token: Any, data_b64: Any) -> dict:
        if not isinstance(name, str) or not ARTIFACT_NAME_RE.match(name):
            raise Invalid("产物名称非法", name=name)
        now = self.clock.now()
        check_conn = self.db.conn()
        pre_job = check_conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if pre_job is None:
            raise LeaseLost("租约已失效", reason="job_not_found", job_id=job_id)
        self._require_declared(pre_job, "artifacts", name)
        data = self._decode_b64(data_b64, self.max_artifact_bytes)
        sha, size = self.blobs.put(data)
        old_sha: str | None = None
        try:
            with self.db.write() as conn:
                job = self._check_lease(conn, runner_id, job_id, fence, lease_token)
                self._require_declared(job, "artifacts", name)
                existing = conn.execute(
                    "SELECT * FROM artifacts WHERE job_id=? AND name=?", (job_id, name)
                ).fetchone()
                if existing is not None:
                    old_sha = existing["sha256"]
                    artifact_id = existing["id"]
                    conn.execute(
                        "UPDATE artifacts SET sha256=?, size=?, created_at=? WHERE id=?",
                        (sha, size, now, artifact_id),
                    )
                else:
                    artifact_id = ids.artifact_id()
                    conn.execute(
                        "INSERT INTO artifacts(id, run_id, job_id, name, sha256, size, created_at) "
                        "VALUES (?,?,?,?,?,?,?)",
                        (artifact_id, job["run_id"], job_id, name, sha, size, now),
                    )
                security.audit(conn, now, f"runner:{runner_id}", "artifact.uploaded", artifact_id,
                               {"run_id": job["run_id"], "job_id": job_id, "name": name,
                                "sha256": sha, "size": size})
                self.metrics.inc("kiln_artifacts_uploaded_total")
                return {
                    "id": artifact_id,
                    "run_id": job["run_id"],
                    "job_id": job_id,
                    "name": name,
                    "sha256": sha,
                    "size": size,
                    "created_at": now,
                }
        except Exception:
            self._cleanup_blobs([sha])
            raise
        finally:
            if old_sha and old_sha != sha:
                self._cleanup_blobs([old_sha])

    def list_artifacts(self, run_id: str) -> list[dict]:
        conn = self.db.conn()
        self._run_row(conn, run_id)
        rows = conn.execute(
            "SELECT a.id, a.run_id, a.job_id, j.name AS job_name, a.name, a.sha256, a.size, a.created_at "
            "FROM artifacts a JOIN jobs j ON j.id=a.job_id WHERE a.run_id=? ORDER BY a.created_at, a.id",
            (run_id,),
        ).fetchall()
        return [dict(r) for r in rows]

    def download_artifact(self, artifact_id: str) -> dict:
        conn = self.db.conn()
        row = conn.execute("SELECT * FROM artifacts WHERE id=?", (artifact_id,)).fetchone()
        if row is None:
            raise NotFound("产物不存在", artifact_id=artifact_id)
        data = self.blobs.get(row["sha256"])
        return {"artifact": dict(row), "data": data}

    # ------------------------------------------------------------------
    # 执行器列表 / 缓存视图
    # ------------------------------------------------------------------

    def list_runners(self) -> list[dict]:
        now = self.clock.now()
        conn = self.db.conn()
        rows = conn.execute("SELECT * FROM runners ORDER BY created_at").fetchall()
        out: list[dict] = []
        for row in rows:
            running = int(conn.execute(
                "SELECT COUNT(*) FROM jobs WHERE runner_id=? AND status='running'", (row["id"],)
            ).fetchone()[0])
            out.append(self._runner_dict(row, now, running))
        return out

    def get_cache_view(self, pipeline_id: str) -> dict:
        conn = self.db.conn()
        self._pipeline_row(conn, pipeline_id)
        pointers = conn.execute(
            "SELECT p.name, p.branch, p.entry_id, p.updated_at, e.sha256, e.size, e.hits "
            "FROM cache_pointers p JOIN cache_entries e ON e.id=p.entry_id "
            "WHERE p.pipeline_id=? ORDER BY p.name, p.branch",
            (pipeline_id,),
        ).fetchall()
        entries = conn.execute(
            "SELECT * FROM cache_entries WHERE pipeline_id=? ORDER BY created_at DESC, id DESC LIMIT 200",
            (pipeline_id,),
        ).fetchall()
        total_bytes = int(conn.execute(
            "SELECT COALESCE(SUM(size), 0) FROM cache_entries WHERE pipeline_id=?", (pipeline_id,)
        ).fetchone()[0])
        return {
            "pipeline_id": pipeline_id,
            "pointers": [dict(r) for r in pointers],
            "entries": [dict(r) for r in entries],
            "totals": {"entries": len(entries), "bytes": total_bytes},
        }

    # ------------------------------------------------------------------
    # 租约过期巡检
    # ------------------------------------------------------------------

    def sweep(self, now: float | None = None) -> dict:
        now = self.clock.now() if now is None else float(now)
        requeued = 0
        failed = 0
        affected: set[str] = set()
        evicted: list[str] = []
        with self.db.write() as conn:
            rows = conn.execute(
                "SELECT * FROM jobs WHERE status='running' AND lease_until IS NOT NULL AND lease_until < ? "
                "ORDER BY lease_until ASC",
                (now,),
            ).fetchall()
            for job in rows:
                affected.add(job["run_id"])
                conn.execute("DELETE FROM cache_staging WHERE job_id=?", (job["id"],))
                if int(job["attempt"]) < int(job["max_attempts"]):
                    delay = self.retry_backoff * (2 ** max(0, int(job["attempt"]) - 1))
                    not_before = now + delay
                    conn.execute(
                        "UPDATE jobs SET status='queued', fence=fence+1, lease_token=NULL, runner_id=NULL, "
                        "lease_until=NULL, note='lease_expired', queued_at=?, not_before=? WHERE id=?",
                        (now, not_before, job["id"]),
                    )
                    requeued += 1
                    self.metrics.inc("kiln_lease_expired_total", {"action": "requeued"})
                    self.metrics.inc("kiln_job_retries_total")
                    security.audit(
                        conn, now, "system", "job.lease_expired", job["id"],
                        {"run_id": job["run_id"], "attempt": int(job["attempt"]),
                         "requeued": True, "next_attempt_at": round(not_before, 6)},
                    )
                else:
                    conn.execute(
                        "UPDATE jobs SET status='failed', fence=fence+1, lease_token=NULL, runner_id=NULL, "
                        "lease_until=NULL, exit_code=NULL, note='lease_expired', finished_at=? WHERE id=?",
                        (now, job["id"]),
                    )
                    failed += 1
                    self.metrics.inc("kiln_lease_expired_total", {"action": "failed"})
                    self.metrics.inc("kiln_jobs_completed_total", {"result": "lease_expired"})
                    security.audit(
                        conn, now, "system", "job.lease_expired", job["id"],
                        {"run_id": job["run_id"], "attempt": int(job["attempt"]), "requeued": False},
                    )
            for run_id in sorted(affected):
                self._recompute_run(conn, run_id, now)
            _ = evicted
        return {"requeued": requeued, "failed": failed, "runs": sorted(affected), "checked_at": now}

    # ------------------------------------------------------------------
    # 总览与指标
    # ------------------------------------------------------------------

    def overview(self) -> dict:
        conn = self.db.conn()
        now = self.clock.now()
        runs_by_status = {s: 0 for s in RUN_STATUSES}
        for r in conn.execute("SELECT status, COUNT(*) AS n FROM runs GROUP BY status").fetchall():
            runs_by_status[str(r["status"])] = int(r["n"])
        jobs_by_status = {s: 0 for s in JOB_ACTIVE + JOB_TERMINAL}
        for r in conn.execute("SELECT status, COUNT(*) AS n FROM jobs GROUP BY status").fetchall():
            jobs_by_status[str(r["status"])] = int(r["n"])
        runners = self.list_runners()
        awaiting_rows = conn.execute(
            "SELECT j.id AS job_id, j.name AS job_name, r.id AS run_id, r.project, r.pipeline_name, "
            "r.branch, r.commit_sha, r.actor, j.queued_at FROM jobs j JOIN runs r ON r.id=j.run_id "
            "WHERE j.status='awaiting_approval' ORDER BY j.queued_at ASC LIMIT 10"
        ).fetchall()
        recent = conn.execute(
            "SELECT * FROM runs ORDER BY created_at DESC, id DESC LIMIT 8"
        ).fetchall()
        active = conn.execute(
            "SELECT * FROM runs WHERE status IN ('queued','running') ORDER BY created_at DESC LIMIT 12"
        ).fetchall()
        cache_bytes = int(conn.execute("SELECT COALESCE(SUM(size),0) FROM cache_entries").fetchone()[0])
        art_bytes = int(conn.execute("SELECT COALESCE(SUM(size),0) FROM artifacts").fetchone()[0])
        return {
            "generated_at": now,
            "pipelines_total": int(conn.execute("SELECT COUNT(*) FROM pipelines").fetchone()[0]),
            "runs_total": sum(runs_by_status.values()),
            "runs_by_status": runs_by_status,
            "jobs_by_status": jobs_by_status,
            "queue_depth": jobs_by_status["queued"],
            "runners": {
                "total": len(runners),
                "online": sum(1 for r in runners if r["status"] == "online"),
                "slots": sum(int(r["capacity"]) for r in runners),
                "busy_slots": sum(int(r["running_jobs"]) for r in runners),
            },
            "awaiting_approvals": [dict(r) for r in awaiting_rows],
            "recent_runs": [self._run_dict(r) for r in recent],
            "active_runs": [self._run_dict(r) for r in active],
            "cache": {
                "entries": int(conn.execute("SELECT COUNT(*) FROM cache_entries").fetchone()[0]),
                "bytes": cache_bytes,
            },
            "artifacts": {
                "count": int(conn.execute("SELECT COUNT(*) FROM artifacts").fetchone()[0]),
                "bytes": art_bytes,
            },
        }

    def gauges(self) -> list[tuple[str, str, dict[str, Any] | None, float]]:
        conn = self.db.conn()
        def count(sql: str, params: tuple = ()) -> float:
            return float(conn.execute(sql, params).fetchone()[0] or 0)
        now = self.clock.now()
        online = 0
        for r in conn.execute("SELECT last_heartbeat, lease_sec FROM runners").fetchall():
            if r["last_heartbeat"] is not None and now - float(r["last_heartbeat"]) <= float(r["lease_sec"]):
                online += 1
        return [
            ("kiln_runs_active", "进行中的运行数", None,
             count("SELECT COUNT(*) FROM runs WHERE status IN ('queued','running')")),
            ("kiln_jobs_queued", "等待被领取的作业数", None,
             count("SELECT COUNT(*) FROM jobs WHERE status='queued'")),
            ("kiln_jobs_running", "执行中的作业数", None,
             count("SELECT COUNT(*) FROM jobs WHERE status='running'")),
            ("kiln_jobs_awaiting_approval", "等待人工审批的作业数", None,
             count("SELECT COUNT(*) FROM jobs WHERE status='awaiting_approval'")),
            ("kiln_runners_online", "在线执行器数", None, float(online)),
            ("kiln_cache_bytes", "缓存条目占用字节数", None,
             count("SELECT COALESCE(SUM(size),0) FROM cache_entries")),
            ("kiln_artifact_bytes", "产物占用字节数", None,
             count("SELECT COALESCE(SUM(size),0) FROM artifacts")),
        ]
