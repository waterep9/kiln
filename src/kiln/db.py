"""SQLite 持久层。

约束（沿用本系列验证过的做法）：
1. WAL 是库级设置只初始化一次；`synchronous=NORMAL`/`busy_timeout` 是每连接的，在
   线程局部连接首次创建时设置。
2. 进程级写锁 + `BEGIN IMMEDIATE` 把写事务串行化：一次 trigger / 一次 claim /
   一次 complete 内的所有状态迁移、审计、幂等都落在同一个事务里原子提交。
3. 剧本里的逻辑时间全部由调用方显式传入 `now`（来自可注入时钟），数据库不取时间。
"""

from __future__ import annotations

import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Any, Iterable, Sequence

TABLES = (
    "api_keys",
    "pipelines",
    "pipeline_versions",
    "runs",
    "jobs",
    "runners",
    "job_logs",
    "cache_entries",
    "cache_pointers",
    "cache_staging",
    "artifacts",
    "idempotency",
    "audit",
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS api_keys (
  id         TEXT PRIMARY KEY,
  name       TEXT NOT NULL UNIQUE,
  prefix     TEXT NOT NULL UNIQUE,
  digest     TEXT NOT NULL,
  scopes     TEXT NOT NULL,
  created_at REAL NOT NULL,
  revoked_at REAL
);

CREATE TABLE IF NOT EXISTS pipelines (
  id               TEXT PRIMARY KEY,
  project          TEXT NOT NULL,
  name             TEXT NOT NULL,
  description      TEXT NOT NULL DEFAULT '',
  default_branch   TEXT NOT NULL DEFAULT 'main',
  concurrency_json TEXT NOT NULL DEFAULT '{"group_by":"none","cancel_in_progress":false}',
  created_at       REAL NOT NULL,
  updated_at       REAL NOT NULL,
  UNIQUE(project, name)
);

CREATE TABLE IF NOT EXISTS pipeline_versions (
  id           TEXT PRIMARY KEY,
  pipeline_id  TEXT NOT NULL,
  version_no   INTEGER NOT NULL,
  spec_json    TEXT NOT NULL,
  spec_sha256  TEXT NOT NULL,
  created_by   TEXT NOT NULL DEFAULT '',
  created_at   REAL NOT NULL,
  UNIQUE(pipeline_id, version_no)
);
CREATE INDEX IF NOT EXISTS idx_versions_pipeline ON pipeline_versions(pipeline_id, version_no DESC);

CREATE TABLE IF NOT EXISTS runs (
  id                 TEXT PRIMARY KEY,
  pipeline_id        TEXT NOT NULL,
  version_id         TEXT NOT NULL,
  version_no         INTEGER NOT NULL,
  project            TEXT NOT NULL,
  pipeline_name      TEXT NOT NULL,
  commit_sha         TEXT NOT NULL,
  branch             TEXT NOT NULL,
  actor              TEXT NOT NULL DEFAULT '',
  priority           INTEGER NOT NULL DEFAULT 0,
  changed_paths_json TEXT NOT NULL DEFAULT '[]',
  status             TEXT NOT NULL,
  reason             TEXT,
  superseded_by      TEXT,
  retry_of           TEXT,
  jobs_total         INTEGER NOT NULL DEFAULT 0,
  jobs_done          INTEGER NOT NULL DEFAULT 0,
  created_at         REAL NOT NULL,
  started_at         REAL,
  finished_at        REAL
);
CREATE INDEX IF NOT EXISTS idx_runs_pipeline ON runs(pipeline_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);
CREATE INDEX IF NOT EXISTS idx_runs_group ON runs(pipeline_id, branch, status);

CREATE TABLE IF NOT EXISTS jobs (
  id                    TEXT PRIMARY KEY,
  run_id                TEXT NOT NULL,
  name                  TEXT NOT NULL,
  position              INTEGER NOT NULL,
  level                 INTEGER NOT NULL DEFAULT 0,
  needs_json            TEXT NOT NULL DEFAULT '[]',
  commands_json         TEXT NOT NULL DEFAULT '[]',
  required_labels_json  TEXT NOT NULL DEFAULT '[]',
  timeout_sec           INTEGER NOT NULL DEFAULT 300,
  max_attempts          INTEGER NOT NULL DEFAULT 1,
  attempt               INTEGER NOT NULL DEFAULT 0,
  approval              INTEGER NOT NULL DEFAULT 0,
  caches_json           TEXT NOT NULL DEFAULT '[]',
  artifacts_json        TEXT NOT NULL DEFAULT '[]',
  paths_json            TEXT NOT NULL DEFAULT '[]',
  status                TEXT NOT NULL,
  fence                 INTEGER NOT NULL DEFAULT 0,
  lease_token           TEXT,
  runner_id             TEXT,
  lease_until           REAL,
  not_before            REAL NOT NULL DEFAULT 0,
  queued_at             REAL NOT NULL DEFAULT 0,
  exit_code             INTEGER,
  tests_json            TEXT,
  note                  TEXT NOT NULL DEFAULT '',
  log_seq               INTEGER NOT NULL DEFAULT 0,
  started_at            REAL,
  finished_at           REAL,
  UNIQUE(run_id, name)
);
CREATE INDEX IF NOT EXISTS idx_jobs_run ON jobs(run_id, position);
CREATE INDEX IF NOT EXISTS idx_jobs_queue ON jobs(status, not_before);
CREATE INDEX IF NOT EXISTS idx_jobs_runner ON jobs(runner_id, status);
CREATE INDEX IF NOT EXISTS idx_jobs_lease ON jobs(status, lease_until);

CREATE TABLE IF NOT EXISTS runners (
  id              TEXT PRIMARY KEY,
  name            TEXT NOT NULL UNIQUE,
  labels_json     TEXT NOT NULL DEFAULT '[]',
  capacity        INTEGER NOT NULL DEFAULT 1,
  lease_sec       REAL NOT NULL DEFAULT 15,
  token_prefix    TEXT NOT NULL UNIQUE,
  token_digest    TEXT NOT NULL,
  created_at      REAL NOT NULL,
  last_heartbeat  REAL
);

CREATE TABLE IF NOT EXISTS job_logs (
  job_id  TEXT NOT NULL,
  attempt INTEGER NOT NULL,
  seq     INTEGER NOT NULL,
  ts      REAL NOT NULL,
  text    TEXT NOT NULL,
  PRIMARY KEY (job_id, attempt, seq)
);

CREATE TABLE IF NOT EXISTS cache_entries (
  id           TEXT PRIMARY KEY,
  pipeline_id  TEXT NOT NULL,
  name         TEXT NOT NULL,
  branch       TEXT NOT NULL,
  sha256       TEXT NOT NULL,
  size         INTEGER NOT NULL,
  job_id       TEXT NOT NULL,
  created_at   REAL NOT NULL,
  last_used_at REAL NOT NULL,
  hits         INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_cache_entries ON cache_entries(pipeline_id, name, branch);

CREATE TABLE IF NOT EXISTS cache_pointers (
  pipeline_id TEXT NOT NULL,
  name        TEXT NOT NULL,
  branch      TEXT NOT NULL,
  entry_id    TEXT NOT NULL,
  updated_at  REAL NOT NULL,
  PRIMARY KEY (pipeline_id, name, branch)
);

CREATE TABLE IF NOT EXISTS cache_staging (
  job_id     TEXT NOT NULL,
  name       TEXT NOT NULL,
  sha256     TEXT NOT NULL,
  size       INTEGER NOT NULL,
  created_at REAL NOT NULL,
  PRIMARY KEY (job_id, name)
);

CREATE TABLE IF NOT EXISTS artifacts (
  id         TEXT PRIMARY KEY,
  run_id     TEXT NOT NULL,
  job_id     TEXT NOT NULL,
  name       TEXT NOT NULL,
  sha256     TEXT NOT NULL,
  size       INTEGER NOT NULL,
  created_at REAL NOT NULL,
  UNIQUE(job_id, name)
);
CREATE INDEX IF NOT EXISTS idx_artifacts_run ON artifacts(run_id);

CREATE TABLE IF NOT EXISTS idempotency (
  key           TEXT PRIMARY KEY,
  method        TEXT NOT NULL,
  path          TEXT NOT NULL,
  body_sha256   TEXT NOT NULL,
  status        INTEGER NOT NULL,
  response_json TEXT NOT NULL,
  created_at    REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS audit (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  ts          REAL NOT NULL,
  actor       TEXT NOT NULL,
  action      TEXT NOT NULL,
  target      TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  prev_hash   TEXT NOT NULL,
  hash        TEXT NOT NULL
);
"""


class Database:
    def __init__(self, path: str) -> None:
        self.path = os.fspath(path)
        self._local = threading.local()
        self._write_lock = threading.RLock()
        if self.path != ":memory:":
            parent = os.path.dirname(os.path.abspath(self.path))
            os.makedirs(parent, exist_ok=True)
        self._init_schema()

    def _init_schema(self) -> None:
        conn = sqlite3.connect(self.path, timeout=10.0)
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.executescript(SCHEMA)
            conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', '1')")
            conn.commit()
        finally:
            conn.close()

    def conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=10.0, check_same_thread=False)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA busy_timeout=10000")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._local.conn = conn
        return conn

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    @contextmanager
    def write(self):
        with self._write_lock:
            conn = self.conn()
            outer = not conn.in_transaction
            if outer:
                conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                if outer:
                    conn.rollback()
                raise
            else:
                if outer:
                    conn.commit()

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[sqlite3.Row]:
        return list(self.conn().execute(sql, params).fetchall())

    def one(self, sql: str, params: Sequence[Any] = ()) -> sqlite3.Row | None:
        return self.conn().execute(sql, params).fetchone()

    def scalar(self, sql: str, params: Sequence[Any] = (), default: Any = None) -> Any:
        row = self.one(sql, params)
        if row is None:
            return default
        value = row[0]
        return default if value is None else value

    def table_counts(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for table in TABLES:
            out[table] = int(self.scalar(f"SELECT COUNT(*) FROM {table}", default=0) or 0)
        return out

    def execute_many(self, sql: str, rows: Iterable[Sequence[Any]]) -> None:
        self.conn().executemany(sql, list(rows))
