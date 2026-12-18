"""API Key、作用域、令牌桶、幂等键、审计哈希链与 Runner 令牌。

硬约束：
* API Key 只存 sha256 摘要，明文只在创建时返回一次；格式 `sk_<8hex>.<secret>`；
* Runner 令牌同构 `rk_<8hex>.<secret>`，只能操作自己名下的作业（由路径 runner_id 校验）；
* 作用域用"或"语义，`admin`/`*` 隐式拥有全部；
* 令牌桶按 key 维护（进程内），容量/回填由环境变量配置；
* 审计哈希链校验必须对**落库的 detail_json 字符串**重算，不能重建对象再序列化；
* 幂等记录与业务写在同一事务提交，键相同但请求体指纹不同返回 409。
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from .errors import Conflict, Forbidden, Unauthorized
from .ids import key_id as new_key_id
from .ids import token as new_token

SCOPES = frozenset(
    {
        "read",  # 读取流水线 / 运行 / 作业 / 日志 / 缓存 / 产物 / 执行器 / 总览
        "trigger",  # 触发运行、重跑
        "cancel",  # 取消运行
        "approve",  # 审批门通过 / 拒绝
        "pipelines:write",  # 创建流水线、提交新版本、修改元数据
        "runners:write",  # 注册构建执行器
        "audit:read",  # 审计日志与链校验
        "metrics:read",  # Prometheus 指标
        "admin",  # 密钥管理 + 隐式全部权限
        "*",
    }
)
_WILDCARD = "*"
GENESIS_HASH = "genesis"


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def normalize_scopes(scopes: Iterable[str]) -> list[str]:
    out: list[str] = []
    for scope in scopes:
        scope = str(scope).strip()
        if not scope:
            continue
        if scope not in SCOPES:
            raise Forbidden("未知作用域", scope=scope, allowed=sorted(SCOPES))
        if scope not in out:
            out.append(scope)
    if not out:
        raise Forbidden("至少需要一个作用域")
    return out


@dataclass(frozen=True)
class Principal:
    name: str
    key_id: str
    scopes: frozenset[str]

    @property
    def is_admin(self) -> bool:
        return _WILDCARD in self.scopes or "admin" in self.scopes

    def has(self, *scopes: str) -> bool:
        if self.is_admin:
            return True
        return any(scope in self.scopes for scope in scopes)

    def dump(self) -> dict:
        return {"name": self.name, "key_id": self.key_id, "scopes": sorted(self.scopes)}


def require(principal: Principal, *scopes: str) -> None:
    if not principal.has(*scopes):
        raise Forbidden("权限不足", required=list(scopes), granted=sorted(principal.scopes))


def create_api_key(db, now: float, name: str, scopes: Iterable[str]) -> dict:
    name = (name or "").strip()
    if not name or len(name) > 64:
        raise Forbidden("密钥名称非法")
    scopes = normalize_scopes(scopes)
    prefix = os.urandom(4).hex()
    secret = new_token(24)
    plaintext = f"sk_{prefix}.{secret}"
    kid = new_key_id()
    with db.write() as conn:
        try:
            conn.execute(
                "INSERT INTO api_keys(id, name, prefix, digest, scopes, created_at) VALUES (?,?,?,?,?,?)",
                (kid, name, prefix, sha256_text(plaintext), json.dumps(scopes), float(now)),
            )
        except Exception as exc:
            if "UNIQUE" in str(exc).upper():
                raise Conflict("密钥名称或前缀已存在", name=name) from exc
            raise
    return {"key_id": kid, "name": name, "scopes": scopes, "token": plaintext}


def resolve_token(db, token: str) -> Principal:
    token = (token or "").strip()
    if not token.startswith("sk_") or "." not in token:
        raise Unauthorized("令牌格式非法")
    prefix = token[3:].split(".", 1)[0]
    row = db.one(
        "SELECT id, name, digest, scopes, revoked_at FROM api_keys WHERE prefix=?",
        (prefix,),
    )
    if row is None or row["revoked_at"] is not None:
        raise Unauthorized("令牌无效或已吊销")
    if not hmac.compare_digest(str(row["digest"]), sha256_text(token)):
        raise Unauthorized("令牌无效或已吊销")
    return Principal(
        name=str(row["name"]),
        key_id=str(row["id"]),
        scopes=frozenset(json.loads(row["scopes"])),
    )


def revoke_api_key(db, now: float, key_id: str) -> str:
    with db.write() as conn:
        row = conn.execute("SELECT name, revoked_at FROM api_keys WHERE id=?", (key_id,)).fetchone()
        if row is None:
            raise Conflict("密钥不存在", key_id=key_id)
        if row["revoked_at"] is not None:
            raise Conflict("密钥已吊销", key_id=key_id)
        conn.execute("UPDATE api_keys SET revoked_at=? WHERE id=?", (float(now), key_id))
        return str(row["name"])


def list_api_keys(db) -> list[dict]:
    rows = db.query(
        "SELECT id, name, prefix, scopes, created_at, revoked_at FROM api_keys ORDER BY created_at"
    )
    return [
        {
            "key_id": r["id"],
            "name": r["name"],
            "prefix": r["prefix"],
            "scopes": json.loads(r["scopes"]),
            "created_at": r["created_at"],
            "revoked_at": r["revoked_at"],
        }
        for r in rows
    ]


def ensure_bootstrap_admin(db, now: float, token_file: str) -> str:
    """保证存在可用的 bootstrap-admin 密钥，并把明文写到 token_file（权限 0600）。"""
    token_path = Path(token_file)
    token_path.parent.mkdir(parents=True, exist_ok=True)
    row = db.one("SELECT id, revoked_at FROM api_keys WHERE name='bootstrap-admin'")
    if row is not None and row["revoked_at"] is None and token_path.exists():
        text = token_path.read_text(encoding="utf-8").strip()
        if text:
            return text
    if row is None:
        created = create_api_key(db, now, "bootstrap-admin", ["*"])
        token_text = created["token"]
    else:
        token_text = "sk_" + os.urandom(4).hex() + "." + os.urandom(24).hex()
        prefix = token_text[3:].split(".", 1)[0]
        digest = sha256_text(token_text)
        with db.write() as conn:
            conn.execute(
                "UPDATE api_keys SET prefix=?, digest=?, revoked_at=NULL WHERE id=?",
                (prefix, digest, row["id"]),
            )
    token_path.write_text(token_text + "\n", encoding="utf-8")
    try:
        os.chmod(token_path, 0o600)
    except OSError:  # pragma: no cover - Windows
        pass
    return token_text


# ---------------------------------------------------------------------------
# Runner 令牌
# ---------------------------------------------------------------------------


def new_runner_credentials() -> tuple[str, str, str]:
    """返回 (prefix, digest, plaintext)，明文 `rk_<8hex>.<secret>`。"""
    prefix = os.urandom(4).hex()
    plaintext = f"rk_{prefix}.{new_token(24)}"
    return prefix, sha256_text(plaintext), plaintext


def resolve_runner_token(db, token: str):
    token = (token or "").strip()
    if not token.startswith("rk_") or "." not in token:
        raise Unauthorized("执行器令牌格式非法")
    prefix = token[3:].split(".", 1)[0]
    row = db.one("SELECT * FROM runners WHERE token_prefix=?", (prefix,))
    if row is None or not hmac.compare_digest(str(row["token_digest"]), sha256_text(token)):
        raise Unauthorized("执行器令牌无效")
    return row


# ---------------------------------------------------------------------------
# 令牌桶
# ---------------------------------------------------------------------------


class TokenBucket:
    def __init__(self, capacity: float = 1200.0, refill_per_sec: float = 600.0) -> None:
        self.capacity = float(capacity)
        self.refill_per_sec = float(refill_per_sec)
        self._lock = threading.Lock()
        self._buckets: dict[str, tuple[float, float]] = {}

    def allow(self, key: str, cost: float = 1.0, now: float | None = None) -> tuple[bool, float]:
        now = time.monotonic() if now is None else now
        with self._lock:
            tokens, last = self._buckets.get(key, (self.capacity, now))
            tokens = min(self.capacity, tokens + max(0.0, now - last) * self.refill_per_sec)
            if tokens >= cost:
                self._buckets[key] = (tokens - cost, now)
                return True, 0.0
            self._buckets[key] = (tokens, now)
            missing = cost - tokens
            retry_after = missing / self.refill_per_sec if self.refill_per_sec > 0 else 1.0
            return False, max(0.05, retry_after)

    def reset(self, key: str | None = None) -> None:
        with self._lock:
            if key is None:
                self._buckets.clear()
            else:
                self._buckets.pop(key, None)


# ---------------------------------------------------------------------------
# 审计哈希链
# ---------------------------------------------------------------------------


def _audit_hash(prev_hash: str, ts: float, actor: str, action: str, target: str, detail_json: str) -> str:
    payload = f"{ts:.6f}|{actor}|{action}|{target}|{detail_json}|{prev_hash}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def audit(conn, now: float, actor: str, action: str, target: str, detail: dict | None = None) -> dict:
    """追加一条审计记录（必须在写事务内调用，与业务变更同事务提交）。"""
    ts = round(float(now), 6)
    detail_json = canonical_json(detail or {})
    row = conn.execute("SELECT hash FROM audit ORDER BY id DESC LIMIT 1").fetchone()
    prev_hash = str(row["hash"]) if row else GENESIS_HASH
    digest = _audit_hash(prev_hash, ts, actor, action, target, detail_json)
    conn.execute(
        "INSERT INTO audit(ts, actor, action, target, detail_json, prev_hash, hash) VALUES (?,?,?,?,?,?,?)",
        (ts, actor, action, target, detail_json, prev_hash, digest),
    )
    return {"ts": ts, "actor": actor, "action": action, "target": target, "hash": digest}


def verify_audit_chain(db) -> dict:
    rows = db.query(
        "SELECT id, ts, actor, action, target, detail_json, prev_hash, hash FROM audit ORDER BY id ASC"
    )
    prev = GENESIS_HASH
    checked = 0
    for row in rows:
        expected = _audit_hash(
            str(row["prev_hash"]), float(row["ts"]), str(row["actor"]),
            str(row["action"]), str(row["target"]), str(row["detail_json"]),
        )
        if str(row["prev_hash"]) != prev or not hmac.compare_digest(expected, str(row["hash"])):
            return {
                "ok": False,
                "checked": checked,
                "broken_at": int(row["id"]),
                "reason": "prev_hash 断链" if str(row["prev_hash"]) != prev else "记录内容被篡改",
                "head": prev,
            }
        prev = str(row["hash"])
        checked += 1
    return {"ok": True, "checked": checked, "head": prev}


def list_audit(db, limit: int = 50, action: str | None = None, target: str | None = None) -> list[dict]:
    limit = max(1, min(int(limit), 500))
    clauses: list[str] = []
    params: list[Any] = []
    if action:
        clauses.append("action=?")
        params.append(action)
    if target:
        clauses.append("target=?")
        params.append(target)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = db.query(f"SELECT * FROM audit{where} ORDER BY id DESC LIMIT ?", (*params, limit))
    out = []
    for row in rows:
        item = dict(row)
        item["detail"] = json.loads(item.pop("detail_json"))
        out.append(item)
    return out


# ---------------------------------------------------------------------------
# 幂等键
# ---------------------------------------------------------------------------


def idem_lookup(conn, key: str, method: str, path: str, body_sha256: str) -> dict | None:
    row = conn.execute("SELECT * FROM idempotency WHERE key=?", (key,)).fetchone()
    if row is None:
        return None
    if (
        str(row["method"]) != method
        or str(row["path"]) != path
        or not hmac.compare_digest(str(row["body_sha256"]), body_sha256)
    ):
        raise Conflict(
            "幂等键已用于不同的请求", key=key,
            hint="同一 Idempotency-Key 只能重放完全相同的请求体与路径",
        )
    return {"status": int(row["status"]), "body": json.loads(row["response_json"]), "replayed": True}


def idem_store(conn, now: float, key: str, method: str, path: str, body_sha256: str,
               status: int, body: dict) -> None:
    conn.execute(
        "INSERT INTO idempotency(key, method, path, body_sha256, status, response_json, created_at) "
        "VALUES (?,?,?,?,?,?,?)",
        (key, method, path, body_sha256, int(status),
         json.dumps(body, ensure_ascii=False), float(now)),
    )
