"""ID 与随机令牌生成：可读前缀 + 随机后缀。"""

from __future__ import annotations

import secrets
import string

_ALPHABET = string.ascii_lowercase + string.digits


def _rand(n: int = 10) -> str:
    return "".join(secrets.choice(_ALPHABET) for _ in range(n))


def new_id(prefix: str) -> str:
    return f"{prefix}_{_rand()}"


def pipeline_id() -> str:
    return new_id("plt")


def version_id() -> str:
    return new_id("ver")


def run_id() -> str:
    return new_id("run")


def job_id() -> str:
    return new_id("job")


def runner_id() -> str:
    return new_id("rnr")


def cache_id() -> str:
    return new_id("cch")


def artifact_id() -> str:
    return new_id("art")


def key_id() -> str:
    return new_id("key")


def token(n: int = 32) -> str:
    return secrets.token_urlsafe(n)
