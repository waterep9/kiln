"""领域错误：服务层只抛这些错误，API 层统一映射为 HTTP 语义。"""

from __future__ import annotations


class KilnError(Exception):
    status = 400
    code = "bad_request"

    def __init__(self, message: str, **detail) -> None:
        super().__init__(message)
        self.message = message
        self.detail = detail

    def as_dict(self) -> dict:
        body: dict = {"error": self.code, "message": self.message}
        if self.detail:
            body["detail"] = self.detail
        return body


class NotFound(KilnError):
    status = 404
    code = "not_found"


class Conflict(KilnError):
    status = 409
    code = "conflict"


class LeaseLost(KilnError):
    """runner 持有的租约失效：fence/lease_token 不匹配，或作业已不在 running。"""

    status = 409
    code = "lease_lost"


class Forbidden(KilnError):
    status = 403
    code = "forbidden"


class Unauthorized(KilnError):
    status = 401
    code = "unauthorized"


class RateLimited(KilnError):
    status = 429
    code = "rate_limited"


class Invalid(KilnError):
    status = 422
    code = "invalid"


class PayloadTooLarge(KilnError):
    status = 413
    code = "payload_too_large"


class BlobCorrupted(KilnError):
    """内容寻址存储读回校验失败（磁盘损坏 / 人为篡改）。"""

    status = 500
    code = "blob_corrupted"
