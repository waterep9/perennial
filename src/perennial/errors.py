"""Perennial 公共异常与错误码。

所有对外的失败都收敛为 ``PerennialError``，由 API 层映射到 HTTP 状态码，
避免把内部栈信息或 sqlite 的错误码泄漏给调用方。
"""

from __future__ import annotations


class PerennialError(Exception):
    """带业务错误码的基类异常。"""

    status_code = 400
    code = "bad_request"

    def __init__(self, message: str, *, code: str | None = None, details: dict | None = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code
        self.details = details or {}

    def to_dict(self) -> dict:
        return {"error": {"code": self.code, "message": self.message, "details": self.details}}


class SpecError(PerennialError):
    """工作流定义不合法。"""

    status_code = 422
    code = "spec_invalid"


class NotFound(PerennialError):
    status_code = 404
    code = "not_found"


class Conflict(PerennialError):
    """状态冲突：并发决策失败、任务已被接管、重复完成等。"""

    status_code = 409
    code = "conflict"


class Unauthorized(PerennialError):
    status_code = 401
    code = "unauthorized"


class Forbidden(PerennialError):
    status_code = 403
    code = "forbidden"


class RateLimited(PerennialError):
    status_code = 429
    code = "rate_limited"


class LeaseExpired(Conflict):
    code = "lease_expired"
