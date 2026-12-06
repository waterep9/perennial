"""鉴权、作用域校验与令牌桶限流。

安全模型
--------
- API Key 只存 sha256 摘要，明文只在创建时返回一次；泄漏库文件不等于泄漏凭据。
- 作用域按「最小可用」切分：写定义、发布定义、启动/操作实例、worker 拉任务
  是四条互不相通的能力，worker 的 key 不应该能改工作流定义。
- 限流按 key 维度做令牌桶，避免某个 worker 的疯狂轮询把控制面打满。
"""

from __future__ import annotations

import math
import threading
import time

from fastapi import Request

from .errors import Forbidden, RateLimited, Unauthorized
from .registry import Registry


class TokenBucket:
    def __init__(self, capacity: float, refill_per_sec: float):
        self.capacity = max(1.0, capacity)
        self.refill = max(0.0, refill_per_sec)
        self._lock = threading.Lock()
        self._state: dict[str, tuple[float, float]] = {}

    def allow(self, key: str, cost: float = 1.0, now: float | None = None) -> tuple[bool, float]:
        if self.refill <= 0:
            return True, 0.0
        now = now if now is not None else time.time()
        with self._lock:
            tokens, last = self._state.get(key, (self.capacity, now))
            tokens = min(self.capacity, tokens + (now - last) * self.refill)
            if tokens >= cost:
                self._state[key] = (tokens - cost, now)
                return True, 0.0
            need = (cost - tokens) / self.refill
            self._state[key] = (tokens, now)
            return False, need


class Guard:
    """把 Request → 主体（key id + scopes）的解析集中在一处。"""

    def __init__(self, registry: Registry, limiter: TokenBucket | None = None):
        self.registry = registry
        self.limiter = limiter
        self.metrics = None

    @staticmethod
    def extract_key(request: Request) -> str:
        raw = request.headers.get("authorization") or ""
        if raw.lower().startswith("bearer "):
            return raw[7:].strip()
        return (request.headers.get("x-api-key") or "").strip()

    def principal(self, request: Request) -> dict:
        return self.principal_from_key(self.extract_key(request))

    def principal_from_key(self, key: str) -> dict:
        if not key:
            raise Unauthorized("缺少 API Key（Authorization: Bearer <key> 或 X-API-Key）")
        found = self.registry.lookup_key(key)
        if found is None:
            raise Unauthorized("API Key 无效或已吊销")
        if self.limiter is not None:
            ok, retry_after = self.limiter.allow(found["id"])
            if not ok:
                if self.metrics is not None:
                    self.metrics.inc("perennial_rate_limited_total")
                raise RateLimited(f"请求过于频繁，请在 {math.ceil(retry_after * 1000)}ms 后重试")
        return found

    @staticmethod
    def require(principal: dict, *scopes: str) -> None:
        """任一作用域满足即可（多作用域表示「或」而不是「且」）。"""
        if not scopes:
            return
        have = set(principal.get("scopes") or [])
        if "admin" in have:
            return
        if any(s in have for s in scopes):
            return
        raise Forbidden(f"缺少作用域：{' / '.join(scopes)}（任选其一）")
