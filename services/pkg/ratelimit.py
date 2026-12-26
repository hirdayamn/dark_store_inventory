"""Redis sliding-window rate limiter.

Uses Redis sorted sets as a sliding-window log:
- Key: `ratelimit:{identifier}:{endpoint}`
- Members: request timestamps, score = timestamp
- On each request: trim entries outside the window, count remaining,
  reject when count exceeds the limit.

Intended for the gateway edge and per-service high-traffic endpoints
(reserve, checkout) to shed load with `429 + Retry-After`.
"""

import time
from typing import Optional, Tuple

from services.pkg.streams import get_client


class RateLimiter:
    """Sliding-window rate limiter backed by Redis."""

    def __init__(self, client=None):
        self._redis = client

    async def _client(self):
        if self._redis is not None:
            return self._redis
        return get_client()

    async def is_allowed(
        self,
        identifier: str,
        endpoint: str,
        limit: int,
        window_seconds: int,
    ) -> Tuple[bool, Optional[int]]:
        """Check whether a request is allowed under the sliding window.

        Returns (allowed, retry_after_seconds). When not allowed,
        retry_after is the number of seconds until the oldest request
        in the window expires.
        """
        client = await self._client()
        key = f"ratelimit:{identifier}:{endpoint}"
        now = time.time()
        window_start = now - window_seconds

        # Remove entries older than the window.
        await client.zremrangebyscore(key, 0, window_start)

        # Count requests currently inside the window.
        count = await client.zcard(key)

        if count >= limit:
            # Compute retry-after from the oldest entry's expiry.
            oldest = await client.zrange(key, 0, 0, withscores=True)
            if oldest:
                retry_after = int(oldest[0][1] + window_seconds - now) + 1
            else:
                retry_after = window_seconds
            return False, max(1, retry_after)

        # Record this request.
        await client.zadd(key, {str(now): now})
        await client.expire(key, window_seconds)
        return True, None


class RateLimitMiddleware:
    """FastAPI/Starlette middleware applying a sliding-window rate limit.

    Exempts `/health`. Identifier resolution order:
      1. `X-User-Id` header (per-user)
      2. `X-Request-ID` header (per-correlation)
      3. Client host (per-IP)
    """

    def __init__(
        self,
        app,
        limit: int = 100,
        window_seconds: int = 60,
        exempt_paths: Optional[list[str]] = None,
    ):
        from starlette.middleware.base import BaseHTTPMiddleware

        self._app = app
        self._middleware = BaseHTTPMiddleware(app, dispatch=self._dispatch)
        self.limiter = RateLimiter()
        self.limit = limit
        self.window_seconds = window_seconds
        self.exempt_paths = set(exempt_paths or ["/health"])

    async def _dispatch(self, request, call_next):
        if request.url.path in self.exempt_paths:
            return await call_next(request)

        identifier = (
            request.headers.get("X-User-Id")
            or request.headers.get("X-Request-ID")
            or (request.client.host if request.client else "unknown")
        )

        allowed, retry_after = await self.limiter.is_allowed(
            identifier, request.url.path, self.limit, self.window_seconds
        )

        if not allowed:
            from starlette.responses import JSONResponse

            return JSONResponse(
                status_code=429,
                content={
                    "code": "too_many_requests",
                    "message": "rate limit exceeded",
                    "details": {},
                },
                headers={"Retry-After": str(retry_after or 1)},
            )

        return await call_next(request)

    def __call__(self, scope, receive, send):
        return self._middleware(scope, receive, send)
