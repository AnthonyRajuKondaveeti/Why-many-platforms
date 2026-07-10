"""Redis-backed sliding-window rate limiter for FastAPI/Starlette services.

Uses a fixed-window counter (INCR + EXPIRE) per client IP per time bucket.
Fails open on Redis errors so a Redis outage never blocks legitimate traffic.

Usage — add to a FastAPI app AFTER the lifespan has been defined:

    from shared.middleware.rate_limit import RateLimitMiddleware
    # Webhook service: 300 req / 60 s per IP
    app.add_middleware(RateLimitMiddleware, max_requests=300, window_seconds=60,
                       key_prefix="rl:webhook")
    # API service: 100 req / 60 s per IP
    app.add_middleware(RateLimitMiddleware, max_requests=100, window_seconds=60,
                       key_prefix="rl:api")
"""

from __future__ import annotations

import os
import time
from typing import Any

import redis.asyncio as aioredis
from starlette.types import ASGIApp, Receive, Scope, Send

# Module-level singleton — created once per process on first request.
# Separate from app.state.redis so the limiter never competes with
# application traffic for connection pool slots.
_rl_redis: aioredis.Redis | None = None


def _get_rl_redis() -> aioredis.Redis:
    global _rl_redis
    if _rl_redis is None:
        url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
        _rl_redis = aioredis.from_url(url, decode_responses=False, max_connections=5)
    return _rl_redis


class RateLimitMiddleware:
    """IP-based fixed-window rate limiter.

    Args:
        app:             Wrapped ASGI application.
        max_requests:    Allowed requests per IP per window (default 100).
        window_seconds:  Window width in seconds (default 60).
        key_prefix:      Redis namespace prefix — set per service to avoid
                         collisions when multiple services share a Redis DB.
        excluded_paths:  Exact paths that bypass rate limiting (e.g. health probes).
    """

    def __init__(
        self,
        app: ASGIApp,
        *,
        max_requests: int = 100,
        window_seconds: int = 60,
        key_prefix: str = "rl",
        excluded_paths: tuple[str, ...] = ("/health", "/metrics"),
    ) -> None:
        self._app = app
        self._max = max_requests
        self._window = window_seconds
        self._prefix = key_prefix
        self._excluded = set(excluded_paths)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path: str = scope.get("path", "")
        if path in self._excluded:
            await self._app(scope, receive, send)
            return

        client = scope.get("client")
        ip: str = client[0] if client else "unknown"

        # Fixed-window bucket — two buckets per window so old keys expire cleanly.
        bucket = int(time.time()) // self._window
        key = f"{self._prefix}:{ip}:{bucket}"

        try:
            redis = _get_rl_redis()
            count: int = await redis.incr(key)
            if count == 1:
                # First request in this window — set TTL to twice the window so the
                # key expires even if the window boundary rolls over before expiry fires.
                await redis.expire(key, self._window * 2)
            if count > self._max:
                from starlette.responses import JSONResponse  # noqa: PLC0415
                await JSONResponse(
                    {
                        "detail": "rate limit exceeded",
                        "retry_after_seconds": self._window,
                    },
                    status_code=429,
                    headers={"Retry-After": str(self._window)},
                )(scope, receive, send)
                return
        except Exception:  # noqa: BLE001
            # Fail open — Redis unavailable must never block legitimate traffic.
            pass

        await self._app(scope, receive, send)
