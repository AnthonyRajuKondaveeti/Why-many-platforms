"""Health check endpoints for the social-api service.

Endpoints
─────────
GET /health/live   — Kubernetes liveness probe.
    Always 200 if the process is alive. Never checks external deps.
    Kubernetes restarts the pod only if this fails.

GET /health/ready  — Kubernetes readiness probe.
    200 only when Redis AND Postgres are reachable.
    Kubernetes removes the pod from the load balancer until this returns 200.
    Returns 503 if either dependency is unavailable.

Response body (both endpoints)
───────────────────────────────
{
  "status": "ok" | "degraded",
  "checks": {
    "redis":    {"ok": true,  "latency_ms": 0.8},
    "postgres": {"ok": false, "error": "TimeoutError"}
  }
}

Design notes
────────────
- No authentication required — probes run from inside the cluster.
- Error strings never include stack traces, connection strings, or secrets.
- The router is registered WITHOUT a prefix (e.g. not /api/v1/health)
  so that probes remain reachable even when the API prefix changes.
"""

from __future__ import annotations

from typing import Any, cast

import redis.asyncio
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncEngine

from shared.core.health import build_health_response, check_postgres, check_redis
from shared.db.session import get_engine

router = APIRouter(tags=["health"])


@router.get("/health/live", include_in_schema=True)
async def liveness() -> JSONResponse:
    """Liveness probe — returns 200 if the process is running.

    Does NOT check Redis or Postgres. A failed DB connection should trigger
    the readiness probe (remove from LB) but NOT the liveness probe (restart
    the pod), because restarting a pod does not fix a DB outage.
    """
    body, code = build_health_response({})
    # Override status — liveness is always "ok" if we reached this handler.
    body["status"] = "ok"
    return JSONResponse(content=body, status_code=200)


@router.get("/health/ready", include_in_schema=True)
async def readiness() -> JSONResponse:
    """Readiness probe — returns 200 only when all dependencies are healthy.

    Checks:
      - Redis: PING within 1 second.
      - Postgres: SELECT 1 within 2 seconds.

    On partial failure the body shows which dependency is down so
    on-call engineers can diagnose quickly without tailing pod logs.
    """
    # Import Redis client lazily to avoid circular imports at module load.
    # The client is a module-level singleton in redis_config.
    from shared.core.eventbus.redis_config import create_redis_pool

    redis_client = create_redis_pool()
    engine = get_engine()

    redis_result, pg_result = await _run_checks(redis_client, engine)
    await redis_client.aclose()

    body, code = build_health_response(
        {"redis": redis_result, "postgres": pg_result}
    )
    return JSONResponse(content=body, status_code=code)


async def _run_checks(
    redis_client: Any,
    engine: AsyncEngine,
) -> tuple[Any, Any]:
    """Run Redis and Postgres checks concurrently for minimum latency."""
    import asyncio

    results = await asyncio.gather(
        check_redis(redis_client, timeout=1.0),
        check_postgres(engine, timeout=2.0),
    )
    return cast(tuple[Any, Any], tuple(results))
