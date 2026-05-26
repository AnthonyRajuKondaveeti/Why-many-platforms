"""Shared health check logic — used by every service's /health endpoints.

Architecture
────────────
Two endpoints are expected on every service:

  GET /health/live   → Liveness probe.
      Returns 200 immediately if the process is running.
      Kubernetes restarts the pod if this fails.
      Never checks external dependencies — that would cause cascading restarts.

  GET /health/ready  → Readiness probe.
      Returns 200 only when ALL required dependencies are healthy.
      Kubernetes removes the pod from the load balancer if this fails.
      Checks: Redis PING (≤ 1 s), Postgres SELECT 1 (≤ 2 s).

Response schema (both endpoints)
──────────────────────────────────
{
  "status": "ok" | "degraded",
  "checks": {
    "redis":    {"ok": true,  "latency_ms": 0.8},
    "postgres": {"ok": false, "error": "connection refused"},
    ...
  }
}

200 → status == "ok"   (all checks pass)
503 → status == "degraded"  (at least one check failed)

Security: error strings are safe for external exposure (no stack traces,
no connection strings, no query details — just the exception class name).
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

logger = logging.getLogger(__name__)


# ── Individual check helpers ──────────────────────────────────────────────────

async def check_redis(
    client: Any,
    *,
    timeout: float = 1.0,
) -> dict[str, Any]:
    """Ping Redis and return a check-result dict.

    Args:
        client:  A redis.asyncio.Redis instance.
        timeout: Seconds to wait before declaring failure.

    Returns:
        {"ok": True, "latency_ms": float}  on success
        {"ok": False, "error": str}        on failure
    """
    start = time.perf_counter()
    try:
        await asyncio.wait_for(client.ping(), timeout=timeout)
        latency = (time.perf_counter() - start) * 1000
        return {"ok": True, "latency_ms": round(latency, 2)}
    except asyncio.TimeoutError:
        logger.warning("health: Redis PING timed out after %.1fs", timeout)
        return {"ok": False, "error": "TimeoutError"}
    except Exception as exc:
        logger.warning("health: Redis check failed: %s", type(exc).__name__)
        return {"ok": False, "error": type(exc).__name__}


async def check_postgres(
    engine: AsyncEngine,
    *,
    timeout: float = 2.0,
) -> dict[str, Any]:
    """Run SELECT 1 against the DB and return a check-result dict.

    Args:
        engine:  The SQLAlchemy AsyncEngine to test.
        timeout: Seconds to wait before declaring failure.

    Returns:
        {"ok": True, "latency_ms": float}  on success
        {"ok": False, "error": str}        on failure
    """
    start = time.perf_counter()
    try:
        async def _probe() -> None:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))

        await asyncio.wait_for(_probe(), timeout=timeout)
        latency = (time.perf_counter() - start) * 1000
        return {"ok": True, "latency_ms": round(latency, 2)}
    except asyncio.TimeoutError:
        logger.warning("health: Postgres probe timed out after %.1fs", timeout)
        return {"ok": False, "error": "TimeoutError"}
    except Exception as exc:
        logger.warning("health: Postgres check failed: %s", type(exc).__name__)
        return {"ok": False, "error": type(exc).__name__}


# ── Aggregate response builder ────────────────────────────────────────────────

def build_health_response(
    checks: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], int]:
    """Build a (body, status_code) pair from individual check results.

    Args:
        checks: Mapping of check-name → result dict from check_redis /
                check_postgres / any custom check.

    Returns:
        Tuple of (response_body_dict, http_status_code).
        200 when all checks pass, 503 when any fail.

    Example::

        redis_result = await check_redis(redis_client)
        pg_result    = await check_postgres(db_engine)
        body, code   = build_health_response({"redis": redis_result, "postgres": pg_result})
        return JSONResponse(content=body, status_code=code)
    """
    all_ok = all(r.get("ok", False) for r in checks.values())
    status = "ok" if all_ok else "degraded"
    http_code = 200 if all_ok else 503
    # ISO-8601 UTC timestamp lets incident reviews answer "was the service
    # degraded at 14:23:07?" without relying on log timestamps alone.
    timestamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return {"status": status, "checks": checks, "timestamp": timestamp}, http_code
