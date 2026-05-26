"""Redis connection configuration for the PyCore event bus and Celery broker.

Two separate Redis databases are used:
  DB 0 — EventBus streams (XADD, XREADGROUP, etc.)
  DB 1 — Celery broker (task queues, results backend)

This separation prevents Celery task management operations from interfering
with the EventBus consumer groups, and makes it easy to apply different
eviction policies per database.

Connection pool settings mirror PgBouncer's philosophy:
  - max_connections caps resource usage under load spikes
  - socket_connect_timeout fails fast on misconfiguration
  - socket_timeout prevents hung connections from blocking workers
  - health_check_interval keeps the pool warm with periodic PING
"""

import asyncio
import os
from typing import Any

import redis.asyncio
from redis.asyncio.connection import ConnectionPool

# ── URL helpers ───────────────────────────────────────────────────────────────


def _redis_url(db: int = 0) -> str:
    """Build Redis URL from environment, targeting a specific DB index.

    Reads REDIS_URL from the environment, strips any existing database suffix,
    and appends the requested *db* index. Falls back to localhost:6379 when
    REDIS_URL is not set.

    Args:
        db: Redis database index to append to the URL.

    Returns:
        A Redis URL string ending in ``/{db}``.
    """
    base = os.getenv("REDIS_URL", "redis://localhost:6379/0")
    # Strip existing db suffix (everything after the last "/") then append new one.
    without_db = base.rstrip("/").rsplit("/", 1)[0]
    return f"{without_db}/{db}"


# ── Connection pool ───────────────────────────────────────────────────────────


def create_redis_pool(
    *,
    db: int = 0,
    max_connections: int = 20,
    socket_timeout: float = 5.0,
    socket_connect_timeout: float = 5.0,
    health_check_interval: int = 30,
    decode_responses: bool = False,
) -> redis.asyncio.Redis:
    """Create an async Redis client with a bounded connection pool.

    Args:
        db: Redis database index. Use 0 for EventBus streams, 1 for Celery.
        max_connections: Hard cap on simultaneous connections from this pool.
            20 is sufficient for a single service replica; each Celery worker
            process gets its own pool.
        socket_timeout: Seconds before a pending command times out.
        socket_connect_timeout: Seconds before a new connection attempt times out.
        health_check_interval: Seconds between background PING checks on
            idle connections. Keeps the pool warm and surfaces dead connections
            before a request hits them.
        decode_responses: Leave False for EventBus (binary stream data).
            Set True for Celery config helpers where keys/values are strings.

    Returns:
        redis.asyncio.Redis — thread-safe, asyncio-compatible client.
    """
    url = _redis_url(db)
    pool = ConnectionPool.from_url(
        url,
        max_connections=max_connections,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_connect_timeout,
        health_check_interval=health_check_interval,
        decode_responses=decode_responses,
    )
    return redis.asyncio.Redis(connection_pool=pool)


# ── Health check ──────────────────────────────────────────────────────────────


async def check_redis(
    client: redis.asyncio.Redis,
    *,
    timeout: float = 1.0,
) -> bool:
    """Return True if Redis responds to PING within *timeout* seconds.

    Used by the /health endpoint and Kubernetes liveness/readiness probes.
    Failure is silent (returns False) — callers decide how to handle it.

    Args:
        client: The async Redis client to probe.
        timeout: Maximum seconds to wait for a PING response.

    Returns:
        True if Redis is reachable and responds correctly; False otherwise.
    """
    try:
        result = await asyncio.wait_for(client.ping(), timeout=timeout)
        return result is True
    except Exception:
        return False


# ── Celery broker helpers ─────────────────────────────────────────────────────


def celery_broker_url() -> str:
    """Return the Redis URL for the Celery broker (DB 1).

    Celery is configured to use DB 1 so it never shares keyspace with the
    EventBus streams on DB 0. Set CELERY_BROKER_URL in the environment to
    override (e.g. in production where the Celery Redis instance is separate).
    """
    return os.getenv("CELERY_BROKER_URL", _redis_url(db=1))


def celery_result_backend_url() -> str:
    """Return the Redis URL for the Celery result backend (DB 2)."""
    return os.getenv("CELERY_RESULT_BACKEND_URL", _redis_url(db=2))


def get_celery_config() -> dict[str, Any]:
    """Return a dict of Celery configuration keys ready for ``app.config_from_object``.

    Includes:
    - broker_url / result_backend pointing to Redis DB 1/2
    - task_serializer = json (for human-readable task args)
    - result_serializer = json
    - accept_content = ['json']
    - task_acks_late = True (task is ACKed only after completion -> at-least-once)
    - task_reject_on_worker_lost = True (re-queue if worker dies mid-task)
    - worker_prefetch_multiplier = 1 (one task at a time per worker thread -> fair dispatch)
    - broker_transport_options.visibility_timeout = 3600 (1h, matches longest task timeout)
    """
    return {
        "broker_url": celery_broker_url(),
        "result_backend": celery_result_backend_url(),
        "task_serializer": "json",
        "result_serializer": "json",
        "accept_content": ["json"],
        "task_acks_late": True,
        "task_reject_on_worker_lost": True,
        "worker_prefetch_multiplier": 1,
        "broker_transport_options": {
            "visibility_timeout": 3600,
        },
    }
