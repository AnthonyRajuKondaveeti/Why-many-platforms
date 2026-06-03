"""Pytest fixtures for celery-workers tests.

Fixture overview
────────────────
celery_app          — The PyCore Celery app in always-eager test mode.
                      Tasks run inline (no broker needed).
mock_event_bus      — AsyncMock EventBus that captures published events.
mock_redis          — fakeredis.aioredis.FakeRedis instance for health tests.
broken_redis        — AsyncMock whose PING raises ConnectionError.

Celery test mode
────────────────
CELERY_TASK_ALWAYS_EAGER=True makes every apply_async() call execute
synchronously in the caller's thread. This means:
  - No broker (Redis) required.
  - Retries happen inline — set CELERY_TASK_EAGER_PROPAGATES=True so
    exceptions surface instead of being silently swallowed.
  - beat schedule tests verify registration only — they don't run tasks.

DLQ testing
───────────
on_failure() calls asyncio.run(_async_publish_dlq(...)). In tests we
mock get_event_bus() so no real EventBus is constructed.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# ── Celery app fixture ────────────────────────────────────────────────────────

@pytest.fixture(scope="session", autouse=True)
def celery_app():
    """Return the PyCore Celery app configured for synchronous eager execution.

    Scope is session because the Celery app is a global singleton — re-creating
    it per-test would leave orphaned configuration.
    """
    from workers.celery.app import celery_app as _app

    _app.conf.update(
        task_always_eager=True,
        task_eager_propagates=False,   # keep False so on_failure() runs in tests
        task_store_eager_result=True,  # allow result.failed() / result.result in tests
        result_backend="cache+memory://",  # no Redis required in tests
    )
    return _app


# ── Mock EventBus fixture ─────────────────────────────────────────────────────

@pytest.fixture
def mock_event_bus():
    """Return a mock EventBus that captures published events.

    Patches shared.core.eventbus.factory.get_event_bus so that
    CeleryBaseTask._async_publish_dlq() uses the mock instead of
    connecting to Redis.

    Usage::

        def test_dlq(mock_event_bus, celery_app):
            result = my_task.apply(kwargs={"org_id": "test-org"})
            assert mock_event_bus.publish.called
            call_args = mock_event_bus.publish.call_args
            event = call_args.args[0]
            assert event.event_type == "task.dlq"
    """
    bus = MagicMock()
    bus.publish = AsyncMock(return_value=None)
    bus.close = AsyncMock(return_value=None)

    with patch("shared.eventbus.factory.get_event_bus", return_value=bus):
        yield bus


# ── Mock Redis fixture ────────────────────────────────────────────────────────

@pytest.fixture
def mock_redis():
    """Return a fakeredis.aioredis.FakeRedis for health check tests.

    Uses fakeredis so no real Redis connection is required.
    PING returns True by default (healthy).
    """
    try:
        import fakeredis.aioredis as fakeredis_aio
    except ImportError as exc:
        pytest.skip(f"fakeredis not installed: {exc}")

    client = fakeredis_aio.FakeRedis()
    yield client

    # Teardown — FakeRedis aclose is a coroutine.
    loop = asyncio.new_event_loop()
    loop.run_until_complete(client.aclose())
    loop.close()


# ── Broken Redis fixture ──────────────────────────────────────────────────────

@pytest.fixture
def broken_redis():
    """A Redis mock whose PING raises ConnectionError (simulates outage).

    Use this to test /health/ready 503 behaviour.
    """
    client = AsyncMock()
    client.ping = AsyncMock(side_effect=ConnectionError("Redis unreachable"))
    client.aclose = AsyncMock(return_value=None)
    return client
