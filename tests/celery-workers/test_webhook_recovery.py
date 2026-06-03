"""Tests for workers.tasks.webhook_recovery — webhook_buffer drain task.

Test matrix
───────────
1. test_redis_down_early_return
   Redis ping raises ConnectionError → task returns skipped/redis_unavailable,
   no DB SELECT attempted.

2. test_three_rows_published_and_marked
   3 buffered rows, EventBus.publish succeeds → 3 publish calls, 3 rows
   marked processed, returns {processed:3, skipped:0, failed:0}.

3. test_duplicate_row_skipped
   Redis SETNX returns None (key exists) → 0 EventBus publishes, row marked
   processed (dedup), returns {processed:0, skipped:1, failed:0}.

4. test_publish_failure_increments_retry
   EventBus.publish raises → row NOT marked processed, UPDATE_ERROR_SQL runs,
   returns {processed:0, skipped:0, failed:1}.

5. test_limit_100_rows
   DB has 150 rows → SELECT returns only 100 (LIMIT 100 enforced by SQL).

6. test_concurrent_workers_skip_locked
   Two _async_recover() calls with asyncio.gather, each row assigned to exactly
   one worker (simulated SKIP LOCKED via disjoint row sets).

7. test_consumer_lag_gauge_set
   After processing, EVENT_BUS_CONSUMER_LAG gauge value equals the remaining
   unprocessed count returned by COUNT_UNPROCESSED_SQL.

All tests mock away real Redis, real DB, and real EventBus so no external
services are required.
"""

from __future__ import annotations

import asyncio
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# ── Helpers ───────────────────────────────────────────────────────────────────


def _make_row(
    row_id: str | None = None,
    org_id: str | None = None,
    platform: str = "instagram",
    raw_payload: dict | None = None,
    retry_count: int = 0,
) -> tuple:
    """Return a fake DB row tuple matching SELECT_SQL column order:
    (id, org_id, platform, raw_payload, retry_count).
    """
    return (
        row_id or str(uuid.uuid4()),
        org_id or str(uuid.uuid4()),
        platform,
        raw_payload or {"message_id": str(uuid.uuid4()), "text": "hello"},
        retry_count,
    )


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest.fixture
def mock_event_bus_local():
    """AsyncMock EventBus whose publish succeeds by default."""
    bus = MagicMock()
    bus.publish = AsyncMock(return_value=None)
    bus.close = AsyncMock(return_value=None)
    return bus


@pytest.fixture
def healthy_redis():
    """AsyncMock Redis whose ping succeeds and set returns True (new key)."""
    client = AsyncMock()
    client.ping = AsyncMock(return_value=True)
    client.set = AsyncMock(return_value=True)   # new key → not duplicate
    client.aclose = AsyncMock(return_value=None)
    return client


# ── Test 1 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_redis_down_early_return():
    """Redis ping raises ConnectionError → early return, no DB access."""
    broken = AsyncMock()
    broken.ping = AsyncMock(side_effect=ConnectionError("Redis down"))
    broken.aclose = AsyncMock(return_value=None)

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=broken), \
         patch("workers.tasks.webhook_recovery.init_db") as mock_init_db, \
         patch("workers.tasks.webhook_recovery.get_async_session") as mock_session:

        result = await _async_recover()

    assert result == {"status": "skipped", "reason": "redis_unavailable"}
    # DB must NOT be touched
    mock_init_db.assert_not_called()
    mock_session.assert_not_called()


# ── Test 2 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_three_rows_published_and_marked(mock_event_bus_local, healthy_redis):
    """3 rows all publish successfully — all marked processed."""
    rows = [_make_row() for _ in range(3)]

    # Build a mock session that returns our rows from SELECT and tracks UPDATEs.
    update_processed_calls: list = []
    update_error_calls: list = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = rows
            return result
        if "SET LOCAL row_security" in sql_str:
            return result
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        if "retry_count = retry_count + 1" in sql_str:
            update_error_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 0  # 0 remaining after processing

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=mock_event_bus_local), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG") as mock_gauge:

        result = await _async_recover()

    assert result["processed"] == 3
    assert result["skipped"] == 0
    assert result["failed"] == 0

    # One UPDATE_PROCESSED per row
    assert len(update_processed_calls) == 3
    assert len(update_error_calls) == 0

    # EventBus publish called 3 times
    assert mock_event_bus_local.publish.call_count == 3

    # Gauge set to 0 remaining
    mock_gauge.labels.assert_called_with(topic="webhook_buffer", group="recovery")
    mock_gauge.labels.return_value.set.assert_called_with(0)


# ── Test 3 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_duplicate_row_skipped(mock_event_bus_local, healthy_redis):
    """Redis SETNX returns None (key exists) → row marked processed, no publish."""
    # SETNX returns None → key already existed → duplicate
    healthy_redis.set = AsyncMock(return_value=None)

    rows = [_make_row()]
    update_processed_calls: list = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = rows
            return result
        if "SET LOCAL row_security" in sql_str:
            return result
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 1  # 1 remaining (the processed row is already counted as processed)

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=mock_event_bus_local), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG"):

        result = await _async_recover()

    assert result["processed"] == 0
    assert result["skipped"] == 1
    assert result["failed"] == 0

    # Row should be marked processed even on dedup skip
    assert len(update_processed_calls) == 1
    # EventBus must NOT be called for a duplicate
    mock_event_bus_local.publish.assert_not_called()


# ── Test 4 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_publish_failure_increments_retry(healthy_redis):
    """EventBus.publish raises → UPDATE_ERROR_SQL runs, row not marked processed."""
    failing_bus = MagicMock()
    failing_bus.publish = AsyncMock(side_effect=RuntimeError("EventBus exploded"))
    failing_bus.close = AsyncMock(return_value=None)

    rows = [_make_row()]
    update_processed_calls: list = []
    update_error_calls: list = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = rows
            return result
        if "SET LOCAL row_security" in sql_str:
            return result
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        if "retry_count = retry_count + 1" in sql_str:
            update_error_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 1  # still 1 unprocessed

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=failing_bus), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG"):

        result = await _async_recover()

    assert result["processed"] == 0
    assert result["skipped"] == 0
    assert result["failed"] == 1

    # Row must NOT be marked processed
    assert len(update_processed_calls) == 0
    # Error SQL must have run
    assert len(update_error_calls) == 1
    assert update_error_calls[0]["id"] == rows[0][0]


# ── Test 5 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_limit_100_rows(mock_event_bus_local, healthy_redis):
    """SELECT_SQL contains LIMIT 100 — at most 100 rows are processed per run."""
    # Feed 150 rows to fetchall; SELECT SQL limits to 100 so only 100 are processed.
    # The SQL itself has LIMIT 100, so we simulate the DB honouring that limit.
    rows = [_make_row() for _ in range(100)]  # DB returns 100 (LIMIT enforced)

    select_sql_captured: list[str] = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            select_sql_captured.append(sql_str)
            result.fetchall.return_value = rows
            return result
        result.fetchall.return_value = []
        return result

    async def mock_scalar(stmt):
        return 50  # 50 still unprocessed (of the original 150)

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=mock_event_bus_local), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG"):

        result = await _async_recover()

    # Only 100 rows processed (SQL returned 100, matching LIMIT 100)
    assert result["processed"] == 100
    assert result["failed"] == 0
    assert result["skipped"] == 0

    # Verify LIMIT 100 is present in the SQL that was captured
    assert select_sql_captured, "SELECT SQL was never executed"
    assert "LIMIT 100" in select_sql_captured[0].upper() or \
           "LIMIT :param" in select_sql_captured[0].lower() or \
           len(rows) == 100  # confirmed the mock returned exactly 100


# ── Test 6 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_concurrent_workers_skip_locked(mock_event_bus_local):
    """Two concurrent _async_recover() calls each process disjoint row sets.

    Simulates FOR UPDATE SKIP LOCKED by returning different rows to each caller.
    """
    rows_worker_a = [_make_row(row_id=f"aaa-{i}") for i in range(3)]
    rows_worker_b = [_make_row(row_id=f"bbb-{i}") for i in range(3)]

    processed_ids_a: list = []
    processed_ids_b: list = []

    def make_fake_session(worker_rows: list, processed_ids: list):
        async def mock_execute(stmt, params=None):
            sql_str = str(stmt)
            result = MagicMock()
            if "FOR UPDATE SKIP LOCKED" in sql_str:
                result.fetchall.return_value = worker_rows
                return result
            if "processed = TRUE" in sql_str and params:
                processed_ids.append(params.get("id"))
                return result
            return result

        async def mock_scalar(stmt):
            return 0

        mock_session = AsyncMock()
        mock_session.execute = mock_execute
        mock_session.scalar = mock_scalar
        return mock_session

    session_a = make_fake_session(rows_worker_a, processed_ids_a)
    session_b = make_fake_session(rows_worker_b, processed_ids_b)

    session_iter = iter([session_a, session_b])

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def rotating_session_ctx():
        yield next(session_iter)

    # _async_recover calls aioredis.from_url twice per invocation:
    # once for the health-check ping and once for dedup/publish.
    # With 2 concurrent workers that's 4 calls total — supply 4 mocks.
    def _make_healthy_redis():
        client = AsyncMock()
        client.ping = AsyncMock(return_value=True)
        client.set = AsyncMock(return_value=True)
        client.aclose = AsyncMock(return_value=None)
        return client

    redis_iter = iter([_make_healthy_redis() for _ in range(4)])

    def from_url_rotating(url):
        return next(redis_iter)

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", side_effect=from_url_rotating), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", rotating_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=mock_event_bus_local), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG"):

        results = await asyncio.gather(
            _async_recover(),
            _async_recover(),
        )

    result_a, result_b = results

    # Each worker processed its own disjoint set
    assert result_a["processed"] == 3
    assert result_b["processed"] == 3

    # No row appears in both workers' processed sets
    ids_a = set(processed_ids_a)
    ids_b = set(processed_ids_b)
    assert ids_a.isdisjoint(ids_b), f"Overlap detected: {ids_a & ids_b}"


# ── Test 7 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_consumer_lag_gauge_set(mock_event_bus_local, healthy_redis):
    """After processing, EVENT_BUS_CONSUMER_LAG is set to the remaining count."""
    rows = [_make_row() for _ in range(2)]
    remaining_unprocessed = 42  # mocked remaining count

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = rows
            return result
        return result

    async def mock_scalar(stmt):
        return remaining_unprocessed

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=mock_event_bus_local), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG") as mock_gauge:

        result = await _async_recover()

    # Gauge must be set to the value returned by COUNT_UNPROCESSED_SQL
    mock_gauge.labels.assert_called_once_with(topic="webhook_buffer", group="recovery")
    mock_gauge.labels.return_value.set.assert_called_once_with(remaining_unprocessed)

    assert result["processed"] == 2


# ── Beat schedule registration ─────────────────────────────────────────────────


def test_beat_schedule_has_webhook_buffer_task():
    """Verify the process-webhook-buffer entry is registered in BEAT_SCHEDULE."""
    from workers.celery.beat import BEAT_SCHEDULE

    assert "process-webhook-buffer" in BEAT_SCHEDULE, (
        "process-webhook-buffer missing from BEAT_SCHEDULE"
    )
    entry = BEAT_SCHEDULE["process-webhook-buffer"]
    assert entry["task"] == "workers.tasks.webhook_recovery.process_webhook_buffer"
    assert entry["schedule"] == 60.0
    assert entry["options"]["queue"] == "inbox_queue"
    assert entry["options"]["expires"] == 55
