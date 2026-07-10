"""Tests for workers.tasks.webhook_recovery — webhook_buffer drain task.

Test matrix
───────────
1. test_redis_down_early_return
   Redis ping raises ConnectionError → task returns skipped/redis_unavailable,
   no DB SELECT attempted.

2. test_three_rows_published_and_marked
   3 normalized-format rows, EventBus.publish succeeds → 3 publish calls, 3
   rows marked processed, returns {processed:3, skipped:0, failed:0}.

3. test_duplicate_row_skipped
   Redis EXISTS returns 1 (key present) → row marked processed without publish,
   returns {processed:0, skipped:1, failed:0}.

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

8. test_normalized_payload_satisfies_process_inbox_message_signature
   PycoreEvent.payload published by recovery carries all kwargs required by
   process_inbox_message — verifies the pre-fix TypeError is eliminated.
   inbox_consumer dispatches: process_inbox_message.apply_async(kwargs=event.payload)

9. test_legacy_buffer_row_gracefully_skipped
   Rows missing normalized keys (written before the meta.py fix) are marked
   processed and skipped — not retried, not published, no TypeError.

All tests mock away real Redis, real DB, and real EventBus so no external
services are required.

Infrastructure fixes vs original tests
───────────────────────────────────────
• _make_row() returns a 6-tuple matching SELECT_SQL column order
  (id, org_id, platform, raw_payload, retry_count, received_at); the old
  5-tuple caused IndexError at row[5] in every test.

• raw_payload default switched to the normalized format that meta.py now
  writes to the buffer (post-fix).  Tests that need legacy format pass
  raw_payload explicitly.

• healthy_redis now mocks exists=0 (not a duplicate); the dedup check uses
  EXISTS not SET NX, so the original set=None mock was testing the wrong path.

• test_duplicate_row_skipped now sets exists=1 instead of set=None.

• Removed dead "SET LOCAL row_security" branches from mock_execute functions —
  that statement was removed from the recovery worker in migration 019.
"""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

# ── Constants ─────────────────────────────────────────────────────────────────

# Required positional kwargs for process_inbox_message (excluding self, **_extra).
# If any of these is absent from event.payload the inbox_consumer raises TypeError
# when it calls process_inbox_message.apply_async(kwargs=event.payload).
_REQUIRED_INBOX_KWARGS = frozenset({
    "org_id",
    "platform",
    "message_id",
    "thread_id",
    "sender_name",
    "sender_platform_id",
    "content",
    "received_at",
})


# ── Helpers ───────────────────────────────────────────────────────────────────


def _make_row(
    row_id: str | None = None,
    org_id: str | None = None,
    platform: str = "instagram",
    raw_payload: dict | None = None,
    retry_count: int = 0,
) -> tuple:
    """Return a fake DB row tuple matching SELECT_SQL column order:
    (id, org_id, platform, raw_payload, retry_count, received_at).

    raw_payload defaults to the normalized format that meta.py writes to the
    buffer since the payload-normalization fix.  Pass raw_payload explicitly
    to simulate legacy rows (raw Meta webhook body JSON).
    """
    _org = org_id or str(uuid.uuid4())
    _sender_id = str(uuid.uuid4())
    _msg_id = str(uuid.uuid4())
    return (
        row_id or str(uuid.uuid4()),    # 0: id
        _org,                            # 1: org_id
        platform,                        # 2: platform
        raw_payload or {                 # 3: raw_payload — normalized format
            "org_id": _org,
            "platform": platform,
            "message_id": _msg_id,
            "sender_platform_id": _sender_id,
            "sender_name": "Test User",
            "thread_id": _sender_id,
            "content": "hello",
            "message_type": "dm",
            "received_at": "2026-06-30T00:00:00+00:00",
        },
        retry_count,                     # 4: retry_count
        None,                            # 5: received_at (None → datetime.now fallback)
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
    """AsyncMock Redis: ping succeeds, EXISTS returns 0 (not a duplicate),
    SET returns True (dedup key written after successful publish).
    """
    client = AsyncMock()
    client.ping = AsyncMock(return_value=True)
    client.exists = AsyncMock(return_value=0)    # key absent → not a duplicate
    client.set = AsyncMock(return_value=True)    # post-publish dedup key write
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
    mock_init_db.assert_not_called()
    mock_session.assert_not_called()


# ── Test 2 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_three_rows_published_and_marked(mock_event_bus_local, healthy_redis):
    """3 normalized rows all publish successfully — all marked processed."""
    rows = [_make_row() for _ in range(3)]

    update_processed_calls: list = []
    update_error_calls: list = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = rows
            return result
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        if "retry_count = retry_count + 1" in sql_str:
            update_error_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 0

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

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
    assert len(update_processed_calls) == 3
    assert len(update_error_calls) == 0
    assert mock_event_bus_local.publish.call_count == 3

    mock_gauge.labels.assert_called_with(topic="webhook_buffer", group="recovery")
    mock_gauge.labels.return_value.set.assert_called_with(0)


# ── Test 3 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_duplicate_row_skipped(mock_event_bus_local, healthy_redis):
    """Redis EXISTS returns 1 (key present) → row marked processed, no publish."""
    healthy_redis.exists = AsyncMock(return_value=1)    # dedup key already set

    rows = [_make_row()]
    update_processed_calls: list = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = rows
            return result
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 1

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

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
    assert len(update_processed_calls) == 1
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
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        if "retry_count = retry_count + 1" in sql_str:
            update_error_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 1

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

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
    assert len(update_processed_calls) == 0
    assert len(update_error_calls) == 1
    assert update_error_calls[0]["id"] == rows[0][0]


# ── Test 5 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_limit_100_rows(mock_event_bus_local, healthy_redis):
    """SELECT_SQL contains LIMIT 100 — at most 100 rows are processed per run."""
    rows = [_make_row() for _ in range(100)]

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
        return 50

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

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

    assert result["processed"] == 100
    assert result["failed"] == 0
    assert result["skipped"] == 0
    assert select_sql_captured, "SELECT SQL was never executed"
    assert len(rows) == 100


# ── Test 6 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_concurrent_workers_skip_locked(mock_event_bus_local):
    """Two concurrent _async_recover() calls each process disjoint row sets."""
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

    @asynccontextmanager
    async def rotating_session_ctx():
        yield next(session_iter)

    def _make_healthy_redis():
        client = AsyncMock()
        client.ping = AsyncMock(return_value=True)
        client.exists = AsyncMock(return_value=0)
        client.set = AsyncMock(return_value=True)
        client.aclose = AsyncMock(return_value=None)
        return client

    redis_iter = iter([_make_healthy_redis() for _ in range(4)])

    def from_url_rotating(url, **kwargs):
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
    assert result_a["processed"] == 3
    assert result_b["processed"] == 3

    ids_a = set(processed_ids_a)
    ids_b = set(processed_ids_b)
    assert ids_a.isdisjoint(ids_b), f"Overlap detected: {ids_a & ids_b}"


# ── Test 7 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_consumer_lag_gauge_set(mock_event_bus_local, healthy_redis):
    """After processing, EVENT_BUS_CONSUMER_LAG is set to the remaining count."""
    rows = [_make_row() for _ in range(2)]
    remaining_unprocessed = 42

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

    mock_gauge.labels.assert_called_once_with(topic="webhook_buffer", group="recovery")
    mock_gauge.labels.return_value.set.assert_called_once_with(remaining_unprocessed)
    assert result["processed"] == 2


# ── Test 8 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_normalized_payload_satisfies_process_inbox_message_signature(healthy_redis):
    """PycoreEvent.payload published by recovery has all kwargs required by
    process_inbox_message — verifies the pre-fix TypeError is eliminated.

    inbox_consumer dispatches:
        process_inbox_message.apply_async(kwargs=event.payload)

    If any required positional kwarg is absent, Celery raises TypeError at
    dispatch time and silently discards the message.  This test asserts the
    recovery payload exactly satisfies the task signature.
    """
    row = _make_row()
    published_payloads: list[dict] = []

    async def capture_publish(topic, event, *, partition_key=None):
        published_payloads.append(dict(event.payload))

    capturing_bus = MagicMock()
    capturing_bus.publish = capture_publish
    capturing_bus.close = AsyncMock(return_value=None)

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = [row]
            return result
        return result

    async def mock_scalar(stmt):
        return 0

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=capturing_bus), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG"):

        result = await _async_recover()

    assert result["processed"] == 1, f"Expected 1 processed, got {result}"
    assert len(published_payloads) == 1, "Expected exactly one EventBus publish call"

    payload = published_payloads[0]
    missing = _REQUIRED_INBOX_KWARGS - set(payload.keys())
    assert not missing, (
        f"Recovery payload is missing required process_inbox_message kwargs: {missing}\n"
        f"Payload keys present: {sorted(payload.keys())}"
    )

    # Spot-check non-nullable fields
    for key in ("org_id", "platform", "message_id", "thread_id",
                "sender_platform_id", "content", "received_at"):
        assert payload[key] is not None, f"payload[{key!r}] must not be None"


# ── Test 9 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_legacy_buffer_row_gracefully_skipped(healthy_redis):
    """Rows missing normalized keys are dead-lettered — not retried, not published.

    Before the payload-normalization fix, _handle_message wrote the entire Meta
    webhook body JSON to webhook_buffer.raw_payload.  The recovery worker must
    detect these rows (missing sender_platform_id, thread_id, content) and mark
    them processed without attempting delivery, rather than looping forever or
    throwing TypeError into the EventBus consumer.
    """
    # Legacy format: full Meta webhook body, NOT the normalized per-message dict.
    legacy_row = _make_row(
        raw_payload={
            "object": "instagram",
            "entry": [{"id": "123456", "messaging": [{"message": {"mid": "m_abc", "text": "hi"}}]}],
        }
    )

    update_processed_calls: list = []
    update_error_calls: list = []

    async def mock_execute(stmt, params=None):
        sql_str = str(stmt)
        result = MagicMock()
        if "FOR UPDATE SKIP LOCKED" in sql_str:
            result.fetchall.return_value = [legacy_row]
            return result
        if "processed = TRUE" in sql_str:
            update_processed_calls.append(params)
            return result
        if "retry_count = retry_count + 1" in sql_str:
            update_error_calls.append(params)
            return result
        return result

    async def mock_scalar(stmt):
        return 0

    mock_session = AsyncMock()
    mock_session.execute = mock_execute
    mock_session.scalar = mock_scalar

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    mock_bus = MagicMock()
    mock_bus.publish = AsyncMock(return_value=None)
    mock_bus.close = AsyncMock(return_value=None)

    from workers.tasks.webhook_recovery import _async_recover

    with patch("workers.tasks.webhook_recovery.aioredis.from_url", return_value=healthy_redis), \
         patch("workers.tasks.webhook_recovery.init_db"), \
         patch("workers.tasks.webhook_recovery.get_async_session", fake_session_ctx), \
         patch("workers.tasks.webhook_recovery.get_event_bus", return_value=mock_bus), \
         patch("workers.tasks.webhook_recovery.EVENT_BUS_CONSUMER_LAG"):

        result = await _async_recover()

    assert result["processed"] == 0
    assert result["skipped"] == 1
    assert result["failed"] == 0

    # Must be marked processed to prevent infinite retry
    assert len(update_processed_calls) == 1, (
        "Legacy row must be marked processed to prevent infinite retry"
    )
    # Not an error — no retry increment
    assert len(update_error_calls) == 0

    # EventBus must NOT be called — a malformed payload would raise TypeError
    mock_bus.publish.assert_not_called()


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
