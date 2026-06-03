"""test_eventbus.py — Complete test suite for shared.core.eventbus.

Uses fakeredis.aioredis.FakeRedis — no real Redis instance required.
All tests are async (asyncio_mode = "auto" in pyproject.toml).

Test inventory:
  1.  test_publish_stores_event_in_stream
  2.  test_consume_roundtrip
  3.  test_dead_letter_after_max_retries
  4.  test_successful_handler_acks_message
  5.  test_kafka_raises_not_implemented_on_publish
  6.  test_kafka_raises_not_implemented_on_subscribe
  7.  test_get_event_bus_returns_redis_streams
  8.  test_get_event_bus_returns_kafka
  9.  test_get_event_bus_raises_on_invalid_backend
  10. test_check_redis_returns_true_for_fake_redis
  11. test_check_redis_returns_false_on_timeout
  12. test_publish_does_not_log_payload_at_info
"""

from __future__ import annotations

import asyncio
import logging
from unittest.mock import patch

import fakeredis.aioredis
import pytest

from shared.core.eventbus.factory import get_event_bus
from shared.core.eventbus.kafka_backend import KafkaEventBus
from shared.core.eventbus.redis_backend import RedisStreamsEventBus, _normalise_msg_id
from shared.core.eventbus.redis_config import check_redis
from shared.core.eventbus.schemas import (
    TOPIC_INBOX_MESSAGE_RECEIVED,
    PycoreEvent,
)

# ── Shared fixtures ───────────────────────────────────────────────────────────

TOPIC = TOPIC_INBOX_MESSAGE_RECEIVED
ORG_ID = "org-test-001"


def make_event(**kwargs) -> PycoreEvent:
    """Create a PycoreEvent with sensible defaults for testing."""
    defaults = {
        "event_type": "inbox.message_received",
        "org_id": ORG_ID,
        "trace_id": "trace-abc-123",
        "payload": {
            "sender": "Alice Smith",
            "body": "Hello, this is a secret message",
            "token": "super-secret-token",
        },
    }
    defaults.update(kwargs)
    return PycoreEvent(**defaults)


def make_bus(fake_redis: fakeredis.aioredis.FakeRedis) -> RedisStreamsEventBus:
    """Create a RedisStreamsEventBus backed by fakeredis."""
    return RedisStreamsEventBus(
        fake_redis,
        group="test-group",
        consumer="test-consumer",
        batch_size=10,
    )


async def _read_new(
    bus: RedisStreamsEventBus,
    stream_key: str,
) -> list[tuple[str, dict]]:
    """Helper: perform XREADGROUP ">" and return [(msg_id_str, fields), ...]."""
    messages = await bus._redis.xreadgroup(
        bus._group,
        bus._consumer,
        {stream_key: ">"},
        count=10,
        block=None,
    )
    if not messages:
        return []
    entries = []
    for _sk, items in messages:
        for msg_id_raw, fields in items:
            entries.append((_normalise_msg_id(msg_id_raw), fields))
    return entries


# ── Test 1: publish stores event in stream ────────────────────────────────────


@pytest.mark.asyncio
async def test_publish_stores_event_in_stream():
    """Publishing an event must create exactly one entry in the Redis stream
    with 'event_type', 'org_id', and 'data' fields.
    """
    fake_redis = fakeredis.aioredis.FakeRedis()
    bus = make_bus(fake_redis)
    event = make_event()

    stream_key = f"{TOPIC}:{ORG_ID}"
    msg_id = await bus.publish(TOPIC, event)

    assert isinstance(msg_id, str), "publish() must return a string message ID"
    assert "-" in msg_id, "Redis stream IDs have format '<ms>-<seq>'"

    # Verify the stream has exactly one entry.
    all_entries = await fake_redis.xrange(stream_key)
    assert len(all_entries) == 1, "Stream must have exactly one entry after one publish"

    entry_id, fields = all_entries[0]
    assert _normalise_msg_id(entry_id) == msg_id

    # Check split fields are present.
    assert b"event_type" in fields, "'event_type' field must be present in stream entry"
    assert b"org_id" in fields, "'org_id' field must be present in stream entry"
    assert b"data" in fields, "'data' field must be present in stream entry"

    # Validate event_type and org_id fields.
    assert fields[b"event_type"].decode() == event.event_type
    assert fields[b"org_id"].decode() == event.org_id

    # Validate data deserialises back to the original event.
    restored = PycoreEvent.model_validate_json(fields[b"data"])
    assert restored.event_id == event.event_id
    assert restored.org_id == event.org_id


# ── Test 2: consume roundtrip ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_consume_roundtrip():
    """Publish then consume (single iteration). Handler must be called once
    with the correct PycoreEvent.
    """
    fake_redis = fakeredis.aioredis.FakeRedis()
    bus = make_bus(fake_redis)
    event = make_event()

    stream_key = f"{TOPIC}:{ORG_ID}"
    # Create the group BEFORE publishing — matches production order (group is
    # created at service startup) and avoids the id="$" cursor skipping
    # messages that already exist in the stream.
    await bus._ensure_group(stream_key, bus._group)
    await bus.publish(TOPIC, event)

    received: list[PycoreEvent] = []

    async def handler(e: PycoreEvent) -> None:
        received.append(e)

    # Read new messages and process each.
    entries = await _read_new(bus, stream_key)
    assert len(entries) == 1, "Expected one pending entry after publish"

    msg_id, fields = entries[0]
    await bus._process_entry(stream_key, msg_id, fields, handler, max_retries=3)

    assert len(received) == 1, "Handler must be called exactly once"
    assert received[0].event_id == event.event_id
    assert received[0].event_type == event.event_type
    assert received[0].org_id == event.org_id


# ── Test 3: dead letter after max retries ─────────────────────────────────────


@pytest.mark.asyncio
async def test_dead_letter_after_max_retries():
    """After max_retries deliveries, _process_entry must route to DLQ and ACK.

    We use patch.object on bus._get_delivery_count to simulate increasing delivery
    counts deterministically regardless of fakeredis PEL behavior.
    """
    fake_redis = fakeredis.aioredis.FakeRedis()
    bus = make_bus(fake_redis)
    event = make_event()
    max_retries = 2

    stream_key = f"{TOPIC}:{ORG_ID}"
    await bus._ensure_group(stream_key, bus._group)
    await bus.publish(TOPIC, event)

    entries = await _read_new(bus, stream_key)
    assert len(entries) == 1
    msg_id, fields = entries[0]


    async def failing_handler(e: PycoreEvent) -> None:
        raise RuntimeError("Simulated handler failure")

    # Calls 1 and 2: delivery_count <= max_retries — handler fails, stays in PEL.
    with patch.object(bus, "_get_delivery_count", side_effect=[1, 2]):
        await bus._process_entry(stream_key, msg_id, fields, failing_handler, max_retries)
        await bus._process_entry(stream_key, msg_id, fields, failing_handler, max_retries)

    # DLQ should still be empty after <= max_retries failures.
    dlq_key = f"{stream_key}:dlq"
    dlq_entries = await fake_redis.xrange(dlq_key)
    assert len(dlq_entries) == 0, "DLQ must be empty while delivery_count <= max_retries"

    # Call 3: delivery_count = 3 > max_retries=2 → must go to DLQ and ACK.
    with patch.object(bus, "_get_delivery_count", return_value=3):
        await bus._process_entry(stream_key, msg_id, fields, failing_handler, max_retries)

    # DLQ must have exactly one entry.
    dlq_entries = await fake_redis.xrange(dlq_key)
    assert len(dlq_entries) == 1, "DLQ must contain the failed message after exceeding max_retries"

    dlq_fields = dlq_entries[0][1]
    assert b"dlq_reason" in dlq_fields or b"dlq_reason" in dlq_fields
    reason_key = b"dlq_reason" if b"dlq_reason" in dlq_fields else "dlq_reason"
    dlq_reason = dlq_fields[reason_key]
    if isinstance(dlq_reason, bytes):
        dlq_reason = dlq_reason.decode()
    assert dlq_reason == "max_retries_exceeded"

    # The original message must be ACKed (PEL should be empty).
    pending = await fake_redis.xpending(stream_key, bus._group)
    assert pending["pending"] == 0, "Original message must be ACKed after DLQ routing"


# ── Test 4: successful handler ACKs message ───────────────────────────────────


@pytest.mark.asyncio
async def test_successful_handler_acks_message():
    """After a successful handler call, XPENDING count must be zero."""
    fake_redis = fakeredis.aioredis.FakeRedis()
    bus = make_bus(fake_redis)
    event = make_event()

    stream_key = f"{TOPIC}:{ORG_ID}"
    await bus._ensure_group(stream_key, bus._group)
    await bus.publish(TOPIC, event)

    entries = await _read_new(bus, stream_key)
    assert len(entries) == 1
    msg_id, fields = entries[0]

    async def good_handler(e: PycoreEvent) -> None:
        pass  # success — no exception

    with patch.object(bus, "_get_delivery_count", return_value=1):
        await bus._process_entry(stream_key, msg_id, fields, good_handler, max_retries=3)

    pending = await fake_redis.xpending(stream_key, bus._group)
    assert pending["pending"] == 0, "XPENDING must be 0 after successful handler + ACK"


# ── Test 5: Kafka raises NotImplementedError on publish ───────────────────────


@pytest.mark.asyncio
async def test_kafka_raises_not_implemented_on_publish():
    """KafkaEventBus.publish() must raise NotImplementedError."""
    bus = KafkaEventBus()
    event = make_event()
    with pytest.raises(NotImplementedError) as exc_info:
        await bus.publish(TOPIC, event)
    assert "KafkaEventBus" in str(exc_info.value)
    assert "redis_streams" in str(exc_info.value)


# ── Test 6: Kafka raises NotImplementedError on subscribe ────────────────────


@pytest.mark.asyncio
async def test_kafka_raises_not_implemented_on_subscribe():
    """KafkaEventBus.subscribe() must raise NotImplementedError."""
    bus = KafkaEventBus()

    async def handler(e: PycoreEvent) -> None:
        pass

    with pytest.raises(NotImplementedError) as exc_info:
        await bus.subscribe([TOPIC], "group", "consumer", handler)
    assert "KafkaEventBus" in str(exc_info.value)


# ── Test 7: get_event_bus returns RedisStreamsEventBus ────────────────────────


@pytest.mark.asyncio
async def test_get_event_bus_returns_redis_streams(monkeypatch):
    """With EVENT_BUS_BACKEND=redis_streams, get_event_bus() must return
    a RedisStreamsEventBus instance.
    """
    monkeypatch.setenv("EVENT_BUS_BACKEND", "redis_streams")
    fake_redis = fakeredis.aioredis.FakeRedis()
    bus = get_event_bus(redis_client=fake_redis)
    assert isinstance(bus, RedisStreamsEventBus)


# ── Test 8: get_event_bus returns KafkaEventBus ───────────────────────────────


@pytest.mark.asyncio
async def test_get_event_bus_returns_kafka(monkeypatch):
    """With EVENT_BUS_BACKEND=kafka, get_event_bus() must return a KafkaEventBus."""
    monkeypatch.setenv("EVENT_BUS_BACKEND", "kafka")
    bus = get_event_bus()
    assert isinstance(bus, KafkaEventBus)


# ── Test 9: get_event_bus raises on invalid backend ──────────────────────────


@pytest.mark.asyncio
async def test_get_event_bus_raises_on_invalid_backend(monkeypatch):
    """get_event_bus() must raise ValueError for an unknown backend name."""
    monkeypatch.setenv("EVENT_BUS_BACKEND", "rabbitmq")
    with pytest.raises(ValueError, match="Unknown EVENT_BUS_BACKEND"):
        get_event_bus()


# ── Test 10: check_redis returns True for fake redis ─────────────────────────


@pytest.mark.asyncio
async def test_check_redis_returns_true_for_fake_redis():
    """check_redis() must return True when Redis (fakeredis) is reachable."""
    fake_redis = fakeredis.aioredis.FakeRedis()
    result = await check_redis(fake_redis, timeout=1.0)
    assert result is True


# ── Test 11: check_redis returns False on timeout ────────────────────────────


@pytest.mark.asyncio
async def test_check_redis_returns_false_on_timeout():
    """check_redis() must return False when the PING call hangs past the timeout."""
    fake_redis = fakeredis.aioredis.FakeRedis()

    async def hanging_ping():
        await asyncio.sleep(10)  # simulate a very slow Redis

    with patch.object(fake_redis, "ping", side_effect=hanging_ping):
        result = await check_redis(fake_redis, timeout=0.05)

    assert result is False, "check_redis must return False when PING times out"


# ── Test 12: publish does not log payload at INFO ─────────────────────────────


@pytest.mark.asyncio
async def test_publish_does_not_log_payload_at_info(caplog):
    """publish() must not emit any log record at INFO level or above that
    contains any part of the event payload.
    """
    fake_redis = fakeredis.aioredis.FakeRedis()
    bus = make_bus(fake_redis)

    secret_sender = "Alice Smith"
    secret_body = "Hello, this is a secret message"
    secret_token = "super-secret-token"

    event = make_event(
        payload={
            "sender": secret_sender,
            "body": secret_body,
            "token": secret_token,
        }
    )

    # Capture all log records from all loggers, including propagated ones.
    with caplog.at_level(logging.DEBUG, logger="shared.core.eventbus.redis_backend"):
        await bus.publish(TOPIC, event)

    # Collect all INFO-and-above records from the eventbus logger.
    info_records = [
        r for r in caplog.records
        if r.levelno >= logging.INFO
        and r.name.startswith("shared.core.eventbus")
    ]

    # None of those records may contain payload values.
    for record in info_records:
        message = record.getMessage()
        assert secret_sender not in message, (
            f"Payload 'sender' value leaked into INFO log: {message!r}"
        )
        assert secret_body not in message, (
            f"Payload 'body' value leaked into INFO log: {message!r}"
        )
        assert secret_token not in message, (
            f"Payload 'token' value leaked into INFO log: {message!r}"
        )
