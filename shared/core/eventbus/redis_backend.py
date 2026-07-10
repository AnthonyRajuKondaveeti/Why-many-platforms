"""Redis Streams implementation of the EventBus Protocol.

This module is the ONLY place in the codebase that imports redis.asyncio directly.
All other modules must use the EventBus Protocol abstraction via get_event_bus()
from shared.core.eventbus.factory.

Stream key layout:  ``{topic}:{partition_key}``
  - partition_key defaults to event.org_id, enforcing per-tenant stream isolation.
  - Stream entry fields: {"data": <json_bytes>, "event_type": <str>, "org_id": <str>}
    The split lets monitoring tools inspect type/org without decoding the full blob.

Dead-letter queue:  ``{stream_key}:dlq``
  - Messages that exceed max_retries are moved here with extra metadata.
  - DLQ entries are never auto-deleted; a separate admin process reviews them.

Log invariant: payload dict is NEVER included in log messages at INFO or WARNING
level. Only event_id, event_type, org_id, and trace_id may appear in structured
log output above DEBUG.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import redis.asyncio

from shared.core.eventbus.schemas import PycoreEvent
from shared.observability.metrics import EVENT_BUS_DLQ_TOTAL

logger = logging.getLogger(__name__)


def _normalise_msg_id(msg_id: bytes | str) -> str:
    """Convert a Redis message ID to a plain string in one canonical place.

    Redis clients may return message IDs as bytes or str depending on whether
    ``decode_responses`` is set on the connection pool. Always call this helper
    before storing or comparing a msg_id.
    """
    if isinstance(msg_id, bytes):
        return msg_id.decode()
    return msg_id


class RedisStreamsEventBus:
    """EventBus backed by Redis Streams with consumer groups.

    Satisfies the EventBus Protocol defined in shared.core.eventbus.protocol.
    Use get_event_bus() from shared.core.eventbus.factory to obtain an instance
    rather than constructing this class directly.
    """

    def __init__(
        self,
        redis_client: redis.asyncio.Redis,
        group: str,
        consumer: str,
        *,
        batch_size: int = 10,
        claim_interval_ms: int = 60_000,
        stream_maxlen: int = 10_000,
        group_start_id: str = "0",
    ) -> None:
        """Initialise the event bus.

        Args:
            redis_client: Async Redis client from create_redis_pool().
            group: Consumer group name. Must be unique per logical service.
            consumer: Consumer identity within the group. Should be unique per
                process/replica (e.g. ``f"{socket.gethostname()}-{os.getpid()}``).
            batch_size: Maximum number of messages to fetch per XREADGROUP call.
            claim_interval_ms: Milliseconds after which idle pending entries are
                claimed from dead consumers via XAUTOCLAIM. Requires Redis ≥ 6.2.
            stream_maxlen: Approximate maximum number of entries per stream.
                Applied on every XADD with the ``~`` modifier to prevent OOM.
            group_start_id: Position used the FIRST time a consumer group is
                created for a given stream key (subscribe()/_ensure_group() is a
                no-op via BUSYGROUP on every call after that — this id never
                takes effect again for that stream).
                ``"0"`` (default) — replay whatever is already in the stream
                (bounded by stream_maxlen). Required for per-tenant partitioned
                streams (topic:org_id), where the group is created lazily on
                whatever poll/rescan first discovers that org's stream. Because
                the stream itself is auto-created by the org's *first* XADD,
                using ``"$"`` here means "start past the tail at discovery time"
                — which silently and permanently drops every message the org
                published between stream creation and discovery, since a group
                created after those entries never sees them via XREADGROUP ">"
                and there is no pending-entry fallback for entries that predate
                the group. "0" is always safe for a first-time group creation:
                there is no prior consumer that could have already processed
                (and would now reprocess) anything.
                ``"$"`` — consume only messages arriving after group creation.
                Only correct when the caller can guarantee the group is created
                before the stream can receive its first write (i.e. no
                discovery race), e.g. a single well-known non-partitioned topic
                whose group is provisioned at service startup before publishers
                are enabled.
        """
        self._redis = redis_client
        self._group = group
        self._consumer = consumer
        self._batch_size = batch_size
        self._claim_interval_ms = claim_interval_ms
        self._stream_maxlen = stream_maxlen
        self._group_start_id = group_start_id

    # ── Publish ───────────────────────────────────────────────────────────────

    async def publish(
        self,
        topic: str,
        event: PycoreEvent,
        *,
        partition_key: str | None = None,
    ) -> str:
        """Publish *event* to a Redis Stream derived from *topic* and *partition_key*.

        The stream key is ``{topic}:{partition_key}`` where partition_key defaults
        to ``event.org_id`` when not supplied, ensuring per-tenant isolation.

        Args:
            topic: Logical topic name (e.g. TOPIC_INBOX_MESSAGE_RECEIVED).
            event: The PycoreEvent to publish.
            partition_key: Override the default org_id-based partitioning. Only
                pass an explicit value in exceptional cases (e.g. global topics).

        Returns:
            The Redis stream entry ID as a string (e.g. ``"1717612345678-0"``).
        """
        pk = partition_key or event.org_id
        stream_key = f"{topic}:{pk}"

        entry_fields: dict[str, bytes | str] = {
            "data": event.model_dump_json().encode(),
            "event_type": event.event_type,
            "org_id": event.org_id,
        }

        raw_msg_id = await self._redis.xadd(  # type: ignore[arg-type]
            stream_key, entry_fields, maxlen=self._stream_maxlen, approximate=True
        )
        msg_id = _normalise_msg_id(raw_msg_id)

        # IMPORTANT: payload is intentionally absent from this log call.
        logger.debug(
            "EventBus.publish: event_id=%s event_type=%s org_id=%s trace_id=%s "
            "stream=%s msg_id=%s",
            event.event_id,
            event.event_type,
            event.org_id,
            event.trace_id,
            stream_key,
            msg_id,
        )

        return msg_id

    # ── Subscribe ─────────────────────────────────────────────────────────────

    async def subscribe(
        self,
        topics: list[str],
        group: str,
        consumer_name: str,
        handler: Callable[[PycoreEvent], Awaitable[None]],
        *,
        block_ms: int = 5000,
        max_retries: int = 3,
    ) -> None:
        """Subscribe to *topics* and dispatch events to *handler*.

        Creates consumer groups on first call (MKSTREAM). Runs until the
        enclosing asyncio task is cancelled.

        Each iteration:
          1. XREADGROUP ">" — delivers new, never-seen messages.
          2. XREADGROUP "0" — re-delivers own pending (previously unACKed) messages.

        Args:
            topics: List of topic name strings (without the partition_key suffix).
                The consumer listens to the pattern ``{topic}:*`` by iterating
                over all known stream keys derived from the topic.
            group: Consumer group name (should match the group this instance was
                created with, passed here for protocol compliance).
            consumer_name: Consumer identity (should match self._consumer).
            handler: Async callable that processes one PycoreEvent.
            block_ms: Milliseconds to block waiting for new messages on XREADGROUP.
            max_retries: Maximum delivery attempts before sending to DLQ.

        Raises:
            asyncio.CancelledError: Propagated after cleanup; callers should not
                suppress this exception.
        """
        # Build stream keys: for subscribe we use the group/consumer stored on
        # the instance. The protocol parameters are accepted for interface
        # compliance but the instance values take precedence.
        _group = group or self._group
        _consumer = consumer_name or self._consumer

        # Ensure consumer groups exist for each topic stream key.
        # We use a placeholder suffix "*" pattern is not valid in Redis;
        # for subscribe we require callers to pass fully-qualified topic names
        # (i.e. the same topic strings used in publish, without the partition suffix).
        # The subscribe loop will discover streams dynamically via SCAN when
        # partition_key varies. For the MVP, single-org mode uses org_id="*" scan.
        # For Phase 1 we match stream keys exactly — callers must pass pre-keyed topics.
        stream_keys = list(topics)  # treated as full stream keys for group creation

        for stream_key in stream_keys:
            await self._ensure_group(stream_key, _group)

        try:
            while True:
                # Pass 1: new messages (ID = ">")
                await self._read_and_process(
                    stream_keys, _group, _consumer, ">", block_ms, max_retries, handler
                )
                # Pass 2: re-deliver own pending messages (ID = "0", non-blocking)
                await self._read_and_process(
                    stream_keys, _group, _consumer, "0", 0, max_retries, handler
                )
                # Pass 3: claim orphaned PEL entries from dead consumers (XAUTOCLAIM)
                for stream_key in stream_keys:
                    await self._autoclaim_idle(
                        stream_key, _group, _consumer, max_retries, handler
                    )
        except asyncio.CancelledError:
            logger.debug(
                "EventBus.subscribe: task cancelled, group=%s consumer=%s",
                _group,
                _consumer,
            )
            raise

    async def _autoclaim_idle(
        self,
        stream_key: str,
        group: str,
        consumer: str,
        max_retries: int,
        handler: Callable[[PycoreEvent], Awaitable[None]],
    ) -> None:
        """Claim and reprocess PEL entries idle ≥ claim_interval_ms from dead consumers.

        Uses XAUTOCLAIM (Redis ≥ 6.2). Silently skipped on older Redis versions
        so deployments without XAUTOCLAIM support degrade gracefully instead of
        crashing the subscribe loop.

        Loops until XAUTOCLAIM returns next_id == "0-0" (no more orphaned entries)
        so a large PEL backlog from a dead consumer is fully drained in one pass
        rather than being processed batch_size entries per subscribe iteration.
        """
        start_id = "0-0"
        try:
            while True:
                result = await self._redis.xautoclaim(
                    stream_key,
                    group,
                    consumer,
                    min_idle_time=self._claim_interval_ms,
                    start_id=start_id,
                    count=self._batch_size,
                )
                # redis-py ≥ 4.3 returns (next_id, [(msg_id, fields), ...], [deleted_ids])
                if not isinstance(result, (list, tuple)) or len(result) < 2:
                    break
                next_id_raw, entries, *_ = result
                entries = entries or []
                for msg_id_raw, fields in entries:
                    msg_id = _normalise_msg_id(msg_id_raw)
                    await self._process_entry(
                        stream_key, msg_id, fields, handler, max_retries
                    )
                # "0-0" means no more orphaned entries beyond this cursor position.
                next_id = _normalise_msg_id(next_id_raw) if next_id_raw else "0-0"
                if not entries or next_id == "0-0":
                    break
                start_id = next_id
        except redis.asyncio.ResponseError as exc:
            # Redis < 6.2 raises ResponseError for unknown commands — degrade gracefully.
            exc_str = str(exc)
            if "ERR" in exc_str or "unknown command" in exc_str.lower():
                logger.debug(
                    "EventBus._autoclaim_idle: XAUTOCLAIM not supported (Redis < 6.2), "
                    "skipping stream=%s",
                    stream_key,
                )
            else:
                raise
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "EventBus._autoclaim_idle: failed stream=%s error=%s",
                stream_key, type(exc).__name__,
            )

    async def _ensure_group(self, stream_key: str, group: str) -> None:
        """Create consumer group if it does not exist; silently ignore BUSYGROUP."""
        try:
            await self._redis.xgroup_create(
                stream_key, group, id=self._group_start_id, mkstream=True
            )
            logger.debug("EventBus: created consumer group=%s stream=%s", group, stream_key)
        except redis.asyncio.ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                pass  # Group already exists — this is expected on restart.
            else:
                raise

    async def _read_and_process(
        self,
        stream_keys: list[str],
        group: str,
        consumer: str,
        read_id: str,
        block_ms: int,
        max_retries: int,
        handler: Callable[[PycoreEvent], Awaitable[None]],
    ) -> None:
        """Issue one XREADGROUP call and process all returned entries.

        For the pending re-delivery pass (read_id="0"), delivery counts are
        batch-fetched with one XPENDING RANGE call per stream rather than one
        call per entry, reducing Redis round-trips from O(N) to O(streams).
        New messages (read_id=">") always have delivery_count=1 so no lookup
        is needed.
        """
        streams_arg: dict[Any, Any] = {key: read_id for key in stream_keys}
        messages = await self._redis.xreadgroup(
            group,
            consumer,
            streams_arg,
            count=self._batch_size,
            block=block_ms if block_ms > 0 else None,
        )
        if not messages:
            return
        for stream_key_raw, entries in messages:
            stream_key = _normalise_msg_id(stream_key_raw)  # may be bytes
            if not entries:
                continue

            # Batch-fetch delivery counts for the pending re-delivery pass.
            # New messages arrive with delivery_count=1 (no PEL entry yet).
            delivery_counts: dict[str, int] = {}
            if read_id != ">":
                msg_ids = [_normalise_msg_id(e[0]) for e in entries]
                try:
                    pending_batch = await self._redis.xpending_range(
                        stream_key,
                        self._group,
                        min=msg_ids[0],
                        max=msg_ids[-1],
                        count=len(msg_ids),
                    )
                    for pi in pending_batch:
                        pid = _normalise_msg_id(pi["message_id"])
                        delivery_counts[pid] = int(pi["times_delivered"])
                except Exception:
                    pass  # Fall back to per-entry _get_delivery_count in _process_entry

            for msg_id_raw, fields in entries:
                msg_id = _normalise_msg_id(msg_id_raw)
                preloaded = delivery_counts.get(msg_id) if read_id != ">" else 1
                await self._process_entry(
                    stream_key, msg_id, fields, handler, max_retries, preloaded
                )

    # ── Entry processing ──────────────────────────────────────────────────────

    async def _process_entry(
        self,
        stream_key: str,
        msg_id: bytes | str,
        fields: dict[bytes | str, bytes | str],
        handler: Callable[[PycoreEvent], Awaitable[None]],
        max_retries: int,
        preloaded_delivery_count: int | None = None,
    ) -> None:
        """Process a single stream entry: route to handler or DLQ.

        This is a standalone, independently testable method. It does not interact
        with the subscribe loop directly — only with Redis and the handler callable.

        Args:
            stream_key: The Redis stream key this entry came from.
            msg_id: The Redis stream entry ID (bytes or str; normalised internally).
            fields: The raw dict of field bytes from the stream entry.
            handler: The async event handler to call on success.
            max_retries: Maximum delivery count before routing to DLQ.
            preloaded_delivery_count: Delivery count pre-fetched by _read_and_process
                in a batch XPENDING call. When provided, skips the per-entry lookup.
        """
        msg_id_str = _normalise_msg_id(msg_id)

        if preloaded_delivery_count is not None:
            delivery_count = preloaded_delivery_count
        else:
            delivery_count = await self._get_delivery_count(stream_key, msg_id_str)

        # Extract event metadata for safe logging (no payload).
        raw_event_type = fields.get(b"event_type") or fields.get("event_type") or b""
        event_type_str = (
            raw_event_type.decode() if isinstance(raw_event_type, bytes) else raw_event_type
        )

        if delivery_count > max_retries:
            await self._send_to_dlq(stream_key, msg_id_str, fields, event_type_str, delivery_count)
            return

        # Deserialise the event from the "data" field.
        raw_data = fields.get(b"data") or fields.get("data") or b"{}"
        if isinstance(raw_data, str):
            raw_data = raw_data.encode()

        try:
            event = PycoreEvent.model_validate_json(raw_data)
        except Exception as exc:
            logger.warning(
                "EventBus._process_entry: failed to deserialise event_type=%s "
                "stream=%s msg_id=%s error=%s",
                event_type_str,
                stream_key,
                msg_id_str,
                type(exc).__name__,
                # payload never logged
            )
            # Move malformed messages to DLQ immediately.
            await self._send_to_dlq(
                stream_key, msg_id_str, fields, event_type_str, delivery_count,
                reason="deserialisation_failed",
            )
            return

        try:
            await handler(event)
            await self._redis.xack(stream_key, self._group, msg_id_str)
            logger.debug(
                "EventBus._process_entry: ACKed event_id=%s event_type=%s "
                "stream=%s msg_id=%s",
                event.event_id,
                event.event_type,
                stream_key,
                msg_id_str,
            )
        except Exception as exc:
            # Do NOT ack — message stays in PEL for retry on next poll.
            # Do NOT log payload — only safe fields.
            logger.warning(
                "EventBus._process_entry: handler failed event_type=%s "
                "delivery_count=%d max_retries=%d stream=%s msg_id=%s error=%s",
                event_type_str,
                delivery_count,
                max_retries,
                stream_key,
                msg_id_str,
                type(exc).__name__,
            )

    async def _send_to_dlq(
        self,
        stream_key: str,
        msg_id_str: str,
        fields: dict[bytes | str, bytes | str],
        event_type_str: str,
        delivery_count: int,
        reason: str = "max_retries_exceeded",
    ) -> None:
        """Move an entry to the dead-letter stream and ACK the original."""
        dlq_key = f"{stream_key}:dlq"

        # Build DLQ entry: include all original fields plus DLQ metadata.
        # We must convert bytes keys/values to str for xadd compatibility.
        dlq_fields: dict[str, bytes | str] = {}
        for k, v in fields.items():
            k_str = k.decode() if isinstance(k, bytes) else k
            dlq_fields[k_str] = v

        dlq_fields["dlq_reason"] = reason
        dlq_fields["original_stream"] = stream_key
        dlq_fields["original_id"] = msg_id_str

        await self._redis.xadd(dlq_key, dlq_fields, maxlen=1000, approximate=True)  # type: ignore[arg-type]
        await self._redis.xack(stream_key, self._group, msg_id_str)

        EVENT_BUS_DLQ_TOTAL.labels(stream=stream_key, reason=reason).inc()

        # ERROR-level so log aggregation (Loki/Datadog) can alert on dlq growth.
        # No payload included — only safe metadata fields.
        logger.error(
            "EventBus.DLQ: event_type=%s delivery_count=%d stream=%s msg_id=%s "
            "dlq_stream=%s reason=%s",
            event_type_str,
            delivery_count,
            stream_key,
            msg_id_str,
            dlq_key,
            reason,
        )

    # ── Delivery count ────────────────────────────────────────────────────────

    async def _get_delivery_count(self, stream_key: str, msg_id_str: str) -> int:
        """Return the number of times a pending entry has been delivered.

        Uses XPENDING RANGE to query the PEL. Returns 1 as a safe fallback
        if the entry is not found (e.g. just ACKed by another consumer) or
        if the Redis command fails.

        Args:
            stream_key: The Redis stream key.
            msg_id_str: The normalised (str) stream entry ID.

        Returns:
            Delivery count integer, minimum 1.
        """
        try:
            pending = await self._redis.xpending_range(
                stream_key,
                self._group,
                min=msg_id_str,
                max=msg_id_str,
                count=1,
            )
            if pending:
                return int(pending[0]["times_delivered"])
            return 1
        except Exception:
            return 1

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    async def close(self) -> None:
        """Close the underlying Redis connection pool gracefully."""
        await self._redis.aclose()
