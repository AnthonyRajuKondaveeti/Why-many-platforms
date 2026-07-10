"""EventBus consumer — delivers social.kb.doc_status to Socket.IO rooms.

Emits `doc_status_update` to room=org:{org_id} in the /inbox namespace.
The frontend GuidedUploadModal and KnowledgeBase.tsx both listen for this
event and update their local state accordingly.

Mirrors suggestion_consumer.py exactly — same rescan loop, same structure.
"""

from __future__ import annotations

import asyncio
import os

import redis.asyncio as aioredis
import socketio

from shared.core.eventbus.factory import get_event_bus
from shared.core.eventbus.schemas import TOPIC_KB_DOC_STATUS, PycoreEvent
from shared.observability.logging import get_logger
from shared.observability.metrics import WS_MESSAGES_PUSHED_TOTAL

logger = get_logger(__name__)

NAMESPACE = "/inbox"
GROUP = "ws-server-kb"

_MAX_STREAM_KEYS = 500
_RESCAN_INTERVAL = 5


async def _scan_topic_keys(redis_client: aioredis.Redis, topic: str) -> list[str]:
    keys: list[str] = []
    async for key in redis_client.scan_iter(match=f"{topic}:*", count=100):
        keys.append(key.decode() if isinstance(key, bytes) else key)
        if len(keys) >= _MAX_STREAM_KEYS:
            logger.warning(
                "ws.kb_consumer: stream key cap=%d reached topic=%s",
                _MAX_STREAM_KEYS, topic,
            )
            break
    if not keys:
        keys = [topic]
    return keys


async def run_kb_consumer(
    sio: socketio.AsyncServer,
    node_id: str = "ws-default",
) -> None:
    """Consume knowledge base doc status events and push to org rooms."""
    redis_url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/1")
    redis_client: aioredis.Redis = aioredis.from_url(
        redis_url, decode_responses=False, max_connections=5
    )

    consumer_name = f"ws-kb-{node_id}"

    async def _handle_event(event: PycoreEvent) -> None:
        org_id = event.org_id or event.payload.get("org_id", "unknown")
        room = f"org:{org_id}"

        await sio.emit(
            "doc_status_update",
            {
                "id": event.payload.get("id"),
                "status": event.payload.get("status"),
                "chunkCount": event.payload.get("chunkCount", 0),
                "error": event.payload.get("error"),
            },
            room=room,
            namespace=NAMESPACE,
        )
        WS_MESSAGES_PUSHED_TOTAL.labels(event_type="doc_status_update").inc()
        logger.info(
            "ws.kb_consumer.emit event_id=%s org_id=%s status=%s",
            event.event_id, org_id, event.payload.get("status"),
        )

    stream_keys: list[str] = []
    subscribe_task: asyncio.Task | None = None

    try:
        while True:
            current_keys = await _scan_topic_keys(redis_client, TOPIC_KB_DOC_STATUS)
            streams_changed = set(current_keys) != set(stream_keys)
            task_done = subscribe_task is None or subscribe_task.done()

            if streams_changed or task_done:
                if streams_changed:
                    stream_keys = current_keys
                    logger.info(
                        "ws.kb_consumer.rescan consumer=%s streams=%s",
                        consumer_name, stream_keys,
                    )
                if subscribe_task is not None and not subscribe_task.done():
                    subscribe_task.cancel()
                    try:
                        await subscribe_task
                    except asyncio.CancelledError:
                        pass
                elif subscribe_task is not None and subscribe_task.done():
                    if not subscribe_task.cancelled():
                        exc = subscribe_task.exception()
                        if exc:
                            logger.error(
                                "ws.kb_consumer.subscribe_crashed error=%s — restarting",
                                type(exc).__name__,
                            )

                event_bus = get_event_bus(
                    redis_client=redis_client,
                    group=GROUP,
                    consumer=consumer_name,
                )
                subscribe_task = asyncio.create_task(
                    event_bus.subscribe(
                        topics=stream_keys,
                        group=GROUP,
                        consumer_name=consumer_name,
                        handler=_handle_event,
                    )
                )

            try:
                done, _ = await asyncio.wait(
                    {subscribe_task},
                    timeout=_RESCAN_INTERVAL,
                )
                if done:
                    subscribe_task = None
            except asyncio.CancelledError:
                if subscribe_task and not subscribe_task.done():
                    subscribe_task.cancel()
                    try:
                        await subscribe_task
                    except asyncio.CancelledError:
                        pass
                raise
    finally:
        await redis_client.aclose()
