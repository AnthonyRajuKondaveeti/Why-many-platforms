"""EventBus consumer — delivers social.inbox.new_message to Socket.IO rooms."""
from __future__ import annotations

import socketio

from shared.core.eventbus.protocol import EventBus
from shared.core.eventbus.schemas import (
    TOPIC_INBOX_NEW_MESSAGE,
    PycoreEvent,
)
from shared.observability.logging import get_logger
from shared.observability.metrics import WS_MESSAGES_PUSHED_TOTAL

logger = get_logger(__name__)

NAMESPACE = "/inbox"
GROUP = "ws-server"


async def run_inbox_consumer(
    sio: socketio.AsyncServer,
    event_bus: EventBus,
    node_id: str = "ws-default",
) -> None:
    """Consume inbox events and push to org rooms via Socket.IO.

    Runs as a background asyncio.Task (started in the FastAPI lifespan).
    Blocks forever on event_bus.subscribe(); cancellation propagates the
    CancelledError out of subscribe() cleanly.

    Args:
        sio:        The Socket.IO server instance.
        event_bus:  An initialised EventBus (Redis Streams or Kafka).
        node_id:    Unique consumer identity for this process (from settings).
    """
    consumer_name = f"ws-{node_id}"

    async def _handle_event(event: PycoreEvent) -> None:
        """Deliver one inbox event to the relevant org room."""
        org_id = event.org_id or event.payload.get("org_id", "unknown")
        room = f"org:{org_id}"

        # Merge envelope-level org_id into the payload for the client.
        payload = dict(event.payload)
        payload.setdefault("org_id", org_id)

        await sio.emit(
            "new_message",
            payload,
            room=room,
            namespace=NAMESPACE,
        )
        WS_MESSAGES_PUSHED_TOTAL.labels(
            org_id=org_id, event_type="new_message"
        ).inc()
        logger.info(
            "ws.consumer.emit event_id=%s org_id=%s room=%s",
            event.event_id,
            org_id,
            room,
        )

    # Stream key is "{topic}:ws-fanout" — must match partition_key used in inbox task.
    await event_bus.subscribe(
        topics=[f"{TOPIC_INBOX_NEW_MESSAGE}:ws-fanout"],
        group=GROUP,
        consumer_name=consumer_name,
        handler=_handle_event,
    )
