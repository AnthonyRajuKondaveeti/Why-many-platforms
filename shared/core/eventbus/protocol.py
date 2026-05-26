"""EventBus Protocol — the only abstraction the rest of the app touches.

Design rules enforced here:
- All application code imports from shared.core.eventbus (the __init__.py)
  or from this module — never from redis_backend or kafka_backend directly.
- publish() is fire-and-forget from the caller's perspective; it returns a
  message ID string for tracing only.
- subscribe() is a long-running coroutine; it blocks until the task is
  cancelled. Callers run it via asyncio.create_task() inside a lifespan handler.
- close() must be called on application shutdown to drain in-flight messages.
- Streams key always embeds org_id (passed as partition_key default) so
  consumers are physically scoped to one tenant and can never accidentally
  read cross-tenant events.
"""

from collections.abc import Awaitable, Callable
from typing import Protocol, runtime_checkable

from shared.core.eventbus.schemas import PycoreEvent


@runtime_checkable
class EventBus(Protocol):
    """Minimal interface that both RedisStreamsEventBus and KafkaEventBus satisfy.

    Any code outside shared/core/eventbus/ should type-annotate against EventBus,
    never against the concrete backend classes.
    """

    async def publish(
        self,
        topic: str,
        event: PycoreEvent,
        *,
        partition_key: str | None = None,
    ) -> str:
        """Publish *event* to *topic*.

        The *partition_key* determines which stream shard receives the event.
        Defaults to ``event.org_id`` when None — this is the correct value for
        all normal application code and ensures cross-tenant isolation at the
        stream level.

        Returns the backend-assigned message ID string (e.g. Redis stream entry ID).
        """
        ...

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
        """Subscribe to *topics* and call *handler* for each event.

        Runs forever; cancel the enclosing task to stop.
        Messages that fail *max_retries* times are moved to the dead-letter
        stream ``{stream_key}:dlq`` and ACKed so they don't block the group.
        """
        ...

    async def close(self) -> None:
        """Gracefully close backend connections."""
        ...
