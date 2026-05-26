"""KafkaEventBus — Phase 7 migration target.

Every method raises NotImplementedError with a clear message pointing to
the migration runbook. The class satisfies the EventBus Protocol so that
get_event_bus() can return it without type errors — it just cannot be used
until Phase 7 implementation work is done.
"""

from collections.abc import Awaitable, Callable

from shared.core.eventbus.schemas import PycoreEvent


class KafkaEventBus:
    """Stub satisfying EventBus Protocol — raises NotImplementedError on all methods.

    Switch to this implementation by setting EVENT_BUS_BACKEND=kafka in the
    environment. Until Phase 7 implementation is complete, starting the service
    with this backend will cause immediate failure, which is intentional —
    it forces explicit migration gating.
    """

    _NOT_IMPLEMENTED_MSG = (
        "KafkaEventBus is not yet implemented. "
        "Set EVENT_BUS_BACKEND=redis_streams for the current phase. "
        "See docs/runbooks/kafka-migration.md for Phase 7 implementation guide."
    )

    async def publish(
        self,
        topic: str,
        event: PycoreEvent,
        *,
        partition_key: str | None = None,
    ) -> str:
        """Not implemented. Raises NotImplementedError."""
        raise NotImplementedError(self._NOT_IMPLEMENTED_MSG)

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
        """Not implemented. Raises NotImplementedError."""
        raise NotImplementedError(self._NOT_IMPLEMENTED_MSG)

    async def close(self) -> None:
        """Not implemented. Raises NotImplementedError."""
        raise NotImplementedError(self._NOT_IMPLEMENTED_MSG)
