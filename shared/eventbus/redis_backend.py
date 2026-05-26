"""shared.eventbus.redis_backend — RedisStreamsEventBus re-export.

Prefer the factory over direct instantiation:

    bus = get_event_bus(redis_client=redis)   # ← correct
    bus = RedisStreamsEventBus(...)            # ← only for tests / type stubs

Implementation lives at shared.core.eventbus.redis_backend.
"""

from shared.core.eventbus.redis_backend import RedisStreamsEventBus  # noqa: F401

__all__ = ["RedisStreamsEventBus"]
