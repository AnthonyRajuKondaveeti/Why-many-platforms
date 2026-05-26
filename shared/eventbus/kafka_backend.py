"""shared.eventbus.kafka_backend — KafkaEventBus re-export (Phase 7 stub).

This backend raises NotImplementedError on all methods until Phase 7.
Set EVENT_BUS_BACKEND=kafka only after the Phase 7 implementation is complete.

Implementation lives at shared.core.eventbus.kafka_backend.
"""

from shared.core.eventbus.kafka_backend import KafkaEventBus  # noqa: F401

__all__ = ["KafkaEventBus"]
