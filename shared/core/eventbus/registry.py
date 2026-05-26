"""Central topic → schema registry. Enforces schema at publish time. Phase 0."""

from shared.core.eventbus.schemas import (
    TOPIC_ACCOUNT_DISCONNECTED,
    TOPIC_AI_REPLY_GENERATED,
    TOPIC_ANALYTICS_SYNCED,
    TOPIC_INBOX_MESSAGE_RECEIVED,
    TOPIC_LEAD_CAPTURED,
    TOPIC_POST_PUBLISHED,
    TOPIC_TOKEN_REFRESHED,
    PycoreEvent,
)

TOPIC_REGISTRY: dict[str, type[PycoreEvent]] = {
    TOPIC_INBOX_MESSAGE_RECEIVED: PycoreEvent,
    TOPIC_POST_PUBLISHED: PycoreEvent,
    TOPIC_ANALYTICS_SYNCED: PycoreEvent,
    TOPIC_LEAD_CAPTURED: PycoreEvent,
    TOPIC_AI_REPLY_GENERATED: PycoreEvent,
    TOPIC_TOKEN_REFRESHED: PycoreEvent,
    TOPIC_ACCOUNT_DISCONNECTED: PycoreEvent,
}


def validate_event(topic: str, event: PycoreEvent) -> None:
    schema = TOPIC_REGISTRY.get(topic)
    if schema is None:
        raise ValueError(f"Unknown topic: {topic}")
    if not isinstance(event, schema):
        raise TypeError(f"Event for topic {topic} must be {schema.__name__}")
