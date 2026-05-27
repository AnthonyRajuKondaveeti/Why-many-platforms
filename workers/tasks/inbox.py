"""inbox_queue worker — processes social.inbox.message_received events.

Happy path (all steps must complete for XACK to fire):
  1. Upsert inbox_messages with ON CONFLICT DO NOTHING
  2. Publish social.inbox.new_message to EventBus (best-effort, ws delivery)
  3. Dispatch score_and_suggest_task to ai_queue (fire-and-forget)

Retry policy (inherited from CeleryBaseTask):
  - Retryable: OperationalError, ConnectionError, EventBus publish errors
  - Not retryable: ValueError, TypeError (bad payload — retrying won't help)
  - max_retries=3, countdown jitter: [1±20%, 10±20%, 60±20%]

Schema notes:
  - inbox_messages.body is the message content column (not "content").
  - The unique constraint after migration 005 is (platform, platform_message_id).
  - thread_id and received_at are stored in the metadata JSONB column since the
    table has no dedicated columns for them.
  - sender_platform_id and sender_name are nullable TEXT columns on the table.
"""

from __future__ import annotations

import asyncio
import os
import random
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db
from shared.eventbus.factory import get_event_bus
from shared.eventbus.schemas import PycoreEvent
from shared.observability.logging import get_logger
from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
from workers.celery.app import celery_app
from workers.celery.base import CeleryBaseTask

logger = get_logger(__name__)

# ── Retry countdown ladder (seconds) ─────────────────────────────────────────

RETRY_COUNTDOWNS = [1, 10, 60]

# ── Topic constants ───────────────────────────────────────────────────────────

TOPIC_INBOX_NEW_MESSAGE = "social.inbox.new_message"

# ── SQL ───────────────────────────────────────────────────────────────────────
# Unique constraint after migration 005 is (platform, platform_message_id).
# thread_id and received_at stored in metadata JSONB (no dedicated columns).
# body is the correct column name (not "content") per inbox_model.py.

INSERT_SQL = text("""
INSERT INTO inbox_messages (
    org_id, platform, platform_message_id,
    sender_name, sender_platform_id, body,
    message_type, status, metadata
) VALUES (
    :org_id::uuid, :platform, :message_id,
    :sender_name, :sender_platform_id, :content,
    'text', 'unread',
    :metadata::jsonb
)
ON CONFLICT (platform, platform_message_id) DO NOTHING
""")


def _jitter(seconds: int) -> float:
    """±20% jitter to prevent thundering herd on retry."""
    return seconds * random.uniform(0.8, 1.2)


# ── Celery task ───────────────────────────────────────────────────────────────


@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.inbox.process_inbox_message",
    queue="inbox_queue",
    max_retries=3,
    acks_late=True,
    reject_on_worker_lost=True,
)
def process_inbox_message(
    self: CeleryBaseTask,
    org_id: str,
    platform: str,
    message_id: str,
    thread_id: str,
    sender_name: str,
    sender_platform_id: str,
    content: str,
    received_at: str,  # ISO-8601 string — Celery serializes datetime as string
) -> dict[str, Any]:
    """Process a social.inbox.message_received event.

    Steps:
      1. Parse received_at ISO string to datetime.
      2. Delegate all async work to _async_process() via asyncio.run().
      3. Return {"status": "processed", "message_id": message_id} on success.

    Retries OperationalError and ConnectionError with jitter countdown.
    ValueError/TypeError go straight to DLQ (inherited from CeleryBaseTask).
    """
    try:
        # Validate and parse received_at early — raises ValueError if malformed,
        # which is non-retryable (programming/data error, not transient).
        received_at_dt: datetime = datetime.fromisoformat(received_at)
    except (ValueError, TypeError) as exc:
        logger.error(
            "inbox.received_at_parse_failed org_id=%s message_id=%s error=%s",
            org_id,
            message_id,
            exc,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="failed").inc()
        raise

    try:
        asyncio.run(
            _async_process(
                org_id=org_id,
                platform=platform,
                message_id=message_id,
                thread_id=thread_id,
                sender_name=sender_name,
                sender_platform_id=sender_platform_id,
                content=content,
                received_at=received_at_dt,
            )
        )
    except (OperationalError, ConnectionError) as exc:
        logger.warning(
            "inbox.retryable_error org_id=%s message_id=%s error_type=%s attempt=%s",
            org_id,
            message_id,
            type(exc).__name__,
            self.request.retries,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="failed").inc()
        attempt = self.request.retries
        countdown = _jitter(RETRY_COUNTDOWNS[min(attempt, len(RETRY_COUNTDOWNS) - 1)])
        raise self.retry(exc=exc, countdown=countdown)

    return {"status": "processed", "message_id": message_id}


# ── Async core ────────────────────────────────────────────────────────────────


async def _async_process(
    *,
    org_id: str,
    platform: str,
    message_id: str,
    thread_id: str,
    sender_name: str,
    sender_platform_id: str,
    content: str,
    received_at: datetime,
) -> None:
    """Async implementation — DB upsert, EventBus publish, AI dispatch.

    Separated from the synchronous Celery task so it can be called with
    asyncio.run() and also tested directly with pytest-asyncio.
    """
    import json

    # Ensure DB engine is initialised (idempotent).
    database_url = os.environ.get("DATABASE_URL", "")
    if database_url:
        init_db(database_url=database_url)

    metadata_json = json.dumps({
        "thread_id": thread_id,
        "received_at": received_at.isoformat(),
    })

    async with get_async_session() as session:
        # RLS context MUST be the first operation in the session.
        await set_rls_context(session, org_id)

        result = await session.execute(
            INSERT_SQL,
            {
                "org_id": org_id,
                "platform": platform,
                "message_id": message_id,
                "sender_name": sender_name,
                "sender_platform_id": sender_platform_id,
                "content": content,
                "metadata": metadata_json,
            },
        )

    # rowcount == 0 means ON CONFLICT fired — duplicate, skip downstream steps.
    if result.rowcount == 0:  # type: ignore[attr-defined]
        logger.info(
            "inbox.duplicate_skipped action=inbox.duplicate_skipped"
            " org_id=%s message_id=%s platform=%s",
            org_id,
            message_id,
            platform,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="duplicate").inc()
        return

    # ── EventBus publish (best-effort) ────────────────────────────────────────
    try:
        event_bus = get_event_bus()
        await event_bus.publish(
            TOPIC_INBOX_NEW_MESSAGE,
            PycoreEvent(
                event_type=TOPIC_INBOX_NEW_MESSAGE,
                org_id=org_id,
                payload={
                    "message_id": message_id,
                    "platform": platform,
                    "thread_id": thread_id,
                },
            ),
            partition_key=org_id,
        )
    except Exception as exc:
        # Best-effort: DB write already happened; ws push is advisory.
        logger.warning(
            "inbox.eventbus_publish_failed org_id=%s message_id=%s error_type=%s",
            org_id,
            message_id,
            type(exc).__name__,
        )

    # ── AI dispatch (fire-and-forget) ─────────────────────────────────────────
    try:
        from workers.tasks.ai import score_and_suggest_task  # noqa: PLC0415

        score_and_suggest_task.apply_async(
            kwargs={"org_id": org_id, "message_id": message_id},
            queue="ai_queue",
        )
    except Exception as exc:
        logger.warning(
            "inbox.ai_dispatch_failed org_id=%s message_id=%s error_type=%s",
            org_id,
            message_id,
            type(exc).__name__,
        )

    WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="processed").inc()
    logger.info(
        "inbox.message.processed org_id=%s message_id=%s platform=%s",
        org_id,
        message_id,
        platform,
    )
