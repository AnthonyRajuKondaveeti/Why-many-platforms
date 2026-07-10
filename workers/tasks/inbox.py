"""inbox_queue worker — processes social.inbox.message_received events.

Happy path (all steps must complete for XACK to fire):
  1. Upsert inbox_messages with ON CONFLICT DO NOTHING
  2. Publish social.inbox.new_message to EventBus (best-effort, ws delivery)
  3. Dispatch score_and_suggest_task to ai_queue (fire-and-forget)

Instagram sender-name enrichment
─────────────────────────────────
Instagram DM webhooks carry only the sender's IGSID, not their display name.
The name is fetched via the Graph API in a separate background task
(enrich_sender_name) dispatched after the message is saved.  This keeps the
hot path clear of external HTTP latency (~300 ms p50).

Retry policy (inherited from CeleryBaseTask):
  - Retryable: OperationalError, ConnectionError, EventBus publish errors
  - Not retryable: ValueError, TypeError (bad payload — retrying won't help)
  - max_retries=3, countdown jitter: [1±20%, 10±20%, 60±20%]

Schema notes:
  - inbox_messages.body is the message content column (not "content").
  - The unique constraint is (platform, platform_message_id) — two columns.
  - thread_id and received_at are stored in the metadata JSONB column since the
    table has no dedicated columns for them.
  - sender_platform_id and sender_name are nullable TEXT columns on the table.
"""

from __future__ import annotations

import os
import random
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import OperationalError

import redis.asyncio as _aioredis

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db, is_db_initialized
from shared.eventbus.factory import get_event_bus as _get_event_bus_impl
from shared.eventbus.schemas import TOPIC_INBOX_NEW_MESSAGE, PycoreEvent
from shared.observability.logging import get_logger
from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
from workers.celery.app import celery_app
from workers.celery.async_setup import run_async
from workers.celery.base import CeleryBaseTask

logger = get_logger(__name__)

# Module-level singleton Redis client for event bus publishing.
_worker_eb_redis: _aioredis.Redis | None = None


def _worker_event_bus():
    global _worker_eb_redis
    if _worker_eb_redis is None:
        url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
        _worker_eb_redis = _aioredis.from_url(url, decode_responses=False)
    return _get_event_bus_impl(redis_client=_worker_eb_redis)


RETRY_COUNTDOWNS = [1, 10, 60]

UPSERT_CONVERSATION_SQL = text("""
INSERT INTO conversations
  (id, org_id, platform, contact_platform_id, contact_name,
   last_message_at, last_message_body, last_message_direction, unread_count)
VALUES
  (gen_random_uuid(), CAST(:org_id AS UUID), CAST(:platform AS platform_type),
   :sender_platform_id, COALESCE(:sender_name, :fallback_name),
   now(), :body, 'inbound', 0)
ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
  contact_name           = COALESCE(:sender_name, conversations.contact_name),
  last_message_at        = EXCLUDED.last_message_at,
  last_message_body      = EXCLUDED.last_message_body,
  last_message_direction = 'inbound',
  updated_at             = now()
RETURNING id
""")

INCREMENT_UNREAD_SQL = text("""
UPDATE conversations
SET unread_count = unread_count + 1,
    updated_at   = now()
WHERE id = CAST(:conv_id AS UUID)
""")

INSERT_SQL = text("""
INSERT INTO inbox_messages (
    org_id, platform, platform_message_id,
    sender_name, sender_platform_id, body,
    message_type, status, metadata,
    connected_account_id, conversation_id
) VALUES (
    CAST(:org_id AS UUID), :platform, :message_id,
    :sender_name, :sender_platform_id, :content,
    CAST(:message_type AS message_type), 'unread',
    CAST(:metadata AS JSONB),
    (
        SELECT id FROM connected_accounts
        WHERE org_id = CAST(:org_id AS UUID)
          AND platform = :platform
          AND is_active = TRUE
        LIMIT 1
    ),
    CAST(:conversation_id AS UUID)
)
ON CONFLICT (platform, platform_message_id) DO NOTHING
RETURNING id, created_at
""")


def _jitter(seconds: int) -> float:
    return seconds * random.uniform(0.8, 1.2)


_PLATFORM_DISPLAY_NAMES = {
    "facebook": "Facebook User",
    "instagram": "Instagram User",
    "whatsapp": "WhatsApp User",
}


def _display_name_fallback(platform: str) -> str:
    return _PLATFORM_DISPLAY_NAMES.get(platform, "Unknown User")


# ── Primary inbox task ────────────────────────────────────────────────────────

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
    received_at: str,
    message_type: str = "dm",
    **_extra,
) -> dict[str, Any]:
    try:
        received_at_dt: datetime = datetime.fromisoformat(received_at)
    except (ValueError, TypeError) as exc:
        logger.error(
            "inbox.received_at_parse_failed org_id=%s message_id=%s error=%s",
            org_id, message_id, exc,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="failed").inc()
        raise

    try:
        run_async(
            _async_process(
                org_id=org_id,
                platform=platform,
                message_id=message_id,
                thread_id=thread_id,
                sender_name=sender_name,
                sender_platform_id=sender_platform_id,
                content=content,
                received_at=received_at_dt,
                message_type=message_type,
            )
        )
    except (OperationalError, ConnectionError) as exc:
        logger.warning(
            "inbox.retryable_error org_id=%s message_id=%s error_type=%s attempt=%s",
            org_id, message_id, type(exc).__name__, self.request.retries,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="failed").inc()
        attempt = self.request.retries
        countdown = _jitter(RETRY_COUNTDOWNS[min(attempt, len(RETRY_COUNTDOWNS) - 1)])
        raise self.retry(exc=exc, countdown=countdown)

    return {"status": "processed", "message_id": message_id}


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
    message_type: str = "dm",
) -> None:
    import json  # noqa: PLC0415

    # If worker_process_init ran, the pool is already initialised — skip NullPool.
    database_url = os.environ.get("DATABASE_URL", "")
    if database_url and not is_db_initialized():
        init_db(database_url=database_url, use_null_pool=True)

    metadata_payload = {
        "thread_id": thread_id,
        "received_at": received_at.isoformat(),
    }
    metadata_json = json.dumps(metadata_payload)

    db_id: str | None = None
    created_at_iso: str | None = None

    async with get_async_session() as session:
        await set_rls_context(session, org_id)

        conv_row = (await session.execute(
            UPSERT_CONVERSATION_SQL,
            {
                "org_id": org_id,
                "platform": platform,
                "sender_platform_id": sender_platform_id,
                "sender_name": sender_name or None,
                "fallback_name": _display_name_fallback(platform),
                "body": content[:500],
            },
        )).fetchone()
        conversation_id = str(conv_row[0]) if conv_row else None

        result = await session.execute(
            INSERT_SQL,
            {
                "org_id": org_id,
                "platform": platform,
                "message_id": message_id,
                "sender_name": sender_name,
                "sender_platform_id": sender_platform_id,
                "content": content,
                "message_type": message_type,
                "metadata": metadata_json,
                "conversation_id": conversation_id,
            },
        )
        row = result.fetchone()
        if row is not None:
            db_id = str(row[0])
            created_at_iso = row[1].isoformat()
            # Increment only when the message was actually inserted — not on duplicate delivery.
            await session.execute(INCREMENT_UNREAD_SQL, {"conv_id": conversation_id})

    if db_id is None:
        logger.info(
            "inbox.duplicate_skipped org_id=%s message_id=%s platform=%s",
            org_id, message_id, platform,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="duplicate").inc()
        return

    # ── Sender name enrichment (off hot path) ─────────────────────────────────
    # Instagram and Facebook DMs carry only the sender platform ID — resolve via Graph API.
    if not sender_name and platform in ("instagram", "facebook"):
        try:
            enrich_sender_name.apply_async(
                kwargs={
                    "org_id": org_id,
                    "db_message_id": db_id,
                    "sender_platform_id": sender_platform_id,
                    "platform": platform,
                },
                queue="inbox_queue",
            )
        except Exception as exc:
            logger.warning(
                "inbox.enrich_dispatch_failed org_id=%s error=%s",
                org_id, type(exc).__name__,
            )

    # ── EventBus publish (best-effort) ────────────────────────────────────────
    try:
        event_bus = _worker_event_bus()
        await event_bus.publish(
            TOPIC_INBOX_NEW_MESSAGE,
            PycoreEvent(
                event_type=TOPIC_INBOX_NEW_MESSAGE,
                org_id=org_id,
                payload={
                    "id": db_id,
                    "platform": platform,
                    "platform_message_id": message_id,
                    "sender_name": sender_name,
                    "sender_platform_id": sender_platform_id,
                    "body": content,
                    "status": "unread",
                    "created_at": created_at_iso,
                    "metadata": metadata_payload,
                },
            ),
            partition_key="ws-fanout",
        )
    except Exception as exc:
        logger.warning(
            "inbox.eventbus_publish_failed org_id=%s message_id=%s error_type=%s",
            org_id, message_id, type(exc).__name__,
        )

    # ── AI dispatch (fire-and-forget) ─────────────────────────────────────────
    try:
        from workers.tasks.ai import score_and_suggest_task  # noqa: PLC0415
        score_and_suggest_task.apply_async(
            kwargs={"org_id": org_id, "message_id": db_id},
            queue="ai_queue",
        )
    except Exception as exc:
        logger.warning(
            "inbox.ai_dispatch_failed org_id=%s message_id=%s error_type=%s",
            org_id, message_id, type(exc).__name__,
        )

    WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="processed").inc()
    logger.info(
        "inbox.message.processed org_id=%s message_id=%s platform=%s",
        org_id, message_id, platform,
    )


# ── Sender name enrichment task ───────────────────────────────────────────────

@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.inbox.enrich_sender_name",
    queue="inbox_queue",
    max_retries=2,
    acks_late=True,
)
def enrich_sender_name(
    self: CeleryBaseTask,
    *,
    org_id: str,
    db_message_id: str,
    sender_platform_id: str,
    platform: str,
) -> dict[str, Any]:
    """Resolve and persist the Instagram sender display name (best-effort).

    Dispatched off the hot path by process_inbox_message so message delivery
    is never delayed by the external Graph API call (~300 ms p50).
    """
    if platform not in ("instagram", "facebook"):
        return {"status": "skipped", "platform": platform}

    database_url = os.environ.get("DATABASE_URL", "")
    if database_url and not is_db_initialized():
        init_db(database_url=database_url, use_null_pool=True)

    return run_async(
        _async_enrich_sender_name(
            org_id=org_id,
            db_message_id=db_message_id,
            sender_platform_id=sender_platform_id,
            platform=platform,
        )
    )


async def _async_enrich_sender_name(
    *,
    org_id: str,
    db_message_id: str,
    sender_platform_id: str,
    platform: str = "instagram",
) -> dict[str, Any]:
    if platform == "facebook":
        name = await _fetch_facebook_sender_name(
            org_id=org_id,
            sender_platform_id=sender_platform_id,
            db_id=db_message_id,
        )
    else:
        name = await _fetch_instagram_sender_name(
            org_id=org_id,
            sender_platform_id=sender_platform_id,
            db_id=db_message_id,
        )
    if not name:
        return {"status": "not_found"}

    # Update conversation.contact_name if it's still a placeholder — either the
    # raw platform ID or the generic per-platform fallback label that
    # process_inbox_message stores when no name is available at ingest time
    # (see _display_name_fallback / UPSERT_CONVERSATION_SQL above). Comparing
    # only against the raw ID missed the common case: Instagram/Facebook DMs
    # carry no name at webhook time, so the conversation is created with
    # "Instagram User"/"Facebook User", not the raw sender_platform_id.
    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                text("""
                    UPDATE conversations
                       SET contact_name = :name,
                           updated_at   = now()
                     WHERE org_id                = CAST(:org_id AS UUID)
                       AND contact_platform_id   = :sender_id
                       AND contact_name IN (:sender_id, :fallback_name)
                """),
                {
                    "name": name,
                    "org_id": org_id,
                    "sender_id": sender_platform_id,
                    "fallback_name": _display_name_fallback(platform),
                },
            )
    except Exception as exc:
        logger.warning(
            "inbox.enrich: conversation update failed org_id=%s error=%s",
            org_id, type(exc).__name__,
        )

    return {"status": "enriched", "name": name}


async def _fetch_instagram_sender_name(
    *,
    org_id: str,
    sender_platform_id: str,
    db_id: str,
) -> str | None:
    """Fetch the sender's display name from the Instagram Graph API and persist it.

    Best-effort: any failure is logged and silently swallowed.
    """
    import httpx  # noqa: PLC0415
    from shared.config.secrets import get_secret_provider  # noqa: PLC0415
    from shared.security.token_encryption import decrypt_token  # noqa: PLC0415

    try:
        async with get_async_session() as s:
            await set_rls_context(s, org_id)
            row = (await s.execute(
                text(
                    "SELECT access_token_enc FROM connected_accounts "
                    "WHERE org_id = CAST(:org_id AS UUID) AND platform = 'instagram' "
                    "AND is_active = true LIMIT 1"
                ),
                {"org_id": org_id},
            )).fetchone()

        if not row:
            return None

        secret_provider = get_secret_provider()
        access_token = await decrypt_token(bytes(row[0]), secret_provider)

        async with httpx.AsyncClient(timeout=httpx.Timeout(15.0)) as http:
            resp = await http.get(
                f"https://graph.instagram.com/v20.0/{sender_platform_id}",
                params={"fields": "name,username", "access_token": access_token},
            )

        if resp.status_code != 200:
            logger.warning(
                "inbox.sender_name_fetch: Graph API returned %d sender_id=%s",
                resp.status_code, sender_platform_id,
            )
            return None

        data = resp.json()
        name: str | None = data.get("name") or data.get("username")

        if name:
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                await s.execute(
                    text("UPDATE inbox_messages SET sender_name = :name WHERE id = CAST(:id AS UUID)"),
                    {"name": name, "id": db_id},
                )
            logger.info(
                "inbox.sender_name_resolved sender_id=%s name=%s", sender_platform_id, name
            )

        return name

    except Exception as exc:
        logger.warning(
            "inbox.sender_name_fetch_failed sender_id=%s error=%s",
            sender_platform_id, type(exc).__name__,
        )
        return None


async def _fetch_facebook_sender_name(
    *,
    org_id: str,
    sender_platform_id: str,
    db_id: str,
) -> str | None:
    """Fetch the Facebook sender display name from Graph API and persist it."""
    import httpx  # noqa: PLC0415
    from shared.config.secrets import get_secret_provider  # noqa: PLC0415
    from shared.security.token_encryption import decrypt_token  # noqa: PLC0415

    try:
        async with get_async_session() as s:
            await set_rls_context(s, org_id)
            row = (await s.execute(
                text(
                    "SELECT access_token_enc FROM connected_accounts "
                    "WHERE org_id = CAST(:org_id AS UUID) AND platform = 'facebook' "
                    "AND is_active = true LIMIT 1"
                ),
                {"org_id": org_id},
            )).fetchone()

        if not row:
            return None

        secret_provider = get_secret_provider()
        access_token = await decrypt_token(bytes(row[0]), secret_provider)

        # First try direct PSID lookup
        async with httpx.AsyncClient(timeout=httpx.Timeout(15.0)) as http:
            resp = await http.get(
                f"https://graph.facebook.com/v20.0/{sender_platform_id}",
                params={"fields": "name", "access_token": access_token},
            )

        name: str | None = None
        if resp.status_code == 200:
            name = resp.json().get("name")

        # Fallback: look up via Conversations API (works when direct PSID lookup is restricted)
        if not name:
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                page_row = (await s.execute(
                    text(
                        "SELECT platform_user_id FROM connected_accounts "
                        "WHERE org_id = CAST(:org_id AS UUID) AND platform = 'facebook' "
                        "AND is_active = true LIMIT 1"
                    ),
                    {"org_id": org_id},
                )).fetchone()
            if page_row:
                page_id = page_row[0]
                async with httpx.AsyncClient(timeout=httpx.Timeout(15.0)) as http:
                    conv_resp = await http.get(
                        f"https://graph.facebook.com/v20.0/{page_id}/conversations",
                        params={
                            "user_id": sender_platform_id,
                            "fields": "participants{name,id}",
                            "access_token": access_token,
                        },
                    )
                if conv_resp.status_code == 200:
                    convs = conv_resp.json().get("data", [])
                    for conv in convs:
                        for p in conv.get("participants", {}).get("data", []):
                            if p.get("id") != page_id:
                                name = p.get("name")
                                break
                        if name:
                            break
                else:
                    logger.warning(
                        "inbox.fb_sender_name_fetch: conversations API returned %d sender_id=%s body=%s",
                        conv_resp.status_code, sender_platform_id, conv_resp.text[:300],
                    )

        if name:
            async with get_async_session() as s:
                await set_rls_context(s, org_id)
                await s.execute(
                    text("UPDATE inbox_messages SET sender_name = :name WHERE id = CAST(:id AS UUID)"),
                    {"name": name, "id": db_id},
                )
            logger.info(
                "inbox.fb_sender_name_resolved sender_id=%s name=%s", sender_platform_id, name
            )

        return name

    except Exception as exc:
        logger.warning(
            "inbox.fb_sender_name_fetch_failed sender_id=%s error=%s",
            sender_platform_id, type(exc).__name__,
        )
        return None
