"""telegram.py — POST /webhooks/telegram/{org_id}

Receives Telegram Bot API update events. Telegram POSTs one JSON object
per update (message, edited message, etc.) to the URL we registered via
setWebhook.

Happy path for a text message:
  1. Validate X-Telegram-Bot-Api-Secret-Token header.
  2. Parse update — skip non-message or non-text updates (photos, stickers).
  3. Dedup on update_id (Redis SETNX, 24-hour TTL).
  4. Publish social.inbox.message_received to EventBus.
  5. Return HTTP 200.

Resilience rules (same as meta.py):
  - Never return 5xx. Telegram retries on non-200, which would cause duplicates.
  - Redis unavailable → write to webhook_buffer and return 200.
  - EventBus failure → log, return 200.

thread_id convention
────────────────────
InboxMessage.thread_id is set to str(message.chat.id). For private chats this
equals the user's Telegram ID. The publishing task passes thread_id directly
to connector.reply() which calls sendMessage(chat_id=thread_id) — so replies
arrive in the correct chat without any extra lookup.
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

import hmac as _hmac

from fastapi import APIRouter, Request, Response

from shared.core.eventbus.schemas import TOPIC_INBOX_MESSAGE_RECEIVED, PycoreEvent
from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
from shared.observability.tracing import inject_trace_context

logger = logging.getLogger(__name__)

router = APIRouter(tags=["webhooks"])

_DEDUP_TTL = 86_400  # 24 hours — long enough to catch Telegram's 48-hour retry window


@router.post("/telegram/{org_id}", status_code=200)
async def receive_telegram_webhook(
    org_id: str,
    request: Request,
) -> Response:
    """Receive and process a Telegram Bot API update.

    Telegram retries delivery for 48 hours on non-200 responses, so we
    always return 200 and handle all failure modes internally.
    """
    raw_body = await request.body()

    # ── 1. Validate secret token ──────────────────────────────────────────────
    received_token = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
    expected_token: str = getattr(request.app.state, "telegram_webhook_secret", "")

    if not expected_token:
        logger.error(
            "telegram_webhook: TELEGRAM_WEBHOOK_SECRET not configured — rejecting org_id=%s", org_id
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform="telegram", status="invalid_signature").inc()
        return Response(status_code=403)

    if not _hmac.compare_digest(received_token, expected_token):
        logger.warning(
            "telegram_webhook: invalid secret token org_id=%s", org_id
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform="telegram", status="invalid_signature").inc()
        # Return 200 to prevent Telegram from hammering with retries on a bad secret.
        return Response(status_code=200)

    # ── 2. Parse update ───────────────────────────────────────────────────────
    content_type = request.headers.get("content-type", "").split(";")[0].strip()
    if content_type and content_type != "application/json":
        logger.warning("telegram_webhook: unexpected content-type=%s org_id=%s", content_type, org_id)
        WEBHOOK_EVENTS_TOTAL.labels(platform="telegram", status="invalid_content_type").inc()
        return Response(status_code=200)

    try:
        update: dict = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError):
        logger.warning("telegram_webhook: invalid JSON body org_id=%s", org_id)
        return Response(status_code=200)

    message: dict = update.get("message", {})
    if not message:
        # Edited messages, channel posts, etc. — ack and ignore.
        return Response(status_code=200)

    text: str = message.get("text", "")
    if not text:
        # Photo-only, sticker, voice — not relevant for inbox demo.
        return Response(status_code=200)

    update_id = str(update.get("update_id", ""))
    message_id = str(message.get("message_id", ""))
    chat_id = str(message.get("chat", {}).get("id", ""))
    sender: dict = message.get("from", {})
    sender_platform_id = str(sender.get("id", ""))
    name_parts = filter(None, [sender.get("first_name"), sender.get("last_name")])
    sender_name: str | None = " ".join(name_parts) or sender.get("username") or None
    received_at = datetime.fromtimestamp(message.get("date", 0), tz=UTC).isoformat()

    redis_client = request.app.state.redis
    event_bus = request.app.state.event_bus

    # Normalized payload — built once and reused for both the live EventBus
    # publish and the Redis-down webhook_buffer fallback, so the recovery
    # worker's _REQUIRED_KEYS check (workers/tasks/webhook_recovery.py:230)
    # never sees anything other than this pre-extracted shape. Previously the
    # buffer fallback stored the raw Telegram `update` body instead, which
    # lacks top-level message_id/sender_platform_id/thread_id/content keys —
    # the recovery worker discarded every such row as "legacy" and never
    # delivered it (docs/audit/2026-Q3-audit.md, Flow 6, issue #6).
    normalized_payload = {
        "org_id": org_id,
        "platform": "telegram",
        "message_id": f"{org_id}:{update_id}",
        "sender_platform_id": sender_platform_id,
        "sender_name": sender_name,
        "thread_id": chat_id,
        "content": text,
        "received_at": received_at,
    }

    # ── 3. Dedup on update_id (Redis SETNX) ──────────────────────────────────
    dedup_key = f"tg:dedup:{org_id}:{update_id}"
    try:
        import redis.asyncio as aioredis  # noqa: PLC0415
        already_seen = not await redis_client.set(dedup_key, b"1", nx=True, ex=_DEDUP_TTL)
    except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
        logger.warning(
            "telegram_webhook: redis unavailable — falling back to buffer "
            "org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        await _write_to_buffer(request, org_id, normalized_payload)
        return Response(status_code=200)

    if already_seen:
        logger.info(
            "telegram_webhook: duplicate update_id=%s org_id=%s", update_id, org_id
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform="telegram", status="duplicate").inc()
        return Response(status_code=200)

    # ── 4. Publish to EventBus ────────────────────────────────────────────────
    event = PycoreEvent(
        event_type=TOPIC_INBOX_MESSAGE_RECEIVED,
        org_id=org_id,
        payload={
            **normalized_payload,
            "_trace": inject_trace_context({}),
        },
    )

    try:
        await event_bus.publish(
            TOPIC_INBOX_MESSAGE_RECEIVED,
            event,
            partition_key=org_id,
        )
    except Exception as exc:
        logger.error(
            "telegram_webhook: event_bus publish failed update_id=%s error=%s",
            update_id, type(exc).__name__,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform="telegram", status="publish_failed").inc()
        return Response(status_code=200)

    # ── 5. Counter ────────────────────────────────────────────────────────────
    WEBHOOK_EVENTS_TOTAL.labels(platform="telegram", status="received").inc()
    logger.info(
        "telegram_webhook: processed update_id=%s org_id=%s sender=%s",
        update_id, org_id, sender_platform_id,
    )
    return Response(status_code=200)


# ── Webhook buffer fallback ───────────────────────────────────────────────────

# Module-level singleton — created once on first buffer write, reused thereafter.
# Avoids the cost (and connection pool exhaustion risk) of creating a new engine
# per call under load when Redis is unavailable.
_fallback_engine = None
_fallback_session_factory = None


def _get_fallback_session_factory(database_url: str):  # type: ignore[return]
    """Return (creating on first call) the async session factory for fallback writes."""
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine  # noqa: PLC0415
    global _fallback_engine, _fallback_session_factory
    if _fallback_session_factory is None:
        _fallback_engine = create_async_engine(database_url, pool_pre_ping=True)
        _fallback_session_factory = async_sessionmaker(_fallback_engine, expire_on_commit=False)
    return _fallback_session_factory


async def _write_to_buffer(request: Request, org_id: str, payload: dict) -> None:
    """Best-effort write to webhook_buffer when Redis is unavailable."""
    try:
        from sqlalchemy import text  # noqa: PLC0415
        settings = request.app.state.settings
        factory = _get_fallback_session_factory(settings.database_url)
        async with factory() as session:
            await session.execute(
                text(
                    "INSERT INTO webhook_buffer (org_id, platform, raw_payload) "
                    "VALUES (CAST(:org_id AS uuid), 'telegram', CAST(:payload AS jsonb))"
                ),
                {"org_id": org_id, "payload": json.dumps(payload)},
            )
            await session.commit()
    except Exception as buf_exc:
        logger.error(
            "telegram_webhook: buffer write failed org_id=%s error=%s",
            org_id, type(buf_exc).__name__,
        )
