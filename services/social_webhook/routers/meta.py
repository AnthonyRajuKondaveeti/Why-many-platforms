"""meta.py — POST /webhooks/meta

Handles BOTH Instagram and Facebook webhooks (same Meta webhook format).

Happy path per message event:
  1. Read raw body bytes (HMAC requires raw bytes, not parsed JSON).
  2. Validate HMAC-SHA256 → 403 on failure.
  3. Parse JSON → iterate entry[].messaging[] or entry[].changes[].
  4. For each message:
     a. Dedup check (Redis SETNX) — skip if duplicate, return 200.
     b. Publish to EventBus topic social.inbox.message_received.
  5. Increment webhook_events_total Prometheus counter.
  6. Return HTTP 200.

Resilience rules:
  - Never return 5xx. All exceptions are caught and logged.
  - If Redis is unavailable, fall back to webhook_buffer table and return 200.
  - EventBus publish failures are logged; dedup key already set so loss is
    acceptable and the event won't be double-processed if retried.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncGenerator
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from services.social_webhook.validators.dedup import is_duplicate
from services.social_webhook.validators.hmac import validate_signature
from shared.core.eventbus.schemas import TOPIC_INBOX_MESSAGE_RECEIVED, PycoreEvent
from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL

logger = logging.getLogger(__name__)

router = APIRouter(tags=["webhooks"])

# ── DB dependency (for webhook_buffer fallback) ───────────────────────────────

# Engine is created lazily on first use so that import of this module does not
# require a live database (important for tests that mock app.state).
_fallback_engine = None
_fallback_session_factory = None


def _get_fallback_session_factory(database_url: str) -> async_sessionmaker[AsyncSession]:
    """Return (creating on first call) the async session factory for fallback writes."""
    global _fallback_engine, _fallback_session_factory
    if _fallback_session_factory is None:
        _fallback_engine = create_async_engine(database_url, pool_pre_ping=True)
        _fallback_session_factory = async_sessionmaker(
            _fallback_engine, expire_on_commit=False
        )
    return _fallback_session_factory


async def get_db_session(request: Request) -> AsyncGenerator[AsyncSession | None, None]:
    """Yield an async DB session for webhook_buffer fallback writes.

    Yields None if the database URL is not configured or if session creation
    itself fails — the router handles None gracefully.
    """
    try:
        settings = request.app.state.settings
        factory = _get_fallback_session_factory(settings.database_url)
        async with factory() as session:
            yield session
    except Exception as exc:
        logger.warning(
            "meta_webhook: db session unavailable, fallback buffer disabled error=%s",
            type(exc).__name__,
        )
        yield None


# ── Webhook buffer helper ─────────────────────────────────────────────────────

_BUFFER_DDL = """
CREATE TABLE IF NOT EXISTS webhook_buffer (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    platform TEXT NOT NULL,
    raw_payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed BOOLEAN NOT NULL DEFAULT FALSE
)
"""


async def _write_to_buffer(
    session: AsyncSession,
    platform: str,
    raw_payload: dict,
) -> None:
    """Write an unparseable / Redis-unavailable event to the webhook_buffer table."""
    # Ensure the table exists (idempotent CREATE TABLE IF NOT EXISTS).
    await session.execute(text(_BUFFER_DDL))
    await session.execute(
        text(
            "INSERT INTO webhook_buffer (platform, raw_payload) VALUES (:platform, :payload::jsonb)"
        ),
        {"platform": platform, "payload": json.dumps(raw_payload)},
    )
    await session.commit()
    logger.info(
        "meta_webhook: action=webhook_buffer.write reason=redis_unavailable platform=%s",
        platform,
    )


# ── Main endpoint ─────────────────────────────────────────────────────────────


@router.post("/meta", status_code=200)
async def receive_meta_webhook(
    request: Request,
    session: AsyncSession | None = Depends(get_db_session),
) -> Response:
    """Receive and process a Meta (Instagram / Facebook) webhook POST.

    Always returns HTTP 200 — Meta retries on non-200 responses which would
    cause duplicate delivery. All failure modes are handled internally.
    """
    # ── 1. Read raw body (must happen before json() to preserve bytes for HMAC) ─
    raw_body: bytes = await request.body()

    # Determine platform from payload object field (default to "meta").
    # We parse tentatively here; full parse happens after HMAC validation.
    try:
        body_json: dict = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError):
        logger.warning("meta_webhook: invalid JSON body")
        WEBHOOK_EVENTS_TOTAL.labels(platform="meta", status="invalid_signature").inc()
        return Response(status_code=200)

    platform: str = body_json.get("object", "meta")

    # ── 2. HMAC validation ────────────────────────────────────────────────────
    signature_header: str = request.headers.get("X-Hub-Signature-256", "")
    secret: str = request.app.state.instagram_app_secret

    if not validate_signature(raw_body, signature_header, secret):
        logger.warning(
            "meta_webhook: invalid HMAC signature platform=%s",
            platform,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="invalid_signature").inc()
        return Response(status_code=403)

    # ── 3. Extract message events ─────────────────────────────────────────────
    entries: list[dict] = body_json.get("entry", [])
    if not entries:
        # Verification ping or empty payload — ack and return.
        return Response(status_code=200)

    redis_client = request.app.state.redis
    event_bus = request.app.state.event_bus

    # TODO (Phase 2): resolve org_id from platform_user_id → org lookup table.
    # For now use entry[0]["id"] (the page_id) as a placeholder org_id.
    placeholder_org_id: str = str(entries[0].get("id", "unknown"))

    for entry in entries:
        # Meta payloads use either "messaging" (direct messages) or
        # "changes" (feed changes, comments, etc.).
        messaging_events: list[dict] = entry.get("messaging", [])
        if not messaging_events:
            # Try changes[] — extract message-type changes only.
            for change in entry.get("changes", []):
                value = change.get("value", {})
                if "messages" in value:
                    for msg in value["messages"]:
                        await _handle_message(
                            platform=platform,
                            org_id=placeholder_org_id,
                            sender_id=msg.get("from", {}).get("id", "unknown"),
                            message_id=msg.get("id", ""),
                            content=msg.get("text", {}).get("body", ""),
                            redis_client=redis_client,
                            event_bus=event_bus,
                            session=session,
                            raw_payload=body_json,
                        )
            continue

        for msg_event in messaging_events:
            message: dict = msg_event.get("message", {})
            message_id: str = message.get("mid", "")
            if not message_id:
                continue  # malformed — skip

            sender_id: str = msg_event.get("sender", {}).get("id", "unknown")
            content: str = message.get("text", "")

            await _handle_message(
                platform=platform,
                org_id=placeholder_org_id,
                sender_id=sender_id,
                message_id=message_id,
                content=content,
                redis_client=redis_client,
                event_bus=event_bus,
                session=session,
                raw_payload=body_json,
            )

    return Response(status_code=200)


async def _handle_message(
    *,
    platform: str,
    org_id: str,
    sender_id: str,
    message_id: str,
    content: str,
    redis_client,
    event_bus,
    session: AsyncSession | None,
    raw_payload: dict,
) -> None:
    """Process a single message event: dedup → publish → counter.

    All exceptions are caught here to ensure the outer endpoint never returns 5xx.
    """
    import redis.asyncio as aioredis  # noqa: PLC0415

    # ── a. Dedup check (Redis SETNX) ─────────────────────────────────────────
    try:
        duplicate = await is_duplicate(redis_client, platform, message_id)
    except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
        # Redis unavailable — fall back to webhook_buffer and return 200.
        logger.warning(
            "meta_webhook: action=webhook_buffer.write reason=redis_unavailable "
            "platform=%s error=%s",
            platform,
            type(exc).__name__,
        )
        if session is not None:
            try:
                await _write_to_buffer(session, platform, raw_payload)
            except Exception as buf_exc:
                logger.error(
                    "meta_webhook: webhook_buffer write failed platform=%s error=%s",
                    platform,
                    type(buf_exc).__name__,
                )
        return

    if duplicate:
        logger.info(
            "meta_webhook: duplicate message_id=%s platform=%s",
            message_id,
            platform,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="duplicate").inc()
        return

    # ── b. Publish to EventBus ────────────────────────────────────────────────
    event = PycoreEvent(
        event_type=TOPIC_INBOX_MESSAGE_RECEIVED,
        org_id=org_id,
        payload={
            "platform": platform,
            "message_id": message_id,
            "sender_platform_id": sender_id,
            "content": content,
            "received_at": datetime.now(UTC).isoformat(),
        },
    )

    try:
        # publish is a fast Redis XADD (~1ms) — call directly, no create_task needed.
        await event_bus.publish(
            TOPIC_INBOX_MESSAGE_RECEIVED,
            event,
            partition_key=org_id,
        )
    except Exception as exc:
        # Non-fatal: dedup key is already set, so the event won't be re-processed
        # if the caller retries. Log the loss and return 200 anyway.
        logger.error(
            "meta_webhook: event_bus publish failed platform=%s message_id=%s error=%s",
            platform,
            message_id,
            type(exc).__name__,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="received").inc()
        return

    # ── c. Prometheus counter ─────────────────────────────────────────────────
    WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="received").inc()
    logger.info(
        "meta_webhook: processed platform=%s message_id=%s org_id=%s",
        platform,
        message_id,
        org_id,
    )
