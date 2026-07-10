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

import hmac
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
from shared.observability.tracing import inject_trace_context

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
        _fallback_engine = create_async_engine(
            database_url,
            pool_pre_ping=False,
            connect_args={"statement_cache_size": 0, "prepared_statement_cache_size": 0},
        )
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

async def _write_to_buffer(
    session: AsyncSession,
    platform: str,
    raw_payload: dict,
    org_id: str = "",
) -> None:
    """Write a Redis-unavailable event to the webhook_buffer table."""
    await session.execute(
        text(
            "INSERT INTO webhook_buffer (org_id, platform, raw_payload) "
            "VALUES (CAST(:org_id AS uuid), :platform, CAST(:payload AS jsonb))"
        ),
        {"org_id": org_id, "platform": platform, "payload": json.dumps(raw_payload)},
    )
    await session.commit()
    logger.info(
        "meta_webhook: action=webhook_buffer.write reason=redis_unavailable platform=%s",
        platform,
    )


# ── Main endpoint ─────────────────────────────────────────────────────────────


@router.get("/meta")
async def verify_meta_webhook(request: Request) -> Response:
    """Respond to Meta's webhook verification challenge (GET request).

    Meta sends this GET when you first register or update a webhook URL in
    the developer dashboard.  It expects the hub.challenge value echoed back
    as plain text with HTTP 200.  Returns 403 if the verify token doesn't match.
    """
    mode = request.query_params.get("hub.mode")
    token = request.query_params.get("hub.verify_token")
    challenge = request.query_params.get("hub.challenge", "")

    expected_token: str = request.app.state.settings.meta_webhook_verify_token

    if (
        mode == "subscribe"
        and expected_token
        and token is not None
        and hmac.compare_digest(token, expected_token)
    ):
        logger.info("meta_webhook: verification challenge accepted")
        return Response(content=challenge, media_type="text/plain")

    logger.warning(
        "meta_webhook: verification failed mode=%s",
        mode,
    )
    return Response(status_code=403)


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

    # Reject non-JSON content types early — avoids spending JSON parse time on
    # crafted binary payloads.  Return 200 to prevent retry loops from Meta.
    content_type = request.headers.get("content-type", "").split(";")[0].strip()
    if content_type and content_type != "application/json":
        logger.warning("meta_webhook: unexpected content-type=%s", content_type)
        WEBHOOK_EVENTS_TOTAL.labels(platform="meta", status="invalid_content_type").inc()
        return Response(status_code=200)

    # Determine platform from payload object field (default to "meta").
    # We parse tentatively here; full parse happens after HMAC validation.
    try:
        body_json: dict = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError):
        logger.warning("meta_webhook: invalid JSON body")
        WEBHOOK_EVENTS_TOTAL.labels(platform="meta", status="invalid_json").inc()
        return Response(status_code=200)

    # Normalize Meta's "object" field to our internal platform names.
    _raw_platform: str = body_json.get("object", "meta")
    _platform_map: dict[str, str] = {
        "page": "facebook",
        "whatsapp_business_account": "whatsapp",
    }
    platform: str = _platform_map.get(_raw_platform, _raw_platform)

    # ── 2. HMAC validation ────────────────────────────────────────────────────
    signature_header: str = request.headers.get("X-Hub-Signature-256", "")
    secret: str = (
        request.app.state.facebook_app_secret
        if platform == "facebook"
        else request.app.state.instagram_app_secret
    )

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

    for entry in entries:
        # Each entry has its own business account ID — resolve org per entry
        # so a multi-entry payload containing multiple business IDs routes correctly.
        entry_business_id: str = str(entry.get("id", "unknown"))

        # WhatsApp org resolution uses phone_number_id (from change value metadata),
        # not the WABA ID in entry.id — the two IDs differ and we store phone_number_id
        # in connected_accounts.platform_user_id.  Skip the early lookup for WhatsApp;
        # resolution happens per-change below where metadata is available.
        if platform == "whatsapp":
            entry_org_id: str | None = None
        else:
            entry_org_id = await _resolve_org_id(session, entry_business_id, platform)
            if entry_org_id is None:
                logger.warning(
                    "meta_webhook: no org found for entry id=%s platform=%s — skipping",
                    entry_business_id, platform,
                )
                WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="org_not_found").inc()
                continue

        # Meta payloads use either "messaging" (direct messages) or
        # "changes" (feed changes, comments, etc.).
        messaging_events: list[dict] = entry.get("messaging", [])
        if not messaging_events:
            for change in entry.get("changes", []):
                value = change.get("value", {})
                field = change.get("field", "")

                # Facebook page post comments: field=feed, item=comment, verb=add
                if (
                    field in ("feed", "comments")
                    and value.get("item") == "comment"
                    and value.get("verb", "add") == "add"
                ):
                    comment_id = value.get("comment_id") or value.get("id")
                    text = value.get("message") or value.get("text", "")
                    from_obj = value.get("from", {})
                    sender_id = str(from_obj.get("id", "unknown"))
                    sender_name = from_obj.get("name") or from_obj.get("username")
                    if not comment_id or not text:
                        continue
                    # Skip page's own comment echoes (simple sender-ID check)
                    if sender_id == entry_business_id:
                        continue
                    # Redis marker: publish_post sets outbound:{platform}:{org}:{id}
                    # for comment replies so we can filter the echo without relying
                    # on ID matching (Page ID ≠ IGSID causes false negatives above).
                    _echo_key = f"outbound:{platform}:{entry_org_id}:{comment_id}"
                    try:
                        if await redis_client.exists(_echo_key):
                            await redis_client.delete(_echo_key)
                            continue
                    except Exception:
                        pass  # Redis unavailable — process normally, worst case is a duplicate
                    await _handle_message(
                        platform=platform,
                        org_id=entry_org_id,
                        sender_id=sender_id,
                        sender_name=sender_name,
                        message_id=comment_id,
                        thread_id=value.get("post_id", comment_id),
                        content=text,
                        message_type="comment",
                        redis_client=redis_client,
                        event_bus=event_bus,
                        session=session,
                        raw_payload=body_json,
                    )

                # WhatsApp Business inbound messages
                elif "messages" in value and platform == "whatsapp":
                    # Resolve org by phone_number_id (stored as platform_user_id).
                    phone_number_id: str = value.get("metadata", {}).get("phone_number_id", "")
                    wa_org_id: str | None = (
                        await _resolve_org_id(session, phone_number_id, "whatsapp")
                        if phone_number_id else None
                    )
                    if wa_org_id is None:
                        logger.warning(
                            "meta_webhook: no org for whatsapp phone_number_id=%s — skipping",
                            phone_number_id,
                        )
                        WEBHOOK_EVENTS_TOTAL.labels(platform="whatsapp", status="org_not_found").inc()
                        continue

                    # Build a wa_id → display name map from the contacts array.
                    contacts_map: dict[str, str | None] = {
                        c.get("wa_id", ""): c.get("profile", {}).get("name")
                        for c in value.get("contacts", [])
                    }

                    for msg in value["messages"]:
                        if msg.get("type") != "text":
                            continue  # skip non-text messages (image, audio, etc.)
                        sender_id = str(msg.get("from", "unknown"))
                        message_id = msg.get("id", "")
                        content = msg.get("text", {}).get("body", "")
                        if not message_id or not content:
                            continue
                        await _handle_message(
                            platform="whatsapp",
                            org_id=wa_org_id,
                            sender_id=sender_id,
                            sender_name=contacts_map.get(sender_id),
                            message_id=message_id,
                            thread_id=sender_id,  # WA thread = customer phone number
                            content=content,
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
            sender_name: str | None = msg_event.get("sender", {}).get("name")
            recipient_id: str = msg_event.get("recipient", {}).get("id", "")
            thread_id: str = f"{sender_id}_{recipient_id}" if recipient_id else sender_id
            content: str = message.get("text", "")

            # Skip echo: Meta fires a webhook for messages we sent ourselves.
            # sender_id == entry_business_id catches Facebook echoes where the page
            # ID matches.  For Instagram, the IGSID in sender.id can differ from
            # the numeric page ID in entry.id, so we also check message.is_echo
            # which Meta sets to True for all API-sent message echoes.
            if sender_id == entry_business_id or message.get("is_echo", False):
                logger.info(
                    "meta_webhook: skipping echo from own account platform=%s message_id=%s",
                    platform, message_id,
                )
                WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="echo_skipped").inc()
                continue

            await _handle_message(
                platform=platform,
                org_id=entry_org_id,
                sender_id=sender_id,
                sender_name=sender_name,
                message_id=message_id,
                thread_id=thread_id,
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
    sender_name: str | None,
    message_id: str,
    thread_id: str,
    content: str,
    message_type: str = "dm",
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
                # Store the already-extracted per-message fields so the recovery
                # worker can re-publish without re-parsing the full webhook body.
                # Storing raw_payload (the entire webhook JSON) here was the root
                # cause of the recovery TypeError: process_inbox_message requires
                # thread_id, sender_platform_id, content, etc. which are not
                # present at the top level of the Meta webhook body.
                await _write_to_buffer(
                    session,
                    platform,
                    {
                        "org_id": org_id,
                        "platform": platform,
                        "message_id": message_id,
                        "sender_platform_id": sender_id,
                        "sender_name": sender_name,
                        "thread_id": thread_id,
                        "content": content,
                        "message_type": message_type,
                        "received_at": datetime.now(UTC).isoformat(),
                    },
                    org_id,
                )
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
            "org_id": org_id,
            "platform": platform,
            "message_id": message_id,
            "sender_platform_id": sender_id,
            "sender_name": sender_name,
            "thread_id": thread_id,
            "content": content,
            "message_type": message_type,
            "received_at": datetime.now(UTC).isoformat(),
            "_trace": inject_trace_context({}),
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
        logger.error(
            "meta_webhook: event_bus publish failed platform=%s message_id=%s error=%s",
            platform,
            message_id,
            type(exc).__name__,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="publish_failed").inc()
        return

    # ── c. Prometheus counter ─────────────────────────────────────────────────
    WEBHOOK_EVENTS_TOTAL.labels(platform=platform, status="received").inc()
    logger.info(
        "meta_webhook: processed platform=%s message_id=%s org_id=%s",
        platform,
        message_id,
        org_id,
    )


async def _resolve_org_id(
    session: AsyncSession | None, platform_user_id: str, platform: str
) -> str | None:
    """Resolve the org_id for a webhook entry's business account ID.

    Returns None when no matching connected account is found so the caller can
    skip the entry rather than routing it to an arbitrary or incorrect tenant.
    The previous fallback (SELECT … LIMIT 1 with no WHERE on platform_user_id)
    was removed because it silently routed messages to the wrong org in any
    multi-tenant deployment.

    BYPASSRLS requirement
    ─────────────────────
    connected_accounts has FORCE ROW LEVEL SECURITY.  This function queries
    it cross-tenant (no app.current_org_id context — that's what we're
    resolving), so the connecting role MUST carry the BYPASSRLS attribute.
    Migration 018 grants BYPASSRLS to pycore_webhook (production) and pycore
    (development).  The startup assertion in main.py lifespan checks this and
    refuses to start in production if BYPASSRLS is absent.
    """
    if session is None:
        return None

    try:
        result = await session.execute(
            text(
                "SELECT org_id FROM connected_accounts "
                "WHERE platform = :platform AND platform_user_id = :pid AND is_active = true "
                "LIMIT 1"
            ),
            {"platform": platform, "pid": platform_user_id},
        )
        row = result.fetchone()
        if row:
            return str(row[0])
    except Exception as exc:
        logger.warning("meta_webhook: org_id lookup failed error=%s", type(exc).__name__)

    return None
