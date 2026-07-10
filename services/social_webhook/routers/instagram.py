"""instagram.py — GET/POST /webhooks/instagram

Dedicated Instagram webhook handler in social-webhook.

GET:  Meta's hub.challenge verification handshake.
POST: HMAC-SHA256 validation → Redis SETNX dedup → EventBus publish.
      Always returns 200 (Meta retries on non-200, causing duplicate delivery).
      Returns 401 on signature failure — fail-fast, not retried by Meta for
      persistent auth errors.

Design notes
────────────
Mirrors the Telegram handler pattern (validate → dedup → publish) with two
adaptations required by Instagram's platform constraints:

1. No org_id in the URL.  Meta allows only one webhook URL per app, so all
   tenants share /webhooks/instagram.  org_id resolution is deferred to the
   inbox consumer: platform_account_id (entry.id = the Instagram business/page
   ID stored in connected_accounts.platform_user_id) is included in every
   event payload so the consumer can look it up with a single DB SELECT.

2. Two event shapes.  Instagram sends DMs in entry[].messaging[] and post
   comments in entry[].changes[].  Both are normalised and published to the
   same TOPIC_INBOX_MESSAGE_RECEIVED stream with message_type=dm|comment.

Resilience rules (same as meta.py / telegram.py):
  - Bad signature        → 401 (reject immediately, do not consume).
  - Redis unavailable    → log warning, drop event, return 200.
  - EventBus publish failure → log error, return 200 (dedup key already set,
                               so loss is acceptable and won't double-process
                               if Meta retries).
  - All other errors     → caught, logged, return 200.
"""

from __future__ import annotations

import hmac as _hmac
import json
import logging
from datetime import UTC, datetime

import redis.asyncio as aioredis
from fastapi import APIRouter, Request, Response
from sqlalchemy import text as _text

from services.social_webhook.validators.dedup import is_duplicate
from services.social_webhook.validators.hmac import validate_signature
from shared.core.eventbus.schemas import TOPIC_INBOX_MESSAGE_RECEIVED, PycoreEvent
from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
from shared.observability.tracing import inject_trace_context

logger = logging.getLogger(__name__)

router = APIRouter(tags=["webhooks"])


# ── GET — hub.challenge verification ─────────────────────────────────────────


@router.get("/instagram")
async def instagram_webhook_verify(request: Request) -> Response:
    """Respond to Meta's webhook verification handshake.

    Meta sends GET ?hub.mode=subscribe&hub.verify_token=...&hub.challenge=...
    when the webhook URL is first registered or updated.  We echo hub.challenge
    as plain text on success; 403 on token mismatch.
    """
    mode = request.query_params.get("hub.mode")
    token = request.query_params.get("hub.verify_token")
    challenge = request.query_params.get("hub.challenge", "")

    expected: str = getattr(request.app.state, "meta_webhook_verify_token", "")

    if (
        mode == "subscribe"
        and expected
        and token is not None
        and _hmac.compare_digest(token, expected)
    ):
        logger.info("instagram_webhook: verification challenge accepted")
        return Response(content=challenge, media_type="text/plain")

    logger.warning("instagram_webhook: verification failed mode=%s", mode)
    return Response(status_code=403)


# ── POST — event delivery ─────────────────────────────────────────────────────


@router.post("/instagram", status_code=200)
async def receive_instagram_webhook(request: Request) -> Response:
    """Receive and process an Instagram webhook POST.

    Returns 401 on invalid signature.  Returns 200 for every other outcome,
    including parse errors and Redis failures, to prevent Meta retry storms.
    """
    raw_body = await request.body()

    # ── 1. HMAC validation ────────────────────────────────────────────────────
    signature_header = request.headers.get("X-Hub-Signature-256", "")
    secret: str = getattr(request.app.state, "instagram_app_secret", "")

    if not validate_signature(raw_body, signature_header, secret):
        logger.warning("instagram_webhook: invalid HMAC signature")
        WEBHOOK_EVENTS_TOTAL.labels(platform="instagram", status="invalid_signature").inc()
        return Response(status_code=401)

    # ── 2. Parse body ─────────────────────────────────────────────────────────
    try:
        body: dict = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError):
        logger.warning("instagram_webhook: invalid JSON body")
        return Response(status_code=200)

    entries: list[dict] = body.get("entry", [])
    if not entries:
        return Response(status_code=200)

    redis_client = request.app.state.redis
    event_bus = request.app.state.event_bus
    db_factory = getattr(request.app.state, "db_factory", None)

    # ── 3. Process each entry ─────────────────────────────────────────────────
    for entry in entries:
        entry_id = str(entry.get("id", ""))

        # Resolve org_id once per entry (entry_id = Instagram Business Account ID)
        org_id = ""
        if db_factory:
            org_id = await _resolve_org_id(db_factory, entry_id) or ""
        if not org_id:
            logger.warning(
                "instagram_webhook: no connected_account for entry_id=%s — dropping entry",
                entry_id,
            )
            continue

        # DMs — entry[].messaging[]
        for msg_event in entry.get("messaging", []):
            msg = msg_event.get("message", {})
            mid = msg.get("mid", "")
            text = msg.get("text", "")
            if not mid or not text or msg.get("is_echo", False):
                continue

            sender_id = str(msg_event.get("sender", {}).get("id", ""))
            recipient_id = str(msg_event.get("recipient", {}).get("id", ""))
            thread_id = f"{sender_id}_{recipient_id}" if recipient_id else sender_id
            ts = msg_event.get("timestamp") or 0
            received_at = datetime.fromtimestamp(ts / 1000, tz=UTC).isoformat()

            await _dispatch(
                redis_client=redis_client,
                event_bus=event_bus,
                entry_id=entry_id,
                org_id=org_id,
                message_id=mid,
                sender_id=sender_id,
                sender_name=msg_event.get("sender", {}).get("name"),
                thread_id=thread_id,
                content=text,
                message_type="dm",
                received_at=received_at,
            )

        # Comments — entry[].changes[]
        for change in entry.get("changes", []):
            field = change.get("field", "")
            if field not in ("comments", "feed"):
                continue
            val = change.get("value", {})
            if field == "feed" and (
                val.get("item") != "comment" or val.get("verb", "add") != "add"
            ):
                continue

            comment_id: str = val.get("id") or val.get("comment_id", "")
            text = val.get("message", "") or val.get("text", "")
            from_obj = val.get("from", {})
            sender_id = str(from_obj.get("id", ""))
            sender_name = from_obj.get("username") or from_obj.get("name")
            if not comment_id or not text:
                continue
            if sender_id == entry_id:
                continue  # echo: sender is the page itself

            await _dispatch(
                redis_client=redis_client,
                event_bus=event_bus,
                entry_id=entry_id,
                org_id=org_id,
                message_id=comment_id,
                sender_id=sender_id,
                sender_name=sender_name,
                thread_id=val.get("post_id", comment_id),
                content=text,
                message_type="comment",
                received_at=datetime.now(UTC).isoformat(),
            )

    return Response(status_code=200)


# ── Internal helpers ──────────────────────────────────────────────────────────


async def _resolve_org_id(db_factory, platform_user_id: str) -> str | None:
    """Look up org_id for an Instagram connected account by platform_user_id.

    Meta delivers entry.id in one of two ID namespaces depending on how the
    account's messaging was authorized (see migration 024): the Instagram
    Login ID (stored as platform_user_id) or the Facebook-Page-linked
    Business Account ID (stored as platform_business_id). Match on either so
    routing works regardless of which one this deployment's webhook uses.
    """
    try:
        async with db_factory() as session:
            row = (await session.execute(
                _text(
                    "SELECT org_id FROM connected_accounts "
                    "WHERE (platform_user_id = :pid OR platform_business_id = :pid) "
                    "AND platform = 'instagram' AND is_active = TRUE LIMIT 1"
                ),
                {"pid": platform_user_id},
            )).fetchone()
        return str(row[0]) if row else None
    except Exception as exc:
        logger.warning(
            "instagram_webhook: org_id_resolve_failed platform_user_id=%s error=%s",
            platform_user_id, type(exc).__name__,
        )
        return None


async def _dispatch(
    *,
    redis_client: aioredis.Redis,
    event_bus,
    entry_id: str,
    org_id: str,
    message_id: str,
    sender_id: str,
    sender_name: str | None,
    thread_id: str,
    content: str,
    message_type: str,
    received_at: str,
) -> None:
    """Dedup-check a single Instagram event then publish it to the EventBus."""
    # ── Dedup (Redis SETNX, 24-hour TTL) ─────────────────────────────────────
    try:
        duplicate = await is_duplicate(redis_client, "instagram", message_id)
    except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
        logger.warning(
            "instagram_webhook: redis unavailable message_id=%s error=%s",
            message_id,
            type(exc).__name__,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform="instagram", status="redis_error").inc()
        return

    if duplicate:
        logger.info("instagram_webhook: duplicate message_id=%s", message_id)
        WEBHOOK_EVENTS_TOTAL.labels(platform="instagram", status="duplicate").inc()
        return

    # ── Publish to EventBus ───────────────────────────────────────────────────
    event = PycoreEvent(
        event_type=TOPIC_INBOX_MESSAGE_RECEIVED,
        org_id=org_id,
        payload={
            "org_id": org_id,
            "platform": "instagram",
            "platform_account_id": entry_id,
            "message_id": message_id,
            "sender_platform_id": sender_id,
            "sender_name": sender_name,
            "thread_id": thread_id,
            "content": content,
            "message_type": message_type,
            "received_at": received_at,
            "_trace": inject_trace_context({}),
        },
    )

    try:
        await event_bus.publish(
            TOPIC_INBOX_MESSAGE_RECEIVED,
            event,
            partition_key=entry_id,
        )
    except Exception as exc:
        logger.error(
            "instagram_webhook: event_bus publish failed message_id=%s error=%s",
            message_id,
            type(exc).__name__,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform="instagram", status="publish_failed").inc()
        return

    WEBHOOK_EVENTS_TOTAL.labels(platform="instagram", status="received").inc()
    logger.info(
        "instagram_webhook: processed message_id=%s sender=%s type=%s",
        message_id,
        sender_id,
        message_type,
    )
