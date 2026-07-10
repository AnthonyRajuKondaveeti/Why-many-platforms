"""linkedin.py — POST /webhooks/linkedin

Handles LinkedIn event subscription webhooks (Marketing API partners only).

LinkedIn sends comment and reaction events for company pages when the app
has been granted the Marketing API partner access. Personal member posts
do not generate webhook events — use fetch_comments() polling instead.

Happy path per event:
  1. Read raw body bytes (HMAC requires raw bytes).
  2. Validate HMAC-SHA256 via X-LI-Signature header → 403 on failure.
  3. Parse JSON → iterate events[].
  4. For comment events: dedup → publish to EventBus → counter.
  5. Return HTTP 200.

Resilience rules:
  - Never return 5xx. All exceptions are caught and logged.
  - If Redis is unavailable, fall back to webhook_buffer and return 200.

Signature format:
  X-LI-Signature: sha256={base64(HMAC-SHA256(client_secret, raw_body))}
  Note: base64-encoded digest, not hex (differs from Meta platforms).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging
from datetime import UTC, datetime

from fastapi import APIRouter, Request, Response
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from services.social_webhook.validators.dedup import is_duplicate
from shared.core.eventbus.schemas import TOPIC_INBOX_MESSAGE_RECEIVED, PycoreEvent
from shared.observability.metrics import WEBHOOK_EVENTS_TOTAL
from shared.observability.tracing import inject_trace_context

logger = logging.getLogger(__name__)

router = APIRouter(tags=["webhooks"])

_PLATFORM = "linkedin"


# ── Signature validation ──────────────────────────────────────────────────────

def _validate_li_signature(payload: bytes, header: str, secret: str) -> bool:
    """Validate X-LI-Signature: sha256={base64_hmac}.

    LinkedIn uses base64-encoded HMAC-SHA256, not hex.
    Returns True if valid, False otherwise.
    """
    if not header or not secret:
        return False
    b64_sig = header.removeprefix("sha256=")
    expected_digest = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()
    expected_b64 = base64.b64encode(expected_digest).decode()
    return hmac.compare_digest(expected_b64, b64_sig)


# ── Org resolution ────────────────────────────────────────────────────────────

async def _resolve_org_id(
    session: AsyncSession | None,
    platform_user_id: str,
) -> str | None:
    if session is None:
        return None
    try:
        result = await session.execute(
            text(
                "SELECT org_id FROM connected_accounts "
                "WHERE platform = 'linkedin' AND platform_user_id = :pid "
                "AND is_active = true LIMIT 1"
            ),
            {"pid": platform_user_id},
        )
        row = result.fetchone()
        if row:
            return str(row[0])
    except Exception as exc:
        logger.warning("linkedin_webhook: org_id lookup failed error=%s", type(exc).__name__)
    return None


# ── Main endpoint ─────────────────────────────────────────────────────────────

@router.get("/linkedin", status_code=200)
async def verify_linkedin_webhook(request: Request) -> Response:
    """Respond to LinkedIn webhook URL verification challenge.

    LinkedIn sends GET ?challengeCode=<token> and expects JSON back:
      {"challengeCode": "<token>"}
    """
    challenge = request.query_params.get("challengeCode", "")
    import json as _json  # noqa: PLC0415
    return Response(
        content=_json.dumps({"challengeCode": challenge}),
        media_type="application/json",
        status_code=200,
    )


@router.post("/linkedin", status_code=200)
async def receive_linkedin_webhook(request: Request) -> Response:
    """Receive and process a LinkedIn event subscription webhook POST.

    Always returns HTTP 200 — LinkedIn retries on non-200 responses.
    """
    raw_body: bytes = await request.body()

    content_type = request.headers.get("content-type", "").split(";")[0].strip()
    if content_type and content_type != "application/json":
        logger.warning("linkedin_webhook: unexpected content-type=%s", content_type)
        WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="invalid_content_type").inc()
        return Response(status_code=200)

    try:
        body_json: dict = json.loads(raw_body)
    except (json.JSONDecodeError, ValueError):
        logger.warning("linkedin_webhook: invalid JSON body")
        WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="invalid_json").inc()
        return Response(status_code=200)

    # ── HMAC validation ───────────────────────────────────────────────────────
    signature_header = request.headers.get("X-LI-Signature", "")
    secret: str = getattr(request.app.state, "linkedin_webhook_secret", "")

    if secret and not _validate_li_signature(raw_body, signature_header, secret):
        logger.warning("linkedin_webhook: invalid HMAC signature")
        WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="invalid_signature").inc()
        return Response(status_code=403)

    # ── Process events ────────────────────────────────────────────────────────
    events: list[dict] = body_json.get("events", [])
    if not events:
        return Response(status_code=200)

    redis_client = request.app.state.redis
    event_bus = request.app.state.event_bus

    # Lazily create DB session only if needed for org resolution.
    _session: AsyncSession | None = None
    try:
        from services.social_webhook.routers.meta import (  # noqa: PLC0415
            _get_fallback_session_factory,
        )
        db_url: str = request.app.state.settings.database_url
        factory = _get_fallback_session_factory(db_url)
        _session_ctx = factory()
        _session = await _session_ctx.__aenter__()
    except Exception:
        _session = None

    try:
        for event in events:
            event_type: str = event.get("eventType", "")

            # Only handle comment events for now.
            if "COMMENT" not in event_type.upper():
                continue

            payload_data: dict = event.get("payload", {})

            # Extract comment actor (person URN → ID suffix)
            actor_urn: str = payload_data.get("actor", "")
            sender_id = actor_urn.split(":")[-1] if actor_urn else "unknown"

            # The object URN is the post the comment is on.
            object_urn: str = payload_data.get("object", "")
            message_id: str = payload_data.get("commentUrn", "") or str(event.get("id", ""))
            content: str = payload_data.get("message", {}).get("text", "") if isinstance(payload_data.get("message"), dict) else ""

            if not message_id:
                continue

            # Org resolution: use the post author's person ID stored in connected_accounts.
            # For company page webhooks, object_urn may be an organization URN.
            org_author_id = object_urn.split(":")[-1] if object_urn else ""
            org_id = await _resolve_org_id(_session, org_author_id)
            if org_id is None:
                logger.warning(
                    "linkedin_webhook: no org for actor=%s object=%s — skipping",
                    actor_urn, object_urn,
                )
                WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="org_not_found").inc()
                continue

            await _handle_event(
                org_id=org_id,
                sender_id=sender_id,
                message_id=message_id,
                thread_id=object_urn,
                content=content,
                redis_client=redis_client,
                event_bus=event_bus,
                raw_payload=body_json,
                session=_session,
            )
    finally:
        if _session is not None:
            try:
                await _session_ctx.__aexit__(None, None, None)
            except Exception:
                pass

    return Response(status_code=200)


async def _handle_event(
    *,
    org_id: str,
    sender_id: str,
    message_id: str,
    thread_id: str,
    content: str,
    redis_client,
    event_bus,
    raw_payload: dict,
    session: AsyncSession | None,
) -> None:
    """Process a single LinkedIn comment event: dedup → publish → counter."""
    import redis.asyncio as aioredis  # noqa: PLC0415

    try:
        duplicate = await is_duplicate(redis_client, _PLATFORM, message_id)
    except (aioredis.ConnectionError, aioredis.TimeoutError, OSError) as exc:
        logger.warning(
            "linkedin_webhook: redis unavailable, buffering event error=%s",
            type(exc).__name__,
        )
        if session is not None:
            try:
                # Store the already-extracted per-comment fields, matching
                # the live-path EventBus payload shape below — NOT
                # raw_payload (the full multi-event webhook body). The
                # recovery worker's _REQUIRED_KEYS check
                # (workers/tasks/webhook_recovery.py:230) requires top-level
                # message_id/sender_platform_id/thread_id/content; the raw
                # LinkedIn body has none of these at its top level (they're
                # nested under events[]/payload), so rows written that way
                # were discarded as "legacy" and never delivered
                # (docs/audit/2026-Q3-audit.md, Flow 6, issue #6).
                normalized_payload = {
                    "org_id": org_id,
                    "platform": _PLATFORM,
                    "message_id": message_id,
                    "sender_platform_id": sender_id,
                    "sender_name": None,
                    "thread_id": thread_id,
                    "content": content,
                    "message_type": "comment",
                    "received_at": datetime.now(UTC).isoformat(),
                }
                await session.execute(
                    text(
                        "INSERT INTO webhook_buffer (org_id, platform, raw_payload) "
                        "VALUES (CAST(:org_id AS uuid), :platform, CAST(:payload AS jsonb))"
                    ),
                    {
                        "org_id": org_id,
                        "platform": _PLATFORM,
                        "payload": json.dumps(normalized_payload),
                    },
                )
                await session.commit()
            except Exception as buf_exc:
                logger.error(
                    "linkedin_webhook: buffer write failed error=%s",
                    type(buf_exc).__name__,
                )
        return

    if duplicate:
        logger.info("linkedin_webhook: duplicate message_id=%s", message_id)
        WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="duplicate").inc()
        return

    event = PycoreEvent(
        event_type=TOPIC_INBOX_MESSAGE_RECEIVED,
        org_id=org_id,
        payload={
            "org_id": org_id,
            "platform": _PLATFORM,
            "message_id": message_id,
            "sender_platform_id": sender_id,
            "sender_name": None,
            "thread_id": thread_id,
            "content": content,
            "message_type": "comment",
            "received_at": datetime.now(UTC).isoformat(),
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
            "linkedin_webhook: event_bus publish failed message_id=%s error=%s",
            message_id, type(exc).__name__,
        )
        WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="publish_failed").inc()
        return

    WEBHOOK_EVENTS_TOTAL.labels(platform=_PLATFORM, status="received").inc()
    logger.info(
        "linkedin_webhook: processed message_id=%s org_id=%s",
        message_id, org_id,
    )
