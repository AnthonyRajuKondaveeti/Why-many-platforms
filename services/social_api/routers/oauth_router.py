"""oauth_router — OAuth callback endpoints.

Endpoints
─────────
  GET /oauth/callback/instagram   Instagram OAuth callback (no JWT required).
                                  Called by Instagram's redirect after user grants permission.
                                  Validates state, exchanges code, encrypts tokens, upserts
                                  ConnectedAccount, then returns HTML that closes the popup.

  GET /oauth/verify               Instagram webhook verification (hub.challenge handshake).
  POST /oauth/webhook/instagram   Instagram webhook event delivery.

Auth model
──────────
The callback endpoint MUST NOT have a JWT dependency — it is the target of a browser
redirect from Instagram and carries no Bearer token. Instead, it validates:
  1. ``state`` param matches a Redis key (CSRF protection)
  2. ``code_verifier`` extracted from Redis to complete PKCE

The webhook endpoints use HMAC-SHA256 validation (not JWT).

Security notes
──────────────
• Redis state is consumed with GETDEL (one-time use, prevents replay).
• On any error, the popup HTML page shows an error message and closes.
• The callback never redirects back to the frontend with tokens in the URL.
• Tokens are encrypted before writing to the database.
"""

from __future__ import annotations

import asyncio
import hmac
import html
import json
import logging
import os
import uuid
from datetime import UTC, datetime
from typing import Any

from celery import Celery
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from sqlalchemy.dialects.postgresql import insert as pg_insert

from shared.config.secrets import get_secret_provider
from shared.connectors.facebook import FacebookConnector
from shared.connectors.instagram import InstagramConnector
from shared.connectors.linkedin import LinkedInConnector
from shared.connectors.x import XConnector
from shared.connectors.youtube import YoutubeConnector
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session
from shared.eventbus.schemas import TOPIC_ACCOUNT_CONNECTED, TOPIC_INBOX_NEW_MESSAGE, PycoreEvent
from shared.security.token_encryption import decrypt_token, encrypt_token

# Minimal Celery client — only dispatches tasks, does not import workers package.
_celery_sender = Celery(
    broker=os.environ.get("CELERY_BROKER_URL", "redis://redis:6379/2"),
)

logger = logging.getLogger(__name__)

router = APIRouter(tags=["oauth"])

# ── Popup HTML helpers ─────────────────────────────────────────────────────────

def _popup_success(platform: str) -> str:
    """Minimal HTML that posts a success message to the opener and closes."""
    js_platform = json.dumps(platform)
    return f"""<!DOCTYPE html>
<html>
<head><title>Connected</title></head>
<body>
<script>
  if (window.opener) {{
    window.opener.postMessage(
      {{ type: 'oauth_callback', success: true, platform: {js_platform} }},
      window.location.origin
    );
  }}
  window.close();
</script>
<p>Connected successfully. This window will close automatically.</p>
</body>
</html>"""


def _popup_success_with_pages(platform: str, pages: list[dict]) -> str:
    """Success popup that also reports connected org pages back to the opener."""
    js_platform = json.dumps(platform)
    js_pages = json.dumps(pages)
    return f"""<!DOCTYPE html>
<html>
<head><title>Connected</title></head>
<body>
<script>
  if (window.opener) {{
    window.opener.postMessage(
      {{ type: 'oauth_callback', success: true, platform: {js_platform}, pages: {js_pages} }},
      window.location.origin
    );
  }}
  window.close();
</script>
<p>Connected successfully. This window will close automatically.</p>
</body>
</html>"""


def _popup_error(message: str) -> str:
    """Minimal HTML that posts an error to the opener and closes."""
    html_msg = html.escape(message)
    js_msg = json.dumps(message)  # JSON-encodes all chars that break JS string literals
    return f"""<!DOCTYPE html>
<html>
<head><title>Connection failed</title></head>
<body>
<script>
  if (window.opener) {{
    window.opener.postMessage(
      {{ type: 'oauth_callback', success: false, error: {js_msg} }},
      window.location.origin
    );
  }}
  window.close();
</script>
<p>Connection failed: {html_msg}. This window will close automatically.</p>
</body>
</html>"""


# ── Instagram sender name resolver (background task) ─────────────────────────

async def _lookup_org_id(platform: str, platform_user_id: str) -> str | None:
    """Cross-tenant org_id lookup for webhook event routing.

    Tries SET LOCAL ROLE pycore_webhook (production infra role with BYPASSRLS)
    first. Falls back to a direct query when the role does not exist — this
    works in dev/CI where DATABASE_URL uses a PostgreSQL superuser that
    naturally bypasses FORCE ROW LEVEL SECURITY.
    """
    from sqlalchemy import text as _text  # noqa: PLC0415

    async with get_async_session() as s:
        try:
            await s.execute(_text("SET LOCAL ROLE pycore_webhook"))
            result = await s.execute(
                _text(
                    "SELECT org_id FROM connected_accounts "
                    "WHERE platform_user_id = :uid AND platform = :p LIMIT 1"
                ),
                {"uid": platform_user_id, "p": platform},
            )
            row = result.fetchone()
            if row:
                await s.execute(_text("RESET ROLE"))
            return str(row[0]) if row else None
        except Exception:
            await s.rollback()

    # Role unavailable (dev): direct query — works when DATABASE_URL user is a
    # PostgreSQL superuser, which bypasses FORCE ROW LEVEL SECURITY implicitly.
    async with get_async_session() as s:
        result = await s.execute(
            _text(
                "SELECT org_id FROM connected_accounts "
                "WHERE platform_user_id = :uid AND platform = :p LIMIT 1"
            ),
            {"uid": platform_user_id, "p": platform},
        )
        row = result.fetchone()
        return str(row[0]) if row else None


async def _resolve_ig_sender_name(
    msg_id: str, sender_id: str, business_id: str, org_id: str
) -> None:
    """Best-effort: fetch sender display name from Graph API and update the row."""
    import httpx as _httpx  # noqa: PLC0415
    from sqlalchemy import text as _text  # noqa: PLC0415
    try:
        secret_provider = get_secret_provider()
        async with get_async_session() as session:
            # Scope the lookup to the known org — prevents cross-tenant token access
            # when multiple orgs share the same platform_user_id.
            await set_rls_context(session, org_id)
            row = (await session.execute(
                _text(
                    "SELECT access_token_enc FROM connected_accounts "
                    "WHERE platform_user_id = :uid AND platform = 'instagram' "
                    "AND org_id = :org_id::uuid"
                ),
                {"uid": business_id, "org_id": org_id},
            )).fetchone()
            if not row:
                return
            access_token = await decrypt_token(bytes(row[0]), secret_provider)

        async with _httpx.AsyncClient(timeout=5) as client:
            resp = await client.get(
                f"https://graph.instagram.com/v20.0/{sender_id}",
                params={"fields": "name", "access_token": access_token},
            )
        if resp.status_code != 200:
            return
        name = resp.json().get("name")
        if not name:
            return

        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                _text(
                    "UPDATE inbox_messages SET sender_name = :name "
                    "WHERE platform_message_id = :mid AND org_id = :org_id::uuid"
                ),
                {"name": name, "mid": msg_id, "org_id": org_id},
            )
        logger.info("instagram webhook: resolved sender name sender_id=%s name=%s", sender_id, name)
    except Exception as exc:
        logger.warning("instagram webhook: name resolution failed sender_id=%s error=%s", sender_id, type(exc).__name__)


# ── GET /oauth/callback/instagram ─────────────────────────────────────────────

@router.get(
    "/oauth/callback/instagram",
    response_class=HTMLResponse,
    include_in_schema=False,  # Internal callback — not in public API docs
)
async def instagram_oauth_callback(
    request: Request,
    code: str = Query(..., description="Authorization code from Instagram"),
    state: str = Query(..., description="CSRF/PKCE state token"),
    error: str | None = Query(None),
    error_description: str | None = Query(None),
) -> HTMLResponse:
    """Handle Instagram OAuth callback.

    Flow:
      1. If Instagram returned an error, show error popup.
      2. Validate state against Redis (GETDEL — one-time use).
      3. Extract code_verifier, org_id, user_id from Redis value.
      4. Exchange code via InstagramConnector (PKCE).
      5. Encrypt access + refresh tokens.
      6. Upsert ConnectedAccount (ON CONFLICT DO UPDATE).
      7. Publish TOPIC_ACCOUNT_CONNECTED event.
      8. Return success HTML that closes the popup.
    """
    # Step 1 — Instagram-returned error
    if error:
        logger.warning("instagram callback: oauth error=%s desc=%s", error, error_description)
        return HTMLResponse(
            _popup_error(error_description or error),
            status_code=200,
        )

    redis = request.app.state.redis
    settings = request.app.state.settings

    # Step 2 — Validate and consume state (GETDEL = atomic read+delete)
    state_key = f"oauth:state:{state}"
    raw_state = await redis.getdel(state_key)

    if raw_state is None:
        logger.warning("instagram callback: state not found or expired state=%s", state)
        return HTMLResponse(_popup_error("Session expired. Please try again."), status_code=200)

    # Step 3 — Parse state payload
    try:
        state_str = raw_state.decode() if isinstance(raw_state, bytes) else raw_state
        code_verifier, org_id_str, user_id_str = state_str.split(":", 2)
        org_id = uuid.UUID(org_id_str)
    except (ValueError, AttributeError) as exc:
        logger.error("instagram callback: malformed state payload: %s", type(exc).__name__)
        return HTMLResponse(
            _popup_error("Invalid session state. Please try again."), status_code=200
        )

    # Step 4 — Exchange code for tokens
    secret_provider = get_secret_provider()
    redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/instagram"

    connector = InstagramConnector(
        client_id=settings.instagram_client_id,
        secret_provider=secret_provider,
    )
    result = await connector.exchange_code(
        code=code,
        redirect_uri=redirect_uri,
        code_verifier=code_verifier,
    )

    if not result.success:
        logger.warning(
            "instagram callback: token exchange failed code=%s error=%s",
            result.error_code, result.error_message,
        )
        return HTMLResponse(
            _popup_error("Could not connect your Instagram account. Please try again."),
            status_code=200,
        )

    token_pair = result.data
    assert token_pair is not None

    # Step 5 — Encrypt tokens before writing to database
    access_token_enc = await encrypt_token(token_pair.access_token, secret_provider)
    # Instagram long-lived tokens do not issue a separate refresh token —
    # the access token itself is refreshed. Store a placeholder byte if None.
    refresh_token_enc = (
        await encrypt_token(token_pair.refresh_token, secret_provider)
        if token_pair.refresh_token
        else await encrypt_token("__no_refresh_token__", secret_provider)
    )

    # Step 6 — Upsert ConnectedAccount
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            stmt = (
                pg_insert(ConnectedAccount)
                .values(
                    org_id=org_id,
                    user_id=uuid.UUID(user_id_str),
                    platform="instagram",
                    platform_user_id=token_pair.platform_user_id,
                    platform_username=token_pair.platform_username,
                    access_token_enc=access_token_enc,
                    refresh_token_enc=refresh_token_enc,
                    expires_at=token_pair.expires_at,
                    scopes=token_pair.scopes,
                    is_active=True,
                )
                .on_conflict_do_update(
                    index_elements=["org_id", "platform", "platform_user_id"],
                    set_={
                        "access_token_enc": access_token_enc,
                        "refresh_token_enc": refresh_token_enc,
                        "expires_at": token_pair.expires_at,
                        "scopes": token_pair.scopes,
                        "is_active": True,
                        "platform_username": token_pair.platform_username,
                    },
                )
                .returning(ConnectedAccount.id)
            )
            row = await session.execute(stmt)
            account_id = row.scalar_one()
            await session.commit()
    except Exception as exc:
        logger.error(
            "instagram callback: db upsert failed org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        return HTMLResponse(
            _popup_error("Failed to save account. Please try again."), status_code=200
        )

    # Step 7 — Publish account connected event
    try:
        event_bus = request.app.state.event_bus
        await event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "instagram",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": user_id_str,
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        # Non-fatal — account is already saved
        logger.error(
            "instagram callback: event publish failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    logger.info(
        "instagram callback: account connected org_id=%s account_id=%s platform_user_id=%s",
        org_id, account_id, token_pair.platform_user_id,
    )

    # Step 8 — Subscribe Instagram account to webhook events
    # Without this call Meta will never deliver DMs to our webhook URL.
    try:
        import httpx as _httpx  # noqa: PLC0415
        async with _httpx.AsyncClient(timeout=10) as _client:
            sub_resp = await _client.post(
                f"https://graph.instagram.com/v20.0/{token_pair.platform_user_id}/subscribed_apps",
                params={
                    "subscribed_fields": "messages,comments",
                    "access_token": token_pair.access_token,
                },
            )
        if sub_resp.status_code == 200 and sub_resp.json().get("success"):
            logger.info(
                "instagram callback: webhook subscription OK account_id=%s", account_id
            )
        else:
            logger.warning(
                "instagram callback: webhook subscription unexpected response "
                "account_id=%s status=%s",
                account_id, sub_resp.status_code,
            )
    except Exception as exc:
        logger.error(
            "instagram callback: webhook subscription failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    # Step 9 — Return success popup HTML
    return HTMLResponse(_popup_success("instagram"), status_code=200)


# ── GET /oauth/verify (Instagram webhook handshake) ────────────────────────────

@router.get("/oauth/webhook/instagram", include_in_schema=False)
async def instagram_webhook_verify(
    request: Request,
    hub_mode: str = Query(..., alias="hub.mode"),
    hub_challenge: str = Query(..., alias="hub.challenge"),
    hub_verify_token: str = Query(..., alias="hub.verify_token"),
) -> int:
    """Respond to Instagram's webhook verification handshake.

    Instagram sends a GET with hub.mode=subscribe and a verify_token that
    matches the value configured in the app dashboard. Return hub.challenge
    as a plain integer to confirm subscription.
    """
    settings = request.app.state.settings
    expected_token = getattr(settings, "instagram_webhook_verify_token", "")

    if hub_mode != "subscribe" or not hmac.compare_digest(hub_verify_token, expected_token):
        logger.warning("instagram webhook: verification failed mode=%s", hub_mode)
        raise HTTPException(status_code=403, detail="Webhook verification failed")

    return int(hub_challenge)


# ── POST /oauth/webhook/instagram (event delivery) ────────────────────────────

@router.post("/oauth/webhook/instagram", status_code=200, include_in_schema=False)
async def instagram_webhook_event(request: Request) -> dict[str, Any]:
    """Receive Instagram webhook event delivery.

    Validates X-Hub-Signature-256 before processing. Always returns 200
    immediately (Instagram requires a fast response or will retry).
    Actual processing is handed off to a Celery task.
    """
    body = await request.body()
    signature = request.headers.get("X-Hub-Signature-256", "")

    settings = request.app.state.settings
    secret_provider = get_secret_provider()

    connector = InstagramConnector(
        client_id=settings.instagram_client_id,
        secret_provider=secret_provider,
    )
    validation = await connector.validate_webhook(body, signature)

    if not validation.success or not (validation.data and validation.data.valid):
        logger.warning("instagram webhook: invalid signature — request rejected")
        raise HTTPException(status_code=401, detail="Invalid webhook signature")

    # Parse and persist Instagram webhook events
    import json as _json
    try:
        payload = _json.loads(body)
    except Exception:
        return {"status": "accepted"}

    import uuid as _uuid
    from sqlalchemy import text as _text

    entries = payload.get("entry", [])
    for entry in entries:
        # DMs — field: messaging
        for event in entry.get("messaging", []):
            msg = event.get("message", {})
            msg_id = msg.get("mid")
            text = msg.get("text", "")
            sender_id = event.get("sender", {}).get("id", "")
            business_id = entry.get("id", "")
            if not msg_id or not text:
                continue
            new_row = None
            org_id = await _lookup_org_id("instagram", business_id)
            if not org_id:
                logger.warning("instagram webhook: no account for entry id=%s", business_id)
                continue
            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                # Echo check: skip if sender is one of our own connected accounts
                # (matched by platform_user_id OR platform_username to handle the
                # FB Page ID ≠ IGSID mismatch that causes comment echoes).
                _echo = (await session.execute(
                    _text(
                        "SELECT 1 FROM connected_accounts "
                        "WHERE org_id = CAST(:oid AS UUID) "
                        "  AND (platform_user_id = :sid OR platform_username = :sname) "
                        "LIMIT 1"
                    ),
                    {"oid": org_id, "sid": sender_id, "sname": sender_id},
                )).fetchone()
                if _echo:
                    continue
                # Use previously resolved display name if available.
                name_row = (await session.execute(
                    _text("""
                        SELECT sender_name FROM inbox_messages
                        WHERE sender_platform_id = :sid
                          AND org_id = CAST(:org_id AS UUID)
                          AND sender_name != :sid
                          AND sender_name != 'You'
                          AND (metadata IS NULL OR (metadata->>'direction') != 'outbound')
                        ORDER BY created_at DESC LIMIT 1
                    """),
                    {"sid": sender_id, "org_id": org_id},
                )).fetchone()
                resolved_name = name_row[0] if name_row else sender_id
                # Upsert conversation row, then insert the message linked to it.
                conv_row = (await session.execute(
                    _text("""
                        INSERT INTO conversations
                          (id, org_id, platform, contact_platform_id, contact_name,
                           last_message_at, last_message_body, last_message_direction, unread_count)
                        VALUES
                          (gen_random_uuid(), CAST(:oid AS UUID), 'instagram', :sid, :sname,
                           now(), :body, 'inbound', 1)
                        ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
                          contact_name            = COALESCE(EXCLUDED.contact_name,
                                                             conversations.contact_name),
                          last_message_at         = EXCLUDED.last_message_at,
                          last_message_body       = EXCLUDED.last_message_body,
                          last_message_direction  = 'inbound',
                          unread_count            = conversations.unread_count + 1,
                          updated_at              = now()
                        RETURNING id
                    """),
                    {"oid": org_id, "sid": sender_id, "sname": resolved_name,
                     "body": text[:500]},
                )).fetchone()
                conv_id = str(conv_row[0]) if conv_row else None
                insert_result = await session.execute(
                    _text("""
                        INSERT INTO inbox_messages
                          (org_id, platform, message_type, status, platform_message_id,
                           sender_platform_id, sender_name, body, conversation_id)
                        VALUES
                          (:org_id, 'instagram', 'dm', 'unread', :mid,
                           :sender_id, :sender_name, :body,
                           CAST(:conv_id AS UUID))
                        ON CONFLICT DO NOTHING
                        RETURNING id, created_at
                    """),
                    {"org_id": org_id, "mid": msg_id, "sender_id": sender_id,
                     "sender_name": resolved_name, "body": text,
                     "conv_id": conv_id},
                )
                new_row = insert_result.fetchone()
                await session.commit()
            if new_row is not None:
                db_id = str(new_row[0])
                created_at_iso = new_row[1].isoformat()
                # Only start resolver for first-ever message from this sender
                if resolved_name == sender_id:
                    asyncio.create_task(_resolve_ig_sender_name(msg_id, sender_id, business_id, org_id))
                # Push to ws-server for real-time inbox update
                try:
                    await request.app.state.event_bus.publish(
                        TOPIC_INBOX_NEW_MESSAGE,
                        PycoreEvent(
                            event_type=TOPIC_INBOX_NEW_MESSAGE,
                            org_id=org_id,
                            payload={
                                "id": db_id,
                                "platform": "instagram",
                                "platform_message_id": msg_id,
                                "sender_name": resolved_name,
                                "sender_platform_id": sender_id,
                                "body": text,
                                "status": "unread",
                                "created_at": created_at_iso,
                                "metadata": None,
                            },
                        ),
                        partition_key="ws-fanout",
                    )
                except Exception as exc:
                    logger.warning("instagram webhook: ws publish failed msg_id=%s error=%s", msg_id, type(exc).__name__)
                # Dispatch AI scoring + suggestion
                try:
                    _celery_sender.send_task(
                        "workers.tasks.ai.score_and_suggest_task",
                        kwargs={"org_id": org_id, "message_id": db_id},
                        queue="ai_queue",
                    )
                except Exception as exc:
                    logger.warning("instagram webhook: ai dispatch failed msg_id=%s error=%s", msg_id, type(exc).__name__)

        # Post comments — field: changes
        for change in entry.get("changes", []):
            change_field = change.get("field", "")
            if change_field not in ("comments", "feed"):
                continue
            val = change.get("value", {})
            # For "feed" events (post publish, reactions, story activity, etc.)
            # only process actual new comments to avoid spurious inbox threads.
            if change_field == "feed" and (
                val.get("item") != "comment" or val.get("verb", "add") != "add"
            ):
                continue
            comment_id = val.get("id") or val.get("comment_id")
            text = val.get("message", "") or val.get("text", "")
            from_obj = val.get("from", {})
            sender_id = str(from_obj.get("id", ""))
            # Instagram comment webhooks send "username", not "name".
            sender_name = from_obj.get("username") or from_obj.get("name") or sender_id
            if not comment_id or not text:
                continue
            org_id = await _lookup_org_id("instagram", entry.get("id", ""))
            if not org_id:
                continue
            # ── Echo detection — single DB check covers all ID/username variants ─
            async with get_async_session() as _echo_sess:
                await set_rls_context(_echo_sess, org_id)
                _own_acct = (await _echo_sess.execute(
                    _text(
                        "SELECT 1 FROM connected_accounts "
                        "WHERE org_id = CAST(:oid AS UUID) "
                        "  AND (platform_user_id = :sid OR platform_username = :sname) "
                        "LIMIT 1"
                    ),
                    {"oid": org_id, "sid": sender_id, "sname": sender_name},
                )).fetchone()
            if _own_acct:
                continue
            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                # Upsert conversation, then insert the comment linked to it.
                conv_row = (await session.execute(
                    _text("""
                        INSERT INTO conversations
                          (id, org_id, platform, contact_platform_id, contact_name,
                           last_message_at, last_message_body, last_message_direction, unread_count)
                        VALUES
                          (gen_random_uuid(), CAST(:oid AS UUID), 'instagram', :sid, :sname,
                           now(), :body, 'inbound', 1)
                        ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
                          contact_name            = COALESCE(EXCLUDED.contact_name,
                                                             conversations.contact_name),
                          last_message_at         = EXCLUDED.last_message_at,
                          last_message_body       = EXCLUDED.last_message_body,
                          last_message_direction  = 'inbound',
                          unread_count            = conversations.unread_count + 1,
                          updated_at              = now()
                        RETURNING id
                    """),
                    {"oid": org_id, "sid": sender_id, "sname": sender_name,
                     "body": text[:500]},
                )).fetchone()
                conv_id = str(conv_row[0]) if conv_row else None
                comment_result = await session.execute(
                    _text("""
                        INSERT INTO inbox_messages
                          (org_id, platform, message_type, status, platform_message_id,
                           sender_platform_id, sender_name, body, conversation_id)
                        VALUES
                          (:org_id, 'instagram', 'comment', 'unread', :cid,
                           :sender_id, :sender_name, :body,
                           CAST(:conv_id AS UUID))
                        ON CONFLICT DO NOTHING
                        RETURNING id, created_at
                    """),
                    {"org_id": org_id, "cid": comment_id, "sender_id": sender_id,
                     "sender_name": sender_name, "body": text, "conv_id": conv_id},
                )
                comment_row = comment_result.fetchone()
                await session.commit()
            if comment_row is not None:
                comment_db_id = str(comment_row[0])
                comment_created_at = comment_row[1].isoformat()
                try:
                    await request.app.state.event_bus.publish(
                        TOPIC_INBOX_NEW_MESSAGE,
                        PycoreEvent(
                            event_type=TOPIC_INBOX_NEW_MESSAGE,
                            org_id=org_id,
                            payload={
                                "id": comment_db_id,
                                "platform": "instagram",
                                "platform_message_id": comment_id,
                                "sender_name": sender_name,
                                "sender_platform_id": sender_id,
                                "body": text,
                                "status": "unread",
                                "created_at": comment_created_at,
                                "metadata": {"message_type": "comment"},
                            },
                        ),
                        partition_key="ws-fanout",
                    )
                except Exception as exc:
                    logger.warning("instagram webhook: comment ws publish failed cid=%s error=%s", comment_id, type(exc).__name__)
                try:
                    _celery_sender.send_task(
                        "workers.tasks.ai.score_and_suggest_task",
                        kwargs={"org_id": org_id, "message_id": comment_db_id},
                        queue="ai_queue",
                    )
                except Exception as exc:
                    logger.warning("instagram webhook: comment ai dispatch failed cid=%s error=%s", comment_id, type(exc).__name__)

    logger.info("instagram webhook: processed entry_count=%d", len(entries))
    return {"status": "accepted"}


# ── GET /oauth/callback/facebook ──────────────────────────────────────────────

@router.get(
    "/oauth/callback/facebook",
    response_class=HTMLResponse,
    include_in_schema=False,
)
async def facebook_oauth_callback(
    request: Request,
    code: str = Query(..., description="Authorization code from Facebook"),
    state: str = Query(..., description="CSRF state token"),
    error: str | None = Query(None),
    error_description: str | None = Query(None),
) -> HTMLResponse:
    """Handle Facebook OAuth callback.

    Flow:
      1. If Facebook returned an error, show error popup.
      2. Validate state against Redis (GETDEL — one-time use).
      3. Extract org_id, user_id from Redis value.
      4. Exchange code via FacebookConnector (code → long-lived → Page token).
      5. Encrypt access token.
      6. Upsert ConnectedAccount (ON CONFLICT DO UPDATE).
      7. Publish TOPIC_ACCOUNT_CONNECTED event.
      8. Return success HTML that closes the popup.
    """
    if error:
        logger.warning("facebook callback: oauth error=%s desc=%s", error, error_description)
        return HTMLResponse(_popup_error(error_description or error), status_code=200)

    redis = request.app.state.redis
    settings = request.app.state.settings

    # Validate and consume state
    state_key = f"oauth:state:{state}"
    raw_state = await redis.getdel(state_key)

    if raw_state is None:
        logger.warning("facebook callback: state not found or expired state=%s", state)
        return HTMLResponse(_popup_error("Session expired. Please try again."), status_code=200)

    try:
        state_str = raw_state.decode() if isinstance(raw_state, bytes) else raw_state
        # Format: "{code_verifier}:{org_id}:{user_id}" (PKCE — same as Instagram)
        code_verifier, org_id_str, user_id_str = state_str.split(":", 2)
        org_id = uuid.UUID(org_id_str)
    except (ValueError, AttributeError) as exc:
        logger.error("facebook callback: malformed state payload: %s", type(exc).__name__)
        return HTMLResponse(_popup_error("Invalid session state. Please try again."), status_code=200)

    secret_provider = get_secret_provider()
    redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/facebook"

    connector = FacebookConnector(
        client_id=settings.facebook_client_id,
        secret_provider=secret_provider,
    )
    result = await connector.exchange_code(
        code=code,
        redirect_uri=redirect_uri,
        code_verifier=code_verifier or None,
    )

    if not result.success:
        logger.warning(
            "facebook callback: token exchange failed code=%s error=%s",
            result.error_code, result.error_message,
        )
        return HTMLResponse(
            _popup_error(result.error_message or "Could not connect your Facebook Page. Please try again."),
            status_code=200,
        )

    token_pair = result.data
    assert token_pair is not None

    access_token_enc = await encrypt_token(token_pair.access_token, secret_provider)
    refresh_token_enc = await encrypt_token("__no_refresh_token__", secret_provider)

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            from sqlalchemy.dialects.postgresql import insert as pg_insert  # noqa: PLC0415
            stmt = (
                pg_insert(ConnectedAccount)
                .values(
                    org_id=org_id,
                    user_id=uuid.UUID(user_id_str),
                    platform="facebook",
                    platform_user_id=token_pair.platform_user_id,
                    platform_username=token_pair.platform_username,
                    access_token_enc=access_token_enc,
                    refresh_token_enc=refresh_token_enc,
                    expires_at=token_pair.expires_at,
                    scopes=token_pair.scopes,
                    is_active=True,
                )
                .on_conflict_do_update(
                    index_elements=["org_id", "platform", "platform_user_id"],
                    set_={
                        "access_token_enc": access_token_enc,
                        "refresh_token_enc": refresh_token_enc,
                        "expires_at": token_pair.expires_at,
                        "scopes": token_pair.scopes,
                        "is_active": True,
                        "platform_username": token_pair.platform_username,
                    },
                )
                .returning(ConnectedAccount.id)
            )
            row = await session.execute(stmt)
            account_id = row.scalar_one()
            await session.commit()
    except Exception as exc:
        logger.error(
            "facebook callback: db upsert failed org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        return HTMLResponse(_popup_error("Failed to save account. Please try again."), status_code=200)

    try:
        event_bus = request.app.state.event_bus
        await event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "facebook",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": user_id_str,
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        logger.error(
            "facebook callback: event publish failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    # Subscribe the Page to webhook events so Meta delivers them to our endpoint.
    # Without this call the app-level webhook subscription is set up but Meta
    # won't actually send events for this specific Page.
    try:
        import httpx as _httpx  # noqa: PLC0415
        async with _httpx.AsyncClient(timeout=10) as _client:
            sub_resp = await _client.post(
                f"https://graph.facebook.com/v20.0/{token_pair.platform_user_id}/subscribed_apps",
                params={
                    "subscribed_fields": "messages,feed",
                    "access_token": token_pair.access_token,
                },
            )
        if sub_resp.status_code == 200 and sub_resp.json().get("success"):
            logger.info(
                "facebook callback: webhook subscription OK account_id=%s page_id=%s",
                account_id, token_pair.platform_user_id,
            )
        else:
            logger.warning(
                "facebook callback: webhook subscription unexpected response "
                "account_id=%s status=%s body=%s",
                account_id, sub_resp.status_code, sub_resp.text[:200],
            )
    except Exception as exc:
        logger.error(
            "facebook callback: webhook subscription failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    logger.info(
        "facebook callback: page connected org_id=%s account_id=%s page_id=%s page=%s",
        org_id, account_id, token_pair.platform_user_id, token_pair.platform_username,
    )
    return HTMLResponse(_popup_success("facebook"), status_code=200)


# ── GET /oauth/webhook/facebook (verification handshake) ─────────────────────

@router.get("/oauth/webhook/facebook", include_in_schema=False)
async def facebook_webhook_verify(
    request: Request,
    hub_mode: str = Query(..., alias="hub.mode"),
    hub_challenge: str = Query(..., alias="hub.challenge"),
    hub_verify_token: str = Query(..., alias="hub.verify_token"),
) -> int:
    """Respond to Facebook's webhook verification handshake (identical to Instagram)."""
    settings = request.app.state.settings
    expected_token = getattr(settings, "facebook_webhook_verify_token", "")

    if hub_mode != "subscribe" or not hmac.compare_digest(hub_verify_token, expected_token):
        logger.warning("facebook webhook: verification failed mode=%s", hub_mode)
        raise HTTPException(status_code=403, detail="Webhook verification failed")

    return int(hub_challenge)


# ── Facebook sender name resolver ─────────────────────────────────────────────

async def _resolve_fb_sender_name(psid: str, page_id: str, org_id: str) -> None:
    """Fetch a Facebook PSID's display name via the conversations endpoint.

    Direct PSID profile lookup (GET /v20.0/{psid}) is deprecated by Facebook.
    Instead: GET /{page_id}/conversations?user_id={psid}&fields=participants
    returns the conversation thread with participant names.

    Updates all inbox_messages rows for this PSID where sender_name still
    holds the raw numeric ID.
    """
    from sqlalchemy import text as _sql_text  # noqa: PLC0415

    try:
        import httpx as _httpx  # noqa: PLC0415

        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            row = (await session.execute(
                _sql_text("""
                    SELECT access_token_enc FROM connected_accounts
                    WHERE platform = 'facebook'
                      AND platform_user_id = :pid
                      AND org_id = CAST(:org_id AS UUID)
                      AND is_active = true
                    LIMIT 1
                """),
                {"pid": page_id, "org_id": org_id},
            )).fetchone()

        if row is None:
            logger.warning(
                "facebook webhook: name resolver: no account for page_id=%s", page_id
            )
            return

        page_token = await decrypt_token(bytes(row[0]), get_secret_provider())

        # Direct PSID lookup (GET /v20.0/{psid}) is deprecated — returns 400.
        # The conversations endpoint filtered by user_id returns participant names.
        async with _httpx.AsyncClient(timeout=10) as http:
            resp = await http.get(
                f"https://graph.facebook.com/v20.0/{page_id}/conversations",
                params={
                    "user_id": psid,
                    "fields": "participants",
                    "access_token": page_token,
                },
            )

        if resp.status_code != 200:
            logger.warning(
                "facebook webhook: name resolver: conversations API %d psid=%s",
                resp.status_code, psid,
            )
            return

        name: str | None = None
        for conv in resp.json().get("data", []):
            for participant in conv.get("participants", {}).get("data", []):
                if str(participant.get("id")) == psid:
                    name = participant.get("name")
                    break
            if name:
                break

        if not name:
            logger.warning(
                "facebook webhook: name resolver: no name found psid=%s", psid
            )
            return

        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                _sql_text("""
                    UPDATE inbox_messages
                    SET sender_name = :name
                    WHERE sender_platform_id = :psid
                      AND org_id = CAST(:org_id AS UUID)
                      AND sender_name = :psid
                """),
                {"name": name, "psid": psid, "org_id": org_id},
            )
            await session.commit()

        logger.info(
            "facebook webhook: resolved sender psid=%s name=%s org_id=%s",
            psid, name, org_id,
        )
    except Exception as exc:
        logger.warning(
            "facebook webhook: name resolution failed psid=%s error=%s",
            psid, type(exc).__name__,
        )


# ── POST /oauth/webhook/facebook (event delivery) ─────────────────────────────

@router.post("/oauth/webhook/facebook", status_code=200, include_in_schema=False)
async def facebook_webhook_event(request: Request) -> dict[str, Any]:
    """Receive Facebook webhook event delivery.

    Validates X-Hub-Signature-256, then persists DMs and Page comments to
    inbox_messages. Returns 200 immediately (Facebook requires a fast response).
    """
    body = await request.body()
    signature = request.headers.get("X-Hub-Signature-256", "")

    settings = request.app.state.settings
    secret_provider = get_secret_provider()

    connector = FacebookConnector(
        client_id=settings.facebook_client_id,
        secret_provider=secret_provider,
    )
    validation = await connector.validate_webhook(body, signature)

    if not validation.success or not (validation.data and validation.data.valid):
        logger.warning("facebook webhook: invalid signature — request rejected")
        raise HTTPException(status_code=401, detail="Invalid webhook signature")

    import json as _json
    try:
        payload = _json.loads(body)
    except Exception:
        return {"status": "accepted"}

    import uuid as _uuid
    from sqlalchemy import text as _text

    entries = payload.get("entry", [])
    for entry in entries:
        page_id = str(entry.get("id", ""))

        # Messenger DMs
        for event in entry.get("messaging", []):
            msg = event.get("message", {})
            msg_id = msg.get("mid")
            text = msg.get("text", "")
            sender_id = event.get("sender", {}).get("id", "")
            if not msg_id or not text:
                continue
            # Skip echo: Meta fires a webhook for messages the Page sent itself.
            if sender_id == page_id:
                continue
            org_id = await _lookup_org_id("facebook", page_id)
            if not org_id:
                logger.warning("facebook webhook: no account for page_id=%s", page_id)
                continue
            # Facebook webhook payloads never include the sender's name — only
            # the PSID. Try to reuse a name we already resolved for this sender.
            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                name_row = (await session.execute(
                    _text("""
                        SELECT sender_name FROM inbox_messages
                        WHERE sender_platform_id = :sid
                          AND org_id = CAST(:org_id AS UUID)
                          AND sender_name != :sid
                          AND sender_name != 'You'
                          AND (metadata IS NULL OR (metadata->>'direction') != 'outbound')
                        ORDER BY created_at DESC LIMIT 1
                    """),
                    {"sid": sender_id, "org_id": org_id},
                )).fetchone()
                sender_name_val = name_row[0] if name_row else sender_id
                # Upsert conversation so the inbox can list this thread.
                conv_row = (await session.execute(
                    _text("""
                        INSERT INTO conversations
                          (id, org_id, platform, contact_platform_id, contact_name,
                           last_message_at, last_message_body, last_message_direction, unread_count)
                        VALUES
                          (gen_random_uuid(), CAST(:oid AS UUID), 'facebook', :sid, :sname,
                           now(), :body, 'inbound', 1)
                        ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
                          contact_name           = COALESCE(EXCLUDED.contact_name,
                                                            conversations.contact_name),
                          last_message_at        = EXCLUDED.last_message_at,
                          last_message_body      = EXCLUDED.last_message_body,
                          last_message_direction = 'inbound',
                          unread_count           = conversations.unread_count + 1,
                          updated_at             = now()
                        RETURNING id
                    """),
                    {"oid": org_id, "sid": sender_id, "sname": sender_name_val,
                     "body": text[:500]},
                )).fetchone()
                conv_id = str(conv_row[0]) if conv_row else None
                insert_result = await session.execute(
                    _text("""
                        INSERT INTO inbox_messages
                          (org_id, platform, message_type, status, platform_message_id,
                           sender_platform_id, sender_name, body, conversation_id)
                        VALUES
                          (:org_id, 'facebook', 'dm', 'unread', :mid,
                           :sender_id, :sender_name, :body, CAST(:conv_id AS UUID))
                        ON CONFLICT DO NOTHING
                        RETURNING id, created_at
                    """),
                    {"org_id": org_id, "mid": msg_id, "sender_id": sender_id,
                     "sender_name": sender_name_val, "body": text,
                     "conv_id": conv_id},
                )
                new_row = insert_result.fetchone()
                await session.commit()
            if new_row is not None:
                db_id = str(new_row[0])
                created_at_iso = new_row[1].isoformat()
                # First-ever message from this sender: resolve real name in background.
                if sender_name_val == sender_id:
                    asyncio.create_task(
                        _resolve_fb_sender_name(sender_id, page_id, org_id)
                    )
                try:
                    await request.app.state.event_bus.publish(
                        TOPIC_INBOX_NEW_MESSAGE,
                        PycoreEvent(
                            event_type=TOPIC_INBOX_NEW_MESSAGE,
                            org_id=org_id,
                            payload={
                                "id": db_id,
                                "platform": "facebook",
                                "platform_message_id": msg_id,
                                "sender_name": sender_name_val,
                                "sender_platform_id": sender_id,
                                "body": text,
                                "status": "unread",
                                "created_at": created_at_iso,
                                "metadata": None,
                            },
                        ),
                        partition_key="ws-fanout",
                    )
                except Exception as exc:
                    logger.warning("facebook webhook: ws publish failed msg_id=%s error=%s", msg_id, type(exc).__name__)
                try:
                    _celery_sender.send_task(
                        "workers.tasks.ai.score_and_suggest_task",
                        kwargs={"org_id": org_id, "message_id": db_id},
                        queue="ai_queue",
                    )
                except Exception as exc:
                    logger.warning("facebook webhook: ai dispatch failed msg_id=%s error=%s", msg_id, type(exc).__name__)

        # Page post comments — arrive via "feed" field with item="comment", verb="add"
        for change in entry.get("changes", []):
            if change.get("field") not in ("feed", "comments"):
                continue
            val = change.get("value", {})
            # Skip non-comment feed events (posts, reactions, edits, deletions)
            if val.get("item") != "comment" or val.get("verb", "add") != "add":
                continue
            # In feed payloads "id" is the POST id; "comment_id" is the comment.
            comment_id = val.get("comment_id") or val.get("id")
            text = val.get("message", "") or val.get("text", "")
            from_obj = val.get("from", {})
            sender_id = str(from_obj.get("id", ""))
            # Facebook feed events include the commenter's real name in "from.name"
            sender_name = from_obj.get("name") or from_obj.get("username") or sender_id
            if not comment_id or not text:
                continue
            # Skip page's own comments — echoes of replies we posted via the API.
            if sender_id == page_id:
                continue
            org_id = await _lookup_org_id("facebook", page_id)
            if not org_id:
                continue
            # Redis marker check: publish_post sets this key for comment replies.
            _fb_redis = request.app.state.redis
            _fb_echo_key = f"outbound:facebook:{org_id}:{comment_id}"
            if await _fb_redis.exists(_fb_echo_key):
                await _fb_redis.delete(_fb_echo_key)
                continue
            post_id = val.get("post_id", "")
            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                # Upsert conversation keyed on commenter (sender_id), not post_id,
                # so all comments from the same person thread together.
                fb_conv_row = (await session.execute(
                    _text("""
                        INSERT INTO conversations
                          (id, org_id, platform, contact_platform_id, contact_name,
                           last_message_at, last_message_body, last_message_direction, unread_count)
                        VALUES
                          (gen_random_uuid(), CAST(:oid AS UUID), 'facebook', :sid, :sname,
                           now(), :body, 'inbound', 1)
                        ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
                          contact_name           = COALESCE(EXCLUDED.contact_name,
                                                            conversations.contact_name),
                          last_message_at        = EXCLUDED.last_message_at,
                          last_message_body      = EXCLUDED.last_message_body,
                          last_message_direction = 'inbound',
                          unread_count           = conversations.unread_count + 1,
                          updated_at             = now()
                        RETURNING id
                    """),
                    {"oid": org_id, "sid": sender_id, "sname": sender_name,
                     "body": text[:500]},
                )).fetchone()
                fb_conv_id = str(fb_conv_row[0]) if fb_conv_row else None
                fb_comment_result = await session.execute(
                    _text("""
                        INSERT INTO inbox_messages
                          (org_id, platform, message_type, status, platform_message_id,
                           sender_platform_id, sender_name, body, metadata, conversation_id)
                        VALUES
                          (:org_id, 'facebook', 'comment', 'unread', :cid,
                           :sender_id, :sender_name, :body, CAST(:meta AS JSONB),
                           CAST(:conv_id AS UUID))
                        ON CONFLICT DO NOTHING
                        RETURNING id, created_at
                    """),
                    {"org_id": org_id, "cid": comment_id, "sender_id": sender_id,
                     "sender_name": sender_name, "body": text,
                     "meta": f'{{"post_id":"{post_id}"}}',
                     "conv_id": fb_conv_id},
                )
                fb_comment_row = fb_comment_result.fetchone()
                await session.commit()
            if fb_comment_row is not None:
                fb_cmt_id = str(fb_comment_row[0])
                fb_cmt_ts = fb_comment_row[1].isoformat()
                try:
                    await request.app.state.event_bus.publish(
                        TOPIC_INBOX_NEW_MESSAGE,
                        PycoreEvent(
                            event_type=TOPIC_INBOX_NEW_MESSAGE,
                            org_id=org_id,
                            payload={
                                "id": fb_cmt_id,
                                "platform": "facebook",
                                "platform_message_id": comment_id,
                                "sender_name": sender_name,
                                "sender_platform_id": sender_id,
                                "body": text,
                                "status": "unread",
                                "created_at": fb_cmt_ts,
                                "metadata": {"message_type": "comment", "post_id": post_id},
                            },
                        ),
                        partition_key="ws-fanout",
                    )
                except Exception as exc:
                    logger.warning("facebook webhook: comment ws publish failed cid=%s error=%s", comment_id, type(exc).__name__)
                try:
                    _celery_sender.send_task(
                        "workers.tasks.ai.score_and_suggest_task",
                        kwargs={"org_id": org_id, "message_id": fb_cmt_id},
                        queue="ai_queue",
                    )
                except Exception as exc:
                    logger.warning("facebook webhook: comment ai dispatch failed cid=%s error=%s", comment_id, type(exc).__name__)

    logger.info("facebook webhook: processed entry_count=%d", len(entries))
    return {"status": "accepted"}


# ── GET /oauth/callback/linkedin ──────────────────────────────────────────────

@router.get(
    "/oauth/callback/linkedin",
    response_class=HTMLResponse,
    include_in_schema=False,
)
async def linkedin_oauth_callback(
    request: Request,
    code: str = Query(None, description="Authorization code from LinkedIn"),
    state: str = Query(None, description="CSRF/PKCE state token"),
    error: str | None = Query(None),
    error_description: str | None = Query(None),
) -> HTMLResponse:
    """Handle LinkedIn OAuth callback.

    Flow:
      1. If LinkedIn returned an error, show error popup.
      2. Validate state against Redis (GETDEL — one-time use).
      3. Extract code_verifier, org_id, user_id from Redis value.
      4. Exchange code via LinkedInConnector (PKCE).
      5. Encrypt access + refresh tokens.
      6. Upsert ConnectedAccount (ON CONFLICT DO UPDATE).
      7. Publish TOPIC_ACCOUNT_CONNECTED event.
      8. Return success HTML that closes the popup.
    """
    if error:
        logger.warning("linkedin callback: oauth error=%s desc=%s", error, error_description)
        return HTMLResponse(_popup_error(error_description or error), status_code=200)

    if not code or not state:
        return HTMLResponse(_popup_error("Missing code or state parameter."), status_code=200)

    redis = request.app.state.redis
    settings = request.app.state.settings

    state_key = f"oauth:state:{state}"
    raw_state = await redis.getdel(state_key)

    if raw_state is None:
        logger.warning("linkedin callback: state not found or expired state=%s", state)
        return HTMLResponse(_popup_error("Session expired. Please try again."), status_code=200)

    try:
        state_str = raw_state.decode() if isinstance(raw_state, bytes) else raw_state
        org_id_str, user_id_str = state_str.split(":", 1)
        org_id = uuid.UUID(org_id_str)
    except (ValueError, AttributeError) as exc:
        logger.error("linkedin callback: malformed state payload: %s", type(exc).__name__)
        return HTMLResponse(
            _popup_error("Invalid session state. Please try again."), status_code=200
        )

    secret_provider = get_secret_provider()
    redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/linkedin"

    connector = LinkedInConnector(
        client_id=settings.linkedin_client_id,
        secret_provider=secret_provider,
    )
    result = await connector.exchange_code(
        code=code,
        redirect_uri=redirect_uri,
    )

    if not result.success:
        logger.warning(
            "linkedin callback: token exchange failed error=%s msg=%s",
            result.error_code, result.error_message,
        )
        return HTMLResponse(
            _popup_error(
                result.error_message
                or "Could not connect your LinkedIn account. Please try again."
            ),
            status_code=200,
        )

    token_pair = result.data
    assert token_pair is not None

    access_token_enc = await encrypt_token(token_pair.access_token, secret_provider)
    refresh_token_enc = (
        await encrypt_token(token_pair.refresh_token, secret_provider)
        if token_pair.refresh_token
        else await encrypt_token("__no_refresh_token__", secret_provider)
    )

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            stmt = (
                pg_insert(ConnectedAccount)
                .values(
                    org_id=org_id,
                    user_id=uuid.UUID(user_id_str),
                    platform="linkedin",
                    platform_user_id=token_pair.platform_user_id,
                    platform_username=token_pair.platform_username,
                    access_token_enc=access_token_enc,
                    refresh_token_enc=refresh_token_enc,
                    expires_at=token_pair.expires_at,
                    scopes=token_pair.scopes,
                    is_active=True,
                )
                .on_conflict_do_update(
                    index_elements=["org_id", "platform", "platform_user_id"],
                    set_={
                        "access_token_enc": access_token_enc,
                        "refresh_token_enc": refresh_token_enc,
                        "expires_at": token_pair.expires_at,
                        "scopes": token_pair.scopes,
                        "is_active": True,
                        "platform_username": token_pair.platform_username,
                    },
                )
                .returning(ConnectedAccount.id)
            )
            row = await session.execute(stmt)
            account_id = row.scalar_one()
            await session.commit()
    except Exception as exc:
        logger.error(
            "linkedin callback: db upsert failed org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        return HTMLResponse(_popup_error("Failed to save account. Please try again."), status_code=200)

    try:
        event_bus = request.app.state.event_bus
        await event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "linkedin",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": user_id_str,
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        logger.error(
            "linkedin callback: event publish failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    logger.info(
        "linkedin callback: account connected org_id=%s account_id=%s sub=%s name=%s",
        org_id, account_id, token_pair.platform_user_id, token_pair.platform_username,
    )

    # ── Fetch and store LinkedIn organization pages the member administers ────
    connected_pages: list[dict] = []
    try:
        pages_result = await connector.fetch_organization_pages(token_pair.access_token)
        org_pages_to_store = pages_result.data if (pages_result.success and pages_result.data) else []

        # If auto-discovery returned nothing (missing r_organization_admin scope),
        # fall back to the manually configured LINKEDIN_ORG_URN.
        if not org_pages_to_store and settings.linkedin_org_urn:
            org_urn = settings.linkedin_org_urn.strip()
            if org_urn.startswith("urn:li:organization:"):
                org_id_num = org_urn.removeprefix("urn:li:organization:")
                fetched_name = await connector._fetch_org_name(token_pair.access_token, org_id_num)
                org_pages_to_store = [{
                    "urn": org_urn,
                    "id": org_id_num,
                    "name": fetched_name or org_urn,
                }]
                logger.info(
                    "linkedin callback: using LINKEDIN_ORG_URN fallback org_urn=%s", org_urn
                )

        if org_pages_to_store:
            for page in org_pages_to_store:
                try:
                    async with get_async_session() as session:
                        await set_rls_context(session, org_id)
                        page_stmt = (
                            pg_insert(ConnectedAccount)
                            .values(
                                org_id=org_id,
                                user_id=uuid.UUID(user_id_str),
                                platform="linkedin",
                                platform_user_id=page["urn"],
                                platform_username=page["name"],
                                access_token_enc=access_token_enc,
                                refresh_token_enc=refresh_token_enc,
                                expires_at=token_pair.expires_at,
                                scopes=token_pair.scopes,
                                is_active=True,
                            )
                            .on_conflict_do_update(
                                index_elements=["org_id", "platform", "platform_user_id"],
                                set_={
                                    "access_token_enc": access_token_enc,
                                    "refresh_token_enc": refresh_token_enc,
                                    "expires_at": token_pair.expires_at,
                                    "scopes": token_pair.scopes,
                                    "is_active": True,
                                    "platform_username": page["name"],
                                },
                            )
                            .returning(ConnectedAccount.id)
                        )
                        await session.execute(page_stmt)
                        await session.commit()
                    connected_pages.append({"id": page["id"], "name": page["name"]})
                    logger.info(
                        "linkedin callback: org page connected org_id=%s page_urn=%s page=%s",
                        org_id, page["urn"], page["name"],
                    )
                except Exception as exc:
                    logger.warning(
                        "linkedin callback: failed to store page page_urn=%s error=%s",
                        page.get("urn"), type(exc).__name__,
                    )
    except Exception as exc:
        logger.warning(
            "linkedin callback: org page fetch failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    return HTMLResponse(_popup_success_with_pages("linkedin", connected_pages), status_code=200)


# ── GET /oauth/callback/linkedin-page ─────────────────────────────────────────
#
# Handles LinkedIn Community Management API OAuth for org pages.
# This uses a SEPARATE LinkedIn app (LINKEDIN_ORG_CLIENT_ID) because LinkedIn
# requires the Community Management API to be the only product on an application.
# Stores connected_accounts records with platform_user_id = urn:li:organization:XXX
# so the linkedin_poll task can pick them up for comment ingestion.

@router.get(
    "/oauth/callback/linkedin-page",
    response_class=HTMLResponse,
    include_in_schema=False,
)
async def linkedin_page_oauth_callback(
    request: Request,
    code: str = Query(None),
    state: str = Query(None),
    error: str | None = Query(None),
    error_description: str | None = Query(None),
) -> HTMLResponse:
    """Handle LinkedIn Community Management API OAuth callback for org pages."""
    if error:
        logger.warning("linkedin-page callback: oauth error=%s desc=%s", error, error_description)
        return HTMLResponse(_popup_error(error_description or error), status_code=200)

    if not code or not state:
        return HTMLResponse(_popup_error("Missing code or state parameter."), status_code=200)

    redis = request.app.state.redis
    settings = request.app.state.settings

    if not settings.linkedin_org_client_id:
        return HTMLResponse(_popup_error("LinkedIn org page app not configured."), status_code=200)

    state_key = f"oauth:state:{state}"
    raw_state = await redis.getdel(state_key)
    if raw_state is None:
        logger.warning("linkedin-page callback: state not found or expired state=%s", state)
        return HTMLResponse(_popup_error("Session expired. Please try again."), status_code=200)

    try:
        state_str = raw_state.decode() if isinstance(raw_state, bytes) else raw_state
        org_id_str, user_id_str = state_str.split(":", 1)
        org_id = uuid.UUID(org_id_str)
    except (ValueError, AttributeError) as exc:
        logger.error("linkedin-page callback: malformed state: %s", type(exc).__name__)
        return HTMLResponse(_popup_error("Invalid session state. Please try again."), status_code=200)

    secret_provider = get_secret_provider()
    redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/linkedin-page"

    connector = LinkedInConnector(
        client_id=settings.linkedin_org_client_id,
        secret_provider=secret_provider,
    )
    result = await connector.exchange_code(code=code, redirect_uri=redirect_uri)

    if not result.success:
        logger.warning(
            "linkedin-page callback: token exchange failed error=%s msg=%s",
            result.error_code, result.error_message,
        )
        return HTMLResponse(
            _popup_error(result.error_message or "Could not connect LinkedIn page. Please try again."),
            status_code=200,
        )

    token_pair = result.data
    assert token_pair is not None

    access_token_enc = await encrypt_token(token_pair.access_token, secret_provider)
    refresh_token_enc = (
        await encrypt_token(token_pair.refresh_token, secret_provider)
        if token_pair.refresh_token
        else await encrypt_token("__no_refresh_token__", secret_provider)
    )

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    # Try to discover org pages the user admins. Community Management API may not
    # include r_organization_admin, so fall back to LINKEDIN_ORG_URN if empty.
    pages_result = await connector.fetch_organization_pages(token_pair.access_token)
    org_pages: list[dict] = pages_result.data if (pages_result.success and pages_result.data) else []

    if not org_pages and settings.linkedin_org_urn:
        # Auto-discovery failed (missing r_organization_admin scope).
        # Use the manually configured org URN as fallback.
        org_urn = settings.linkedin_org_urn.strip()
        if org_urn.startswith("urn:li:organization:"):
            org_id_num = org_urn.removeprefix("urn:li:organization:")
            org_pages = [{"urn": org_urn, "id": org_id_num, "name": org_urn}]
            logger.info(
                "linkedin-page callback: auto-discovery failed, using fallback LINKEDIN_ORG_URN=%s",
                org_urn,
            )

    if not org_pages:
        logger.warning(
            "linkedin-page callback: no org pages found and no LINKEDIN_ORG_URN fallback configured"
        )
        return HTMLResponse(
            _popup_error(
                "No LinkedIn organization pages found. "
                "Set LINKEDIN_ORG_URN in your environment as a fallback."
            ),
            status_code=200,
        )

    connected_pages: list[dict] = []
    for page in org_pages:
        try:
            # Fetch the org name if we only have the URN (fallback case).
            page_name = page["name"]
            if page_name == page["urn"]:
                fetched = await connector._fetch_org_name(token_pair.access_token, page["id"])
                if fetched:
                    page_name = fetched

            async with get_async_session() as session:
                await set_rls_context(session, org_id)
                page_stmt = (
                    pg_insert(ConnectedAccount)
                    .values(
                        org_id=org_id,
                        user_id=uuid.UUID(user_id_str),
                        platform="linkedin",
                        platform_user_id=page["urn"],
                        platform_username=page_name,
                        access_token_enc=access_token_enc,
                        refresh_token_enc=refresh_token_enc,
                        expires_at=token_pair.expires_at,
                        scopes=token_pair.scopes,
                        is_active=True,
                    )
                    .on_conflict_do_update(
                        index_elements=["org_id", "platform", "platform_user_id"],
                        set_={
                            "access_token_enc": access_token_enc,
                            "refresh_token_enc": refresh_token_enc,
                            "expires_at": token_pair.expires_at,
                            "scopes": token_pair.scopes,
                            "is_active": True,
                            "platform_username": page_name,
                        },
                    )
                    .returning(ConnectedAccount.id)
                )
                await session.execute(page_stmt)
                await session.commit()

            connected_pages.append({"id": page["id"], "name": page_name})
            logger.info(
                "linkedin-page callback: org page connected org_id=%s page_urn=%s name=%s",
                org_id, page["urn"], page_name,
            )
        except Exception as exc:
            logger.warning(
                "linkedin-page callback: failed to store page urn=%s error=%s",
                page.get("urn"), type(exc).__name__,
            )

    if not connected_pages:
        return HTMLResponse(_popup_error("Failed to save LinkedIn page. Please try again."), status_code=200)

    return HTMLResponse(_popup_success_with_pages("linkedin", connected_pages), status_code=200)


# ── GET /oauth/webhook/linkedin (verification handshake) ─────────────────────

@router.get("/oauth/webhook/linkedin", include_in_schema=False)
async def linkedin_webhook_verify(
    request: Request,
    hub_mode: str = Query(..., alias="hub.mode"),
    hub_challenge: str = Query(..., alias="hub.challenge"),
    hub_verify_token: str = Query(..., alias="hub.verify_token"),
) -> int:
    """Respond to LinkedIn's webhook verification handshake.

    LinkedIn uses the same hub.challenge pattern as Meta for event subscription
    verification. Only available for approved Marketing Developer Platform partners.
    """
    settings = request.app.state.settings
    expected_token = getattr(settings, "linkedin_webhook_verify_token", "")

    if hub_mode != "subscribe" or not hmac.compare_digest(hub_verify_token, expected_token):
        logger.warning("linkedin webhook: verification failed mode=%s", hub_mode)
        raise HTTPException(status_code=403, detail="Webhook verification failed")

    return int(hub_challenge)


# ── POST /oauth/webhook/linkedin (event delivery) ─────────────────────────────

@router.post("/oauth/webhook/linkedin", status_code=200, include_in_schema=False)
async def linkedin_webhook_event(request: Request) -> dict[str, Any]:
    """Receive LinkedIn webhook event delivery (Organization Social Action events).

    Available to approved LinkedIn Marketing Developer Platform partners.
    Validates X-LI-Signature before processing. Always returns 200 immediately.

    Event types handled:
      - ORGANIZATION_SOCIAL_ACTION_NOTIFICATION (new comment on org post)
    """
    body = await request.body()
    signature = request.headers.get("X-LI-Signature", "")

    settings = request.app.state.settings
    secret_provider = get_secret_provider()

    connector = LinkedInConnector(
        client_id=settings.linkedin_client_id,
        secret_provider=secret_provider,
    )
    validation = await connector.validate_webhook(body, signature)

    if not validation.success or not (validation.data and validation.data.valid):
        logger.warning("linkedin webhook: invalid signature — request rejected")
        raise HTTPException(status_code=401, detail="Invalid webhook signature")

    import json as _json
    from sqlalchemy import text as _text

    try:
        payload = _json.loads(body)
    except Exception:
        return {"status": "accepted"}

    events = payload if isinstance(payload, list) else [payload]
    for event in events:
        event_type = event.get("eventType", "")
        if event_type != "ORGANIZATION_SOCIAL_ACTION_NOTIFICATION":
            continue

        org_urn: str = event.get("organization", "")
        actor_urn: str = event.get("actor", "")
        post_urn: str = event.get("object", {}).get("post", "") if isinstance(event.get("object"), dict) else ""
        comment_urn: str = event.get("object", {}).get("id", "") if isinstance(event.get("object"), dict) else ""
        text_body: str = event.get("object", {}).get("message", {}).get("text", "") if isinstance(event.get("object"), dict) else ""

        if not org_urn or not comment_urn or not text_body:
            continue

        org_id = await _lookup_org_id("linkedin", org_urn)
        if not org_id:
            logger.warning("linkedin webhook: no account for org_urn=%s", org_urn)
            continue

        sender_id = actor_urn.split(":")[-1] if actor_urn else ""

        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            conv_row = (await session.execute(
                _text("""
                    INSERT INTO conversations
                      (id, org_id, platform, contact_platform_id, contact_name,
                       last_message_at, last_message_body, last_message_direction, unread_count)
                    VALUES
                      (gen_random_uuid(), CAST(:oid AS UUID), 'linkedin', :sid, :sname,
                       now(), :body, 'inbound', 1)
                    ON CONFLICT (org_id, platform, contact_platform_id) DO UPDATE SET
                      last_message_at         = EXCLUDED.last_message_at,
                      last_message_body       = EXCLUDED.last_message_body,
                      last_message_direction  = 'inbound',
                      unread_count            = conversations.unread_count + 1,
                      updated_at              = now()
                    RETURNING id
                """),
                {"oid": org_id, "sid": sender_id, "sname": sender_id, "body": text_body[:500]},
            )).fetchone()
            conv_id = str(conv_row[0]) if conv_row else None
            insert_result = await session.execute(
                _text("""
                    INSERT INTO inbox_messages
                      (org_id, platform, message_type, status, platform_message_id,
                       sender_platform_id, sender_name, body, conversation_id, metadata)
                    VALUES
                      (:org_id, 'linkedin', 'comment', 'unread', :cid,
                       :sender_id, :sender_id, :body,
                       CAST(:conv_id AS UUID), :meta::jsonb)
                    ON CONFLICT DO NOTHING
                    RETURNING id, created_at
                """),
                {"org_id": org_id, "cid": comment_urn, "sender_id": sender_id,
                 "body": text_body, "conv_id": conv_id,
                 "meta": _json.dumps({"post_urn": post_urn, "message_type": "comment"})},
            )
            new_row = insert_result.fetchone()
            await session.commit()

        if new_row is not None:
            db_id = str(new_row[0])
            created_at_iso = new_row[1].isoformat()
            try:
                await request.app.state.event_bus.publish(
                    TOPIC_INBOX_NEW_MESSAGE,
                    PycoreEvent(
                        event_type=TOPIC_INBOX_NEW_MESSAGE,
                        org_id=org_id,
                        payload={
                            "id": db_id,
                            "platform": "linkedin",
                            "platform_message_id": comment_urn,
                            "sender_name": sender_id,
                            "sender_platform_id": sender_id,
                            "body": text_body,
                            "status": "unread",
                            "created_at": created_at_iso,
                            "metadata": {"message_type": "comment", "post_urn": post_urn},
                        },
                    ),
                    partition_key="ws-fanout",
                )
            except Exception as exc:
                logger.warning("linkedin webhook: ws publish failed cid=%s error=%s", comment_urn, type(exc).__name__)
            try:
                _celery_sender.send_task(
                    "workers.tasks.ai.score_and_suggest_task",
                    kwargs={"org_id": org_id, "message_id": db_id},
                    queue="ai_queue",
                )
            except Exception as exc:
                logger.warning("linkedin webhook: ai dispatch failed cid=%s error=%s", comment_urn, type(exc).__name__)

    logger.info("linkedin webhook: processed event_count=%d", len(events))
    return {"status": "accepted"}


# ── GET /oauth/callback/x ─────────────────────────────────────────────────────

@router.get("/oauth/callback/x", include_in_schema=False)
async def x_oauth_callback(
    request: Request,
    code: str = Query(default=""),
    state: str = Query(default=""),
    error: str = Query(default=""),
    error_description: str = Query(default=""),
) -> HTMLResponse:
    """Handle X (Twitter) OAuth 2.0 PKCE callback."""
    if error:
        logger.warning("x callback: oauth error=%s desc=%s", error, error_description)
        return HTMLResponse(_popup_error(error_description or error), status_code=200)

    redis = request.app.state.redis
    settings = request.app.state.settings

    raw_state = await redis.getdel(f"oauth:state:{state}")
    if raw_state is None:
        logger.warning("x callback: state not found or expired state=%s", state)
        return HTMLResponse(_popup_error("Session expired. Please try again."), status_code=200)

    try:
        state_str = raw_state.decode() if isinstance(raw_state, bytes) else raw_state
        code_verifier, org_id_str, user_id_str = state_str.split(":", 2)
        org_id = uuid.UUID(org_id_str)
    except (ValueError, AttributeError) as exc:
        logger.error("x callback: malformed state payload: %s", type(exc).__name__)
        return HTMLResponse(_popup_error("Invalid session state. Please try again."), status_code=200)

    secret_provider = get_secret_provider()
    redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/x"

    connector = XConnector(
        client_id=settings.x_client_id,
        secret_provider=secret_provider,
    )
    result = await connector.exchange_code(code=code, redirect_uri=redirect_uri, code_verifier=code_verifier)

    if not result.success:
        logger.warning("x callback: token exchange failed error=%s msg=%s", result.error_code, result.error_message)
        return HTMLResponse(_popup_error("Could not connect your X account. Please try again."), status_code=200)

    token_pair = result.data
    assert token_pair is not None

    access_token_enc = await encrypt_token(token_pair.access_token, secret_provider)
    refresh_token_enc = (
        await encrypt_token(token_pair.refresh_token, secret_provider)
        if token_pair.refresh_token
        else await encrypt_token("__no_refresh_token__", secret_provider)
    )

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            stmt = (
                pg_insert(ConnectedAccount)
                .values(
                    org_id=org_id,
                    user_id=uuid.UUID(user_id_str),
                    platform="x",
                    platform_user_id=token_pair.platform_user_id,
                    platform_username=token_pair.platform_username,
                    access_token_enc=access_token_enc,
                    refresh_token_enc=refresh_token_enc,
                    expires_at=token_pair.expires_at,
                    scopes=token_pair.scopes,
                    is_active=True,
                )
                .on_conflict_do_update(
                    index_elements=["org_id", "platform", "platform_user_id"],
                    set_={
                        "access_token_enc": access_token_enc,
                        "refresh_token_enc": refresh_token_enc,
                        "expires_at": token_pair.expires_at,
                        "scopes": token_pair.scopes,
                        "is_active": True,
                        "platform_username": token_pair.platform_username,
                    },
                )
                .returning(ConnectedAccount.id)
            )
            row = await session.execute(stmt)
            account_id = row.scalar_one()
            await session.commit()
    except Exception as exc:
        logger.error("x callback: db upsert failed org_id=%s error=%s", org_id, type(exc).__name__)
        return HTMLResponse(_popup_error("Failed to save account. Please try again."), status_code=200)

    try:
        await request.app.state.event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "x",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": user_id_str,
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        logger.error("x callback: event publish failed account_id=%s error=%s", account_id, type(exc).__name__)

    logger.info("x callback: account connected org_id=%s account_id=%s user=%s", org_id, account_id, token_pair.platform_username)
    return HTMLResponse(_popup_success("x"), status_code=200)


# ── GET /oauth/callback/youtube ───────────────────────────────────────────────

@router.get("/oauth/callback/youtube", include_in_schema=False)
async def youtube_oauth_callback(
    request: Request,
    code: str = Query(default=""),
    state: str = Query(default=""),
    error: str = Query(default=""),
    error_description: str = Query(default=""),
) -> HTMLResponse:
    """Handle YouTube (Google) OAuth 2.0 PKCE callback."""
    if error:
        logger.warning("youtube callback: oauth error=%s desc=%s", error, error_description)
        return HTMLResponse(_popup_error(error_description or error), status_code=200)

    redis = request.app.state.redis
    settings = request.app.state.settings

    raw_state = await redis.getdel(f"oauth:state:{state}")
    if raw_state is None:
        logger.warning("youtube callback: state not found or expired state=%s", state)
        return HTMLResponse(_popup_error("Session expired. Please try again."), status_code=200)

    try:
        state_str = raw_state.decode() if isinstance(raw_state, bytes) else raw_state
        code_verifier, org_id_str, user_id_str = state_str.split(":", 2)
        org_id = uuid.UUID(org_id_str)
    except (ValueError, AttributeError) as exc:
        logger.error("youtube callback: malformed state payload: %s", type(exc).__name__)
        return HTMLResponse(_popup_error("Invalid session state. Please try again."), status_code=200)

    secret_provider = get_secret_provider()
    redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/youtube"

    connector = YoutubeConnector(
        client_id=settings.youtube_client_id,
        secret_provider=secret_provider,
    )
    result = await connector.exchange_code(code=code, redirect_uri=redirect_uri, code_verifier=code_verifier)

    if not result.success:
        logger.warning("youtube callback: token exchange failed error=%s msg=%s", result.error_code, result.error_message)
        return HTMLResponse(_popup_error("Could not connect your YouTube account. Please try again."), status_code=200)

    token_pair = result.data
    assert token_pair is not None

    access_token_enc = await encrypt_token(token_pair.access_token, secret_provider)
    refresh_token_enc = (
        await encrypt_token(token_pair.refresh_token, secret_provider)
        if token_pair.refresh_token
        else await encrypt_token("__no_refresh_token__", secret_provider)
    )

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            stmt = (
                pg_insert(ConnectedAccount)
                .values(
                    org_id=org_id,
                    user_id=uuid.UUID(user_id_str),
                    platform="youtube",
                    platform_user_id=token_pair.platform_user_id,
                    platform_username=token_pair.platform_username,
                    access_token_enc=access_token_enc,
                    refresh_token_enc=refresh_token_enc,
                    expires_at=token_pair.expires_at,
                    scopes=token_pair.scopes,
                    is_active=True,
                )
                .on_conflict_do_update(
                    index_elements=["org_id", "platform", "platform_user_id"],
                    set_={
                        "access_token_enc": access_token_enc,
                        "refresh_token_enc": refresh_token_enc,
                        "expires_at": token_pair.expires_at,
                        "scopes": token_pair.scopes,
                        "is_active": True,
                        "platform_username": token_pair.platform_username,
                    },
                )
                .returning(ConnectedAccount.id)
            )
            row = await session.execute(stmt)
            account_id = row.scalar_one()
            await session.commit()
    except Exception as exc:
        logger.error("youtube callback: db upsert failed org_id=%s error=%s", org_id, type(exc).__name__)
        return HTMLResponse(_popup_error("Failed to save account. Please try again."), status_code=200)

    try:
        await request.app.state.event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "youtube",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": user_id_str,
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(org_id),
        )
    except Exception as exc:
        logger.error("youtube callback: event publish failed account_id=%s error=%s", account_id, type(exc).__name__)

    logger.info("youtube callback: account connected org_id=%s account_id=%s user=%s", org_id, account_id, token_pair.platform_username)
    return HTMLResponse(_popup_success("youtube"), status_code=200)
