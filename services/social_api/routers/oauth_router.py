"""oauth_router — OAuth callback endpoints.

Endpoints
─────────
  GET /oauth/callback/instagram      Instagram OAuth callback (no JWT required).
                                     Called by Instagram's redirect after user grants permission.
                                     Validates state, exchanges code, encrypts tokens, upserts
                                     ConnectedAccount, then returns HTML that closes the popup.

  GET/POST /oauth/webhook/instagram  410 Gone — moved to social-webhook /webhooks/instagram.
  GET/POST /oauth/webhook/facebook   410 Gone — Meta delivers to social-webhook /webhooks/meta.
  GET/POST /oauth/webhook/linkedin   410 Gone — LinkedIn events are polled every 10 minutes by
                                     workers.tasks.linkedin_poll.poll_linkedin_comments;
                                     webhook delivery requires Marketing Developer Platform
                                     partner status and is not in use.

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

import hmac
import html
import json
import logging
import os
import uuid
from datetime import UTC, datetime

import sqlalchemy as sa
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
from shared.eventbus.schemas import TOPIC_ACCOUNT_CONNECTED, PycoreEvent
from shared.security.token_encryption import decrypt_token, encrypt_token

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


async def _resolve_instagram_business_id(org_id: uuid.UUID, secret_provider) -> str | None:
    """Best-effort: resolve the Facebook-Page-linked Instagram Business Account ID.

    Meta delivers Instagram messaging webhooks (entry.id) using this ID when the
    account's messaging is authorized via Business Manager / a linked Page —
    which can differ from the Instagram Login ID we store as platform_user_id
    (see migration 024). Looks up the org's already-connected Facebook Page, if
    any, and asks the Graph API which Instagram Business Account it's linked to.

    Returns None (never raises) when no Facebook Page is connected yet or the
    lookup fails — the Instagram connection still succeeds with
    platform_business_id left NULL; webhook resolution then falls back to
    platform_user_id alone.
    """
    import httpx as _httpx  # noqa: PLC0415
    from sqlalchemy import text as _text  # noqa: PLC0415

    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            row = (await session.execute(
                _text(
                    "SELECT platform_user_id, access_token_enc FROM connected_accounts "
                    "WHERE platform = 'facebook' AND org_id = :org_id AND is_active = true "
                    "LIMIT 1"
                ),
                {"org_id": org_id},
            )).fetchone()
        if not row:
            return None

        page_id, access_token_enc = row[0], row[1]
        page_token = await decrypt_token(bytes(access_token_enc), secret_provider)

        async with _httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"https://graph.facebook.com/v20.0/{page_id}",
                params={"fields": "instagram_business_account", "access_token": page_token},
            )
        if resp.status_code != 200:
            logger.warning(
                "instagram callback: business_id lookup returned status=%s",
                resp.status_code,
            )
            return None

        business_id = resp.json().get("instagram_business_account", {}).get("id")
        return str(business_id) if business_id else None
    except Exception as exc:
        logger.warning(
            "instagram callback: business_id resolution failed org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        return None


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

    # Step 5.5 — Resolve the Facebook-Page-linked Business Account ID, if any
    # (needed because Meta's webhook entry.id uses this ID, not the Instagram
    # Login ID above — see migration 024 and _resolve_instagram_business_id).
    platform_business_id = await _resolve_instagram_business_id(org_id, secret_provider)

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
                    platform_business_id=platform_business_id,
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
                        # coalesce: a transient lookup failure on reconnect (NULL)
                        # must not clobber a previously-resolved business ID.
                        "platform_business_id": sa.func.coalesce(
                            platform_business_id, ConnectedAccount.platform_business_id
                        ),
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


# ── /oauth/webhook/instagram — MOVED to social-webhook ────────────────────────
# Register /webhooks/instagram in the Meta developer console instead.

@router.get("/oauth/webhook/instagram", include_in_schema=False)
async def instagram_webhook_verify_gone() -> None:
    """Webhook verification has moved to /webhooks/instagram (social-webhook)."""
    raise HTTPException(status_code=410, detail="Moved to /webhooks/instagram")


# ── POST /oauth/webhook/instagram (event delivery) ────────────────────────────

@router.post("/oauth/webhook/instagram", status_code=410, include_in_schema=False)
async def instagram_webhook_event_gone() -> None:
    """Instagram webhook event delivery has moved to /webhooks/instagram (social-webhook)."""
    raise HTTPException(status_code=410, detail="Moved to /webhooks/instagram")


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


# ── GET /oauth/webhook/facebook — GONE (moved to social-webhook) ─────────────
# Meta webhook delivery is now handled by social-webhook at /webhooks/meta.
# Update the Meta developer console webhook URL to point there.

@router.get("/oauth/webhook/facebook", include_in_schema=False)
async def facebook_webhook_verify_gone() -> None:
    """Facebook webhook verification has moved to /webhooks/meta (social-webhook service)."""
    raise HTTPException(status_code=410, detail="Moved to /webhooks/meta")


# ── POST /oauth/webhook/facebook — GONE (moved to social-webhook) ────────────

@router.post("/oauth/webhook/facebook", status_code=410, include_in_schema=False)
async def facebook_webhook_event_gone() -> None:
    """Facebook webhook delivery has moved to /webhooks/meta (social-webhook service)."""
    raise HTTPException(status_code=410, detail="Moved to /webhooks/meta")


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


# ── GET /oauth/webhook/linkedin — GONE (not used) ────────────────────────────
# LinkedIn events are ingested by the linkedin-comment-poll-every-10-minutes
# beat task (workers.tasks.linkedin_poll.poll_linkedin_comments).  Webhook
# delivery via this endpoint requires Marketing Developer Platform partner
# status which is not in use, and bypasses the Celery inbox worker.

@router.get("/oauth/webhook/linkedin", include_in_schema=False)
async def linkedin_webhook_verify_gone() -> None:
    """LinkedIn webhook not in use; events flow through workers.tasks.linkedin_poll."""
    raise HTTPException(
        status_code=410,
        detail="Not used; LinkedIn events are polled via workers.tasks.linkedin_poll",
    )


# ── POST /oauth/webhook/linkedin — GONE (not used) ───────────────────────────

@router.post("/oauth/webhook/linkedin", status_code=410, include_in_schema=False)
async def linkedin_webhook_event_gone() -> None:
    """LinkedIn webhook not in use; events flow through workers.tasks.linkedin_poll."""
    raise HTTPException(
        status_code=410,
        detail="Not used; LinkedIn events are polled via workers.tasks.linkedin_poll",
    )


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
