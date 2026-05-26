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

import logging
import uuid
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import HTMLResponse
from sqlalchemy.dialects.postgresql import insert as pg_insert

from shared.config.secrets import get_secret_provider
from shared.connectors.instagram import InstagramConnector
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session
from shared.eventbus.schemas import TOPIC_ACCOUNT_CONNECTED, PycoreEvent
from shared.security.token_encryption import encrypt_token

logger = logging.getLogger(__name__)

router = APIRouter(tags=["oauth"])

# ── Popup HTML helpers ─────────────────────────────────────────────────────────

def _popup_success(platform: str) -> str:
    """Minimal HTML that posts a success message to the opener and closes."""
    return f"""<!DOCTYPE html>
<html>
<head><title>Connected</title></head>
<body>
<script>
  if (window.opener) {{
    window.opener.postMessage(
      {{ type: 'oauth_callback', success: true, platform: '{platform}' }},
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
    safe_msg = message.replace("'", "\\'")
    return f"""<!DOCTYPE html>
<html>
<head><title>Connection failed</title></head>
<body>
<script>
  if (window.opener) {{
    window.opener.postMessage(
      {{ type: 'oauth_callback', success: false, error: '{safe_msg}' }},
      window.location.origin
    );
  }}
  window.close();
</script>
<p>Connection failed: {message}. This window will close automatically.</p>
</body>
</html>"""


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

    # Step 8 — Return success popup HTML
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

    if hub_mode != "subscribe" or hub_verify_token != expected_token:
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

    # TODO Phase 2: parse body and dispatch to inbox_sync_task
    logger.info("instagram webhook: received valid event body_len=%d", len(body))
    return {"status": "accepted"}
