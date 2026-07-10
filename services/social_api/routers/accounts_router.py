"""accounts_router — Connected account management for Phase 1.

Endpoints
─────────
  GET  /connect/{platform}     Start OAuth flow — returns {auth_url} JSON.
  GET  /accounts               List connected accounts for the authed org.
  DELETE /accounts/{id}        Revoke + delete a connected account.

Auth model
──────────
All three endpoints require a valid JWT and Permission.MANAGE_ACCOUNTS.
ANALYST role does NOT have this permission → HTTP 403.

Security
────────
• access_token_enc and refresh_token_enc are NEVER returned in API responses.
• OAuth state = 32-byte URL-safe random string, Redis TTL=600s, consumed on use.
• PKCE code_verifier stored with state; code_challenge computed here.
"""

from __future__ import annotations

import base64
import hashlib
import logging
import secrets
import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission
from shared.config.secrets import get_secret_provider
from shared.connectors.facebook import FacebookConnector
from shared.connectors.instagram import InstagramConnector
from shared.connectors.linkedin import LinkedInConnector
from shared.connectors.telegram import TelegramConnector
from shared.connectors.whatsapp import WhatsAppConnector
from shared.connectors.x import XConnector
from shared.connectors.youtube import YoutubeConnector
from shared.eventbus.schemas import TOPIC_ACCOUNT_CONNECTED, TOPIC_ACCOUNT_DISCONNECTED
from shared.security.token_encryption import encrypt_token

logger = logging.getLogger(__name__)

router = APIRouter(tags=["accounts"])

_OAUTH_STATE_TTL = 600  # seconds


# ── Response models ───────────────────────────────────────────────────────────

class ConnectResponse(BaseModel):
    auth_url: str


class AccountResponse(BaseModel):
    id: uuid.UUID
    platform: str
    platform_user_id: str
    platform_username: str | None
    is_active: bool
    expires_at: datetime | None
    scopes: list[str]
    created_at: datetime

    model_config = {"from_attributes": True}


# ── POST /accounts/telegram/connect ──────────────────────────────────────────

class TelegramConnectRequest(BaseModel):
    bot_token: str


@router.post("/accounts/telegram/connect", response_model=AccountResponse)
async def telegram_connect(
    body: TelegramConnectRequest,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
    session: AsyncSession = Depends(get_authed_session),
) -> AccountResponse:
    """Connect a Telegram bot account using a bot token from @BotFather.

    Steps:
      1. Validate the token via getMe.
      2. Encrypt and upsert ConnectedAccount.
      3. Register webhook with Telegram (best-effort, non-fatal on failure).
      4. Publish TOPIC_ACCOUNT_CONNECTED.

    The bot token is the only credential needed — there is no OAuth redirect.
    """
    connector = TelegramConnector()
    result = await connector.connect_bot(body.bot_token)

    if not result.success:
        raise HTTPException(
            status_code=400,
            detail=result.error_message or "Invalid bot token",
        )

    token_pair = result.data
    assert token_pair is not None

    secret_provider = get_secret_provider()
    access_token_enc = await encrypt_token(body.bot_token, secret_provider)
    # Telegram has no refresh token — store a placeholder for schema compatibility.
    refresh_token_enc = await encrypt_token("__no_refresh_token__", secret_provider)

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415
    from sqlalchemy.dialects.postgresql import insert as pg_insert  # noqa: PLC0415

    stmt = (
        pg_insert(ConnectedAccount)
        .values(
            org_id=claims.org_id,
            user_id=claims.user_id,
            platform="telegram",
            platform_user_id=token_pair.platform_user_id,
            platform_username=token_pair.platform_username,
            access_token_enc=access_token_enc,
            refresh_token_enc=refresh_token_enc,
            expires_at=None,
            scopes=["bot"],
            is_active=True,
        )
        .on_conflict_do_update(
            index_elements=["org_id", "platform", "platform_user_id"],
            set_={
                "access_token_enc": access_token_enc,
                "refresh_token_enc": refresh_token_enc,
                "is_active": True,
                "platform_username": token_pair.platform_username,
            },
        )
        .returning(
            ConnectedAccount.id,
            ConnectedAccount.platform_user_id,
            ConnectedAccount.platform_username,
            ConnectedAccount.is_active,
            ConnectedAccount.expires_at,
            ConnectedAccount.scopes,
            ConnectedAccount.created_at,
        )
    )
    row = (await session.execute(stmt)).fetchone()
    await session.commit()

    assert row is not None
    account_id = row[0]

    # Register webhook — best-effort; don't fail the connect if this errors.
    settings = request.app.state.settings
    webhook_url = f"{settings.webhook_base_url}/webhooks/telegram/{claims.org_id}"
    wh_result = await connector.set_webhook(
        bot_token=body.bot_token,
        webhook_url=webhook_url,
        secret_token=settings.telegram_webhook_secret,
    )
    if not wh_result.success:
        logger.warning(
            "telegram_connect: webhook registration failed account_id=%s error=%s",
            account_id, wh_result.error_message,
        )

    # Publish account connected event — non-fatal.
    try:
        from shared.eventbus.schemas import PycoreEvent  # noqa: PLC0415
        await request.app.state.event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(claims.org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "telegram",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": str(claims.user_id),
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(claims.org_id),
        )
    except Exception as exc:
        logger.error(
            "telegram_connect: event publish failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    logger.info(
        "telegram_connect: account connected account_id=%s username=%s org_id=%s",
        account_id, token_pair.platform_username, claims.org_id,
    )
    return AccountResponse(
        id=account_id,
        platform="telegram",
        platform_user_id=token_pair.platform_user_id,
        platform_username=token_pair.platform_username,
        is_active=True,
        expires_at=None,
        scopes=["bot"],
        created_at=row[6],
    )


# ── POST /accounts/whatsapp/connect ──────────────────────────────────────────

class WhatsAppConnectRequest(BaseModel):
    phone_number_id: str
    access_token: str


@router.post("/accounts/whatsapp/connect", response_model=AccountResponse)
async def whatsapp_connect(
    body: WhatsAppConnectRequest,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
    session: AsyncSession = Depends(get_authed_session),
) -> AccountResponse:
    """Connect a WhatsApp Business number using a Phone Number ID and access token.

    Steps:
      1. Validate credentials via Meta Graph API (GET /{phone_number_id}).
      2. Encrypt and upsert ConnectedAccount (platform_user_id = phone_number_id).
      3. Publish TOPIC_ACCOUNT_CONNECTED.

    The Phone Number ID and System User Access Token come from
    Meta Developer Portal → WhatsApp → API Setup.
    """
    connector = WhatsAppConnector()
    result = await connector.connect(body.phone_number_id.strip(), body.access_token.strip())

    if not result.success:
        raise HTTPException(
            status_code=400,
            detail=result.error_message or "Invalid credentials",
        )

    token_pair = result.data
    assert token_pair is not None

    secret_provider = get_secret_provider()
    access_token_enc = await encrypt_token(body.access_token.strip(), secret_provider)
    refresh_token_enc = await encrypt_token("__no_refresh_token__", secret_provider)

    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415
    from sqlalchemy.dialects.postgresql import insert as pg_insert  # noqa: PLC0415

    stmt = (
        pg_insert(ConnectedAccount)
        .values(
            org_id=claims.org_id,
            user_id=claims.user_id,
            platform="whatsapp",
            platform_user_id=token_pair.platform_user_id,
            platform_username=token_pair.platform_username,
            access_token_enc=access_token_enc,
            refresh_token_enc=refresh_token_enc,
            expires_at=None,
            scopes=["whatsapp_business_messaging"],
            is_active=True,
        )
        .on_conflict_do_update(
            index_elements=["org_id", "platform", "platform_user_id"],
            set_={
                "access_token_enc": access_token_enc,
                "refresh_token_enc": refresh_token_enc,
                "is_active": True,
                "platform_username": token_pair.platform_username,
            },
        )
        .returning(
            ConnectedAccount.id,
            ConnectedAccount.platform_user_id,
            ConnectedAccount.platform_username,
            ConnectedAccount.is_active,
            ConnectedAccount.expires_at,
            ConnectedAccount.scopes,
            ConnectedAccount.created_at,
        )
    )
    row = (await session.execute(stmt)).fetchone()
    await session.commit()

    assert row is not None
    account_id = row[0]

    try:
        from shared.eventbus.schemas import PycoreEvent  # noqa: PLC0415
        await request.app.state.event_bus.publish(
            TOPIC_ACCOUNT_CONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_CONNECTED,
                org_id=str(claims.org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": "whatsapp",
                    "platform_user_id": token_pair.platform_user_id,
                    "connected_by": str(claims.user_id),
                    "connected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(claims.org_id),
        )
    except Exception as exc:
        logger.error(
            "whatsapp_connect: event publish failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    logger.info(
        "whatsapp_connect: account connected account_id=%s phone_number_id=%s org_id=%s",
        account_id, token_pair.platform_user_id, claims.org_id,
    )
    return AccountResponse(
        id=account_id,
        platform="whatsapp",
        platform_user_id=token_pair.platform_user_id,
        platform_username=token_pair.platform_username,
        is_active=True,
        expires_at=None,
        scopes=["whatsapp_business_messaging"],
        created_at=row[6],
    )


# ── GET /connect/{platform} ───────────────────────────────────────────────────

@router.get("/connect/{platform}", response_model=ConnectResponse)
async def initiate_connect(
    platform: str,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
) -> ConnectResponse:
    """Start OAuth connect flow — returns JSON {auth_url} for popup."""
    if platform not in ("instagram", "facebook", "linkedin", "linkedin-page", "x", "youtube"):
        raise HTTPException(
            status_code=400,
            detail=f"Platform {platform!r} is not supported",
        )

    settings = request.app.state.settings
    state_id = secrets.token_urlsafe(32)
    redis = request.app.state.redis

    if platform == "instagram":
        # Instagram requires PKCE
        code_verifier = secrets.token_urlsafe(64)
        code_challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(code_verifier.encode("ascii")).digest())
            .rstrip(b"=")
            .decode("ascii")
        )
        await redis.setex(
            f"oauth:state:{state_id}",
            _OAUTH_STATE_TTL,
            f"{code_verifier}:{claims.org_id}:{claims.user_id}",
        )
        redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/instagram"
        connector = InstagramConnector(
            client_id=settings.instagram_client_id,
            secret_provider=get_secret_provider(),
        )
        auth_url = connector.build_auth_url(
            redirect_uri=redirect_uri,
            state=state_id,
            code_challenge=code_challenge,
        )
    elif platform == "linkedin":
        # LinkedIn standard apps use Authorization Code flow with client_secret.
        # PKCE is not used — state alone provides CSRF protection.
        await redis.setex(
            f"oauth:state:{state_id}",
            _OAUTH_STATE_TTL,
            f"{claims.org_id}:{claims.user_id}",
        )
        redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/linkedin"
        connector = LinkedInConnector(
            client_id=settings.linkedin_client_id,
            secret_provider=get_secret_provider(),
        )
        auth_url = connector.build_auth_url(
            redirect_uri=redirect_uri,
            state=state_id,
        )
    elif platform == "linkedin-page":
        # LinkedIn Community Management API — MUST be a separate LinkedIn app
        # (LinkedIn requires this product to have no other products on the same app).
        # Uses r_organization_social scope to read org page posts and comments.
        if not settings.linkedin_org_client_id:
            raise HTTPException(
                status_code=400,
                detail="LinkedIn org page app not configured. Set LINKEDIN_ORG_CLIENT_ID.",
            )
        await redis.setex(
            f"oauth:state:{state_id}",
            _OAUTH_STATE_TTL,
            f"{claims.org_id}:{claims.user_id}",
        )
        redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/linkedin-page"
        connector = LinkedInConnector(
            client_id=settings.linkedin_org_client_id,
            secret_provider=get_secret_provider(),
        )
        auth_url = connector.build_auth_url(
            redirect_uri=redirect_uri,
            state=state_id,
            scopes=["r_organization_social", "w_organization_social", "r_1st_connections_size"],
        )
    elif platform == "x":
        if not settings.x_client_id:
            raise HTTPException(status_code=400, detail="X app not configured. Set X_CLIENT_ID.")
        code_verifier = secrets.token_urlsafe(64)
        code_challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(code_verifier.encode("ascii")).digest())
            .rstrip(b"=")
            .decode("ascii")
        )
        await redis.setex(
            f"oauth:state:{state_id}",
            _OAUTH_STATE_TTL,
            f"{code_verifier}:{claims.org_id}:{claims.user_id}",
        )
        redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/x"
        connector = XConnector(
            client_id=settings.x_client_id,
            secret_provider=get_secret_provider(),
        )
        auth_url = connector.build_auth_url(
            redirect_uri=redirect_uri,
            state=state_id,
            code_challenge=code_challenge,
        )
    elif platform == "youtube":
        if not settings.youtube_client_id:
            raise HTTPException(status_code=400, detail="YouTube app not configured. Set YOUTUBE_CLIENT_ID.")
        code_verifier = secrets.token_urlsafe(64)
        code_challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(code_verifier.encode("ascii")).digest())
            .rstrip(b"=")
            .decode("ascii")
        )
        await redis.setex(
            f"oauth:state:{state_id}",
            _OAUTH_STATE_TTL,
            f"{code_verifier}:{claims.org_id}:{claims.user_id}",
        )
        redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/youtube"
        connector = YoutubeConnector(
            client_id=settings.youtube_client_id,
            secret_provider=get_secret_provider(),
        )
        auth_url = connector.build_auth_url(
            redirect_uri=redirect_uri,
            state=state_id,
            code_challenge=code_challenge,
        )
    else:  # facebook — PKCE S256 (Facebook supports PKCE as of Graph API v19+)
        code_verifier = secrets.token_urlsafe(64)
        code_challenge = (
            base64.urlsafe_b64encode(hashlib.sha256(code_verifier.encode("ascii")).digest())
            .rstrip(b"=")
            .decode("ascii")
        )
        await redis.setex(
            f"oauth:state:{state_id}",
            _OAUTH_STATE_TTL,
            f"{code_verifier}:{claims.org_id}:{claims.user_id}",
        )
        redirect_uri = f"{settings.base_url}/api/v1/oauth/callback/facebook"
        connector = FacebookConnector(
            client_id=settings.facebook_client_id,
            secret_provider=get_secret_provider(),
        )
        auth_url = connector.build_auth_url(
            redirect_uri=redirect_uri,
            state=state_id,
            config_id=settings.facebook_login_config_id or None,
            code_challenge=code_challenge,
            code_challenge_method="S256",
        )

    logger.info(
        "oauth: initiated %s connect org_id=%s user_id=%s",
        platform, claims.org_id, claims.user_id,
    )
    return ConnectResponse(auth_url=auth_url)


# ── GET /accounts ─────────────────────────────────────────────────────────────

@router.get("/accounts", response_model=list[AccountResponse])
async def list_accounts(
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
    session: AsyncSession = Depends(get_authed_session),
) -> list[AccountResponse]:
    """List connected accounts for the authenticated org (RLS-filtered)."""
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    result = await session.execute(
        select(ConnectedAccount).where(ConnectedAccount.org_id == claims.org_id)
    )
    accounts = result.scalars().all()

    return [
        AccountResponse(
            id=acc.id,
            platform=acc.platform.value if hasattr(acc.platform, "value") else acc.platform,
            platform_user_id=acc.platform_user_id,
            platform_username=acc.platform_username,
            is_active=acc.is_active,
            expires_at=acc.expires_at,
            scopes=acc.scopes or [],
            created_at=acc.created_at,
        )
        for acc in accounts
    ]


# ── DELETE /accounts/{id} ─────────────────────────────────────────────────────

@router.delete("/accounts/{account_id}", status_code=204, response_model=None)
async def delete_account(
    account_id: uuid.UUID,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
    session: AsyncSession = Depends(get_authed_session),
) -> None:
    """Delete a connected account and publish TOPIC_ACCOUNT_DISCONNECTED."""
    from services.social_api.models.account_model import ConnectedAccount  # noqa: PLC0415

    result = await session.execute(
        select(ConnectedAccount).where(
            ConnectedAccount.id == account_id,
            ConnectedAccount.org_id == claims.org_id,
        )
    )
    account = result.scalar_one_or_none()
    if account is None:
        raise HTTPException(status_code=404, detail="Account not found")

    platform = account.platform.value if hasattr(account.platform, "value") else account.platform
    platform_user_id = account.platform_user_id

    await session.execute(
        delete(ConnectedAccount).where(ConnectedAccount.id == account_id)
    )
    await session.commit()

    # Publish disconnect event — non-fatal if EventBus is degraded
    try:
        from shared.eventbus.schemas import PycoreEvent  # noqa: PLC0415
        await request.app.state.event_bus.publish(
            TOPIC_ACCOUNT_DISCONNECTED,
            PycoreEvent(
                event_type=TOPIC_ACCOUNT_DISCONNECTED,
                org_id=str(claims.org_id),
                payload={
                    "account_id": str(account_id),
                    "platform": platform,
                    "platform_user_id": platform_user_id,
                    "disconnected_by": str(claims.user_id),
                    "disconnected_at": datetime.now(UTC).isoformat(),
                },
            ),
            partition_key=str(claims.org_id),
        )
    except Exception as exc:
        logger.error(
            "accounts: disconnect event publish failed account_id=%s error=%s",
            account_id, type(exc).__name__,
        )

    logger.info(
        "accounts: deleted account_id=%s platform=%s org_id=%s",
        account_id, platform, claims.org_id,
    )


# ── Debug: LinkedIn poll diagnostic ───────────────────────────────────────────

@router.get("/debug/linkedin-poll")
async def debug_linkedin_poll(
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
) -> dict:
    """Run the LinkedIn comment poll in-process and return diagnostic results.

    DEV ONLY — shows DB records, scopes, and LinkedIn API responses so you can
    see exactly where the pipeline is breaking without reading Celery logs.
    """
    import os  # noqa: PLC0415
    from sqlalchemy import text  # noqa: PLC0415
    from shared.db.session import get_async_session  # noqa: PLC0415
    from shared.db.rls import set_rls_context  # noqa: PLC0415
    from shared.security.token_encryption import decrypt_token, TokenDecryptionError  # noqa: PLC0415
    from shared.connectors.base import TokenPair  # noqa: PLC0415

    secret_provider = get_secret_provider()
    diag: dict = {
        "org_id": str(claims.org_id),
        "accounts_found": [],
        "errors": [],
    }

    # 1. Find all LinkedIn org page accounts for this org.
    async with get_async_session() as session:
        await set_rls_context(session, claims.org_id)
        result = await session.execute(
            text(
                "SELECT id, platform_user_id, platform_username, scopes, is_active, "
                "       access_token_enc, expires_at "
                "FROM connected_accounts "
                "WHERE org_id = CAST(:oid AS UUID) "
                "  AND platform = 'linkedin'"
            ),
            {"oid": str(claims.org_id)},
        )
        rows = result.fetchall()

    if not rows:
        diag["errors"].append("No LinkedIn connected_accounts found for this org — reconnect LinkedIn first.")
        return diag

    for row in rows:
        acc_id, platform_user_id, username, scopes, is_active, token_enc, expires_at = row
        entry: dict = {
            "account_id": str(acc_id),
            "platform_user_id": platform_user_id,
            "username": username,
            "scopes": scopes,
            "is_active": is_active,
            "expires_at": expires_at.isoformat() if expires_at else None,
            "is_org_page": str(platform_user_id or "").startswith("urn:li:organization:"),
            "posts_fetched": None,
            "api_status": None,
        }

        if not is_active:
            entry["api_status"] = "SKIPPED — account is_active=False"
            diag["accounts_found"].append(entry)
            continue

        # 2. Decrypt token.
        try:
            access_token = await decrypt_token(bytes(token_enc), secret_provider)
        except TokenDecryptionError as exc:
            entry["api_status"] = f"TOKEN_DECRYPT_FAILED: {type(exc).__name__}"
            diag["accounts_found"].append(entry)
            continue

        settings = request.app.state.settings
        connector = LinkedInConnector(
            client_id=settings.linkedin_client_id or settings.linkedin_org_client_id,
            secret_provider=secret_provider,
        )

        # 3. For org page accounts, try fetching recent posts.
        if entry["is_org_page"]:
            posts_result = await connector.fetch_recent_posts_for_author(
                author_urn=platform_user_id,
                access_token=access_token,
                count=5,
            )
            if posts_result.success:
                entry["posts_fetched"] = posts_result.data
                entry["api_status"] = (
                    f"OK — {len(posts_result.data or [])} posts found"
                    if posts_result.data
                    else "OK but 0 posts returned (no posts on page, or r_organization_social scope not granted)"
                )
            else:
                entry["api_status"] = (
                    f"FAILED — {posts_result.error_code}: {posts_result.error_message}"
                )
        else:
            entry["api_status"] = "PERSONAL account — not polled for comments"

        diag["accounts_found"].append(entry)

    org_accounts = [a for a in diag["accounts_found"] if a["is_org_page"]]
    if not org_accounts:
        diag["errors"].append(
            "No urn:li:organization:* account found. "
            "Set LINKEDIN_ORG_URN in .env and reconnect LinkedIn."
        )

    return diag
