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
from shared.connectors.instagram import InstagramConnector
from shared.eventbus.schemas import TOPIC_ACCOUNT_DISCONNECTED

logger = logging.getLogger(__name__)

router = APIRouter(tags=["accounts"])

_OAUTH_STATE_TTL = 600  # seconds


# ── Response models ───────────────────────────────────────────────────────────

class ConnectResponse(BaseModel):
    auth_url: str
    state: str  # included for test assertions; client does not need it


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


# ── GET /connect/{platform} ───────────────────────────────────────────────────

@router.get("/connect/{platform}", response_model=ConnectResponse)
async def initiate_connect(
    platform: str,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.MANAGE_ACCOUNTS)),
) -> ConnectResponse:
    """Start OAuth connect flow — returns JSON {auth_url} for popup."""
    if platform != "instagram":
        raise HTTPException(
            status_code=400,
            detail=f"Platform {platform!r} not supported in Phase 1",
        )

    settings = request.app.state.settings

    # PKCE
    code_verifier = secrets.token_urlsafe(64)
    code_challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(code_verifier.encode("ascii")).digest())
        .rstrip(b"=")
        .decode("ascii")
    )

    state_id = secrets.token_urlsafe(32)

    redis = request.app.state.redis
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

    logger.info(
        "oauth: initiated instagram connect org_id=%s user_id=%s state=%s",
        claims.org_id, claims.user_id, state_id,
    )
    return ConnectResponse(auth_url=auth_url, state=state_id)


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

@router.delete("/accounts/{account_id}", status_code=204)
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
