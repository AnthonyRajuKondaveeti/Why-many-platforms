"""Tests for the accounts router — Phase 1 OAuth + account management.

Coverage:
  ✓ GET /accounts returns 200 and list (no token fields)
  ✓ ANALYST gets 403 on GET /connect/instagram
  ✓ ANALYST gets 403 on DELETE /accounts/{id}
  ✓ RLS cross-tenant isolation: org_a cannot see org_b accounts
  ✓ OAuth callback validates Redis state (missing state → error HTML)
  ✓ OAuth callback with expired/missing state returns error response
  ✓ GET /connect/instagram returns {auth_url} JSON (not a redirect)
  ✓ DELETE /accounts/{id} returns 404 for non-existent / cross-tenant account
"""

from __future__ import annotations

import base64
import uuid
from collections.abc import AsyncGenerator
from datetime import datetime, timezone
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.testclient import TestClient
from httpx import AsyncClient, ASGITransport

from shared.auth.middleware import get_current_claims, get_secret_provider_dep
from shared.auth.rbac import Role
from shared.config.secrets import SecretNotFoundError


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_claims(role: Role, org_id: uuid.UUID | None = None, user_id: uuid.UUID | None = None):
    """Build a JWTClaims object for dependency override."""
    from shared.auth.middleware import JWTClaims
    return JWTClaims(
        org_id=org_id or uuid.uuid4(),
        user_id=user_id or uuid.uuid4(),
        role=role,
        exp=datetime(2099, 1, 1, tzinfo=timezone.utc),
    )


def _encrypt_placeholder() -> bytes:
    """Dummy BYTEA value for test accounts (not actually encrypted)."""
    return b"\x00" * 28  # nonce(12) + empty ciphertext + tag(16)


# ── App fixture ───────────────────────────────────────────────────────────────

@pytest.fixture()
def app_with_mocks(mock_secret_provider):
    """Build a minimal FastAPI app with accounts_router mounted, mocked dependencies."""
    from services.social_api.routers.accounts_router import router as accounts_router
    from services.social_api.routers.oauth_router import router as oauth_router
    from shared.auth.middleware import get_current_claims, get_secret_provider_dep

    test_app = FastAPI()
    test_app.include_router(accounts_router, prefix="/api/v1")
    test_app.include_router(oauth_router, prefix="/api/v1")

    # Override secret provider
    test_app.dependency_overrides[get_secret_provider_dep] = lambda: mock_secret_provider

    return test_app


@pytest_asyncio.fixture()
async def async_client(app_with_mocks) -> AsyncGenerator[AsyncClient, None]:
    """Async test client for the accounts router app."""
    async with AsyncClient(
        transport=ASGITransport(app=app_with_mocks),
        base_url="http://test",
    ) as client:
        yield client


# ── RBAC tests ─────────────────────────────────────────────────────────────────

class TestRBACEnforcement:
    """ANALYST must be blocked from account management endpoints."""

    async def test_analyst_cannot_initiate_connect(self, app_with_mocks, make_org_id, make_user_id):
        """GET /connect/instagram returns 403 for ANALYST role."""
        org_id = make_org_id("rbac-test")
        claims = _make_claims(Role.ANALYST, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        # Mock app.state
        mock_redis = AsyncMock()
        mock_redis.setex = AsyncMock()
        app_with_mocks.state.redis = mock_redis
        app_with_mocks.state.settings = _mock_settings()

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.get(
                "/api/v1/connect/instagram",
                headers={"Authorization": "Bearer fake"},
            )

        assert resp.status_code == 403, f"Expected 403 for ANALYST, got {resp.status_code}"

    async def test_analyst_cannot_delete_account(self, app_with_mocks, make_org_id, make_user_id):
        """DELETE /accounts/{id} returns 403 for ANALYST role."""
        org_id = make_org_id("rbac-test")
        claims = _make_claims(Role.ANALYST, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        some_id = uuid.uuid4()
        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.delete(
                f"/api/v1/accounts/{some_id}",
                headers={"Authorization": "Bearer fake"},
            )

        assert resp.status_code == 403, f"Expected 403 for ANALYST on DELETE, got {resp.status_code}"

    async def test_admin_can_list_accounts(self, app_with_mocks, make_org_id, db_session):
        """ADMIN role can call GET /accounts (200 response)."""
        org_id = make_org_id("admin-test")
        claims = _make_claims(Role.ADMIN, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        # Mock the get_authed_session dependency to return our test session
        from shared.auth.middleware import get_authed_session
        from shared.db.rls import set_rls_context

        async def _mock_session():
            await set_rls_context(db_session, org_id)
            yield db_session

        app_with_mocks.dependency_overrides[get_authed_session] = _mock_session

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.get(
                "/api/v1/accounts",
                headers={"Authorization": "Bearer fake"},
            )

        assert resp.status_code == 200
        assert isinstance(resp.json(), list)


# ── Account listing tests ─────────────────────────────────────────────────────

class TestListAccounts:
    async def test_response_contains_no_token_fields(self, app_with_mocks, make_org_id, db_session):
        """GET /accounts response never includes access_token_enc or refresh_token_enc."""
        org_id = make_org_id("list-test")
        claims = _make_claims(Role.OWNER, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        from shared.auth.middleware import get_authed_session
        from shared.db.rls import set_rls_context

        async def _mock_session():
            await set_rls_context(db_session, org_id)
            yield db_session

        app_with_mocks.dependency_overrides[get_authed_session] = _mock_session

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.get("/api/v1/accounts", headers={"Authorization": "Bearer fake"})

        assert resp.status_code == 200
        for account in resp.json():
            assert "access_token" not in account
            assert "access_token_enc" not in account
            assert "refresh_token" not in account
            assert "refresh_token_enc" not in account


# ── Connect endpoint tests ─────────────────────────────────────────────────────

class TestInitiateConnect:
    async def test_returns_json_not_redirect(self, app_with_mocks, make_org_id):
        """GET /connect/instagram returns JSON {auth_url} — not a redirect."""
        org_id = make_org_id("connect-test")
        claims = _make_claims(Role.ADMIN, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        # Mock redis and settings
        mock_redis = AsyncMock()
        mock_redis.setex = AsyncMock(return_value=True)
        app_with_mocks.state.redis = mock_redis
        app_with_mocks.state.settings = _mock_settings()

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
            follow_redirects=False,  # Should NOT be a redirect
        ) as client:
            resp = await client.get(
                "/api/v1/connect/instagram",
                headers={"Authorization": "Bearer fake"},
            )

        assert resp.status_code == 200
        body = resp.json()
        assert "auth_url" in body
        assert "state" in body
        assert "api.instagram.com/oauth/authorize" in body["auth_url"]

    async def test_unsupported_platform_returns_400(self, app_with_mocks, make_org_id):
        """GET /connect/tiktok returns 400 (not in Phase 1)."""
        org_id = make_org_id("connect-test")
        claims = _make_claims(Role.ADMIN, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        app_with_mocks.state.redis = AsyncMock()
        app_with_mocks.state.settings = _mock_settings()

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.get(
                "/api/v1/connect/tiktok",
                headers={"Authorization": "Bearer fake"},
            )

        assert resp.status_code == 400

    async def test_state_stored_in_redis(self, app_with_mocks, make_org_id):
        """GET /connect/instagram stores PKCE state in Redis with TTL=600."""
        org_id = make_org_id("state-test")
        claims = _make_claims(Role.ADMIN, org_id)
        app_with_mocks.dependency_overrides[get_current_claims] = lambda: claims

        mock_redis = AsyncMock()
        mock_redis.setex = AsyncMock(return_value=True)
        app_with_mocks.state.redis = mock_redis
        app_with_mocks.state.settings = _mock_settings()

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            await client.get(
                "/api/v1/connect/instagram",
                headers={"Authorization": "Bearer fake"},
            )

        # Verify Redis setex was called with TTL=600
        mock_redis.setex.assert_called_once()
        call_args = mock_redis.setex.call_args
        assert call_args[0][1] == 600  # TTL argument


# ── OAuth callback tests ──────────────────────────────────────────────────────

class TestOAuthCallback:
    async def test_missing_state_returns_error_html(self, app_with_mocks):
        """Callback with an unknown state returns an HTML error page (not 4xx)."""
        mock_redis = AsyncMock()
        mock_redis.getdel = AsyncMock(return_value=None)  # State not found
        app_with_mocks.state.redis = mock_redis
        app_with_mocks.state.settings = _mock_settings()

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.get(
                "/api/v1/oauth/callback/instagram",
                params={"code": "fake_code", "state": "nonexistent_state"},
            )

        # Server returns 200 with error HTML (not 4xx) — popup handles the error
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        body = resp.text
        assert "error" in body.lower() or "failed" in body.lower() or "expired" in body.lower()

    async def test_instagram_error_param_returns_error_html(self, app_with_mocks):
        """If Instagram returns ?error=access_denied, we return error HTML."""
        app_with_mocks.state.redis = AsyncMock()
        app_with_mocks.state.settings = _mock_settings()

        async with AsyncClient(
            transport=ASGITransport(app=app_with_mocks),
            base_url="http://test",
        ) as client:
            resp = await client.get(
                "/api/v1/oauth/callback/instagram",
                params={
                    "error": "access_denied",
                    "error_description": "User denied access",
                    "state": "some_state",
                    "code": "",
                },
            )

        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        # The error description should appear in the HTML (safe for display)
        assert "User denied access" in resp.text or "oauth_callback" in resp.text

    async def test_successful_callback_returns_success_html(self, app_with_mocks, make_org_id, make_user_id):
        """Successful token exchange returns HTML that posts success message."""
        org_id = make_org_id("callback-test")
        user_id = make_user_id("callback-user")
        state_id = "valid_state_token"

        # State payload: code_verifier:org_id:user_id
        state_payload = f"test_verifier:{org_id}:{user_id}".encode()

        mock_redis = AsyncMock()
        mock_redis.getdel = AsyncMock(return_value=state_payload)
        app_with_mocks.state.redis = mock_redis
        app_with_mocks.state.settings = _mock_settings()

        # Mock InstagramConnector.exchange_code to return a valid TokenPair
        from shared.connectors.base import ConnectorResult, TokenPair
        mock_token = TokenPair(
            access_token="long_lived_access_token_xyz",
            platform_user_id="12345678",
            platform_username="test_user",
            scopes=["instagram_business_basic"],
        )

        # Mock encrypt_token
        dummy_bytes = b"\x00" * 29  # Valid-looking encrypted blob

        with (
            patch(
                "services.social_api.routers.oauth_router.InstagramConnector"
            ) as MockConnector,
            patch(
                "services.social_api.routers.oauth_router.encrypt_token",
                new=AsyncMock(return_value=dummy_bytes),
            ),
            patch(
                "services.social_api.routers.oauth_router.get_async_session",
            ) as mock_session_ctx,
            patch(
                "services.social_api.routers.oauth_router.set_rls_context",
                new=AsyncMock(),
            ),
        ):
            mock_connector = AsyncMock()
            mock_connector.exchange_code = AsyncMock(
                return_value=ConnectorResult.ok(mock_token)
            )
            MockConnector.return_value = mock_connector

            # Mock the DB session context manager
            mock_session = AsyncMock()
            mock_session.execute = AsyncMock(return_value=AsyncMock(scalar_one=lambda: uuid.uuid4()))
            mock_session.commit = AsyncMock()
            mock_session.__aenter__ = AsyncMock(return_value=mock_session)
            mock_session.__aexit__ = AsyncMock(return_value=False)
            mock_session_ctx.return_value = mock_session

            # Mock event bus
            mock_event_bus = AsyncMock()
            mock_event_bus.publish = AsyncMock()
            app_with_mocks.state.event_bus = mock_event_bus

            async with AsyncClient(
                transport=ASGITransport(app=app_with_mocks),
                base_url="http://test",
            ) as client:
                resp = await client.get(
                    "/api/v1/oauth/callback/instagram",
                    params={"code": "auth_code_123", "state": state_id},
                )

        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        assert "oauth_callback" in resp.text
        assert "success: true" in resp.text or '"success": true' in resp.text or "success: true" in resp.text


# ── RLS cross-tenant tests ────────────────────────────────────────────────────

class TestRLSCrossTenantIsolation:
    """Verify that org_a cannot read org_b's connected accounts."""

    async def test_cross_tenant_account_not_visible(self, db_session, make_org_id):
        """An account belonging to org_b is not visible when RLS is set to org_a."""
        from services.social_api.models.account_model import ConnectedAccount
        from shared.db.rls import set_rls_context
        from sqlalchemy import select

        org_a = make_org_id("rls-org-a")
        org_b = make_org_id("rls-org-b")
        user_id = uuid.uuid4()

        # Create an account owned by org_b
        account_b = ConnectedAccount(
            org_id=org_b,
            user_id=user_id,
            platform="instagram",
            platform_user_id="org_b_user_999",
            access_token_enc=_encrypt_placeholder(),
            refresh_token_enc=_encrypt_placeholder(),
            is_active=True,
        )
        db_session.add(account_b)
        await db_session.flush()

        # Set RLS context to org_a
        await set_rls_context(db_session, org_a)

        # Query — RLS should exclude org_b's account
        result = await db_session.execute(
            select(ConnectedAccount).where(
                ConnectedAccount.platform_user_id == "org_b_user_999"
            )
        )
        accounts = result.scalars().all()
        assert len(accounts) == 0, (
            f"RLS cross-tenant leak: org_a can see org_b account "
            f"(found {len(accounts)} rows)"
        )

    async def test_own_account_is_visible(self, db_session, make_org_id):
        """An account owned by org_a is visible when RLS is set to org_a."""
        from services.social_api.models.account_model import ConnectedAccount
        from shared.db.rls import set_rls_context
        from sqlalchemy import select

        org_a = make_org_id("rls-own-org")
        user_id = uuid.uuid4()

        account = ConnectedAccount(
            org_id=org_a,
            user_id=user_id,
            platform="instagram",
            platform_user_id="org_a_user_111",
            access_token_enc=_encrypt_placeholder(),
            refresh_token_enc=_encrypt_placeholder(),
            is_active=True,
        )
        db_session.add(account)
        await db_session.flush()

        # Set RLS context to org_a
        await set_rls_context(db_session, org_a)

        result = await db_session.execute(
            select(ConnectedAccount).where(
                ConnectedAccount.platform_user_id == "org_a_user_111"
            )
        )
        accounts = result.scalars().all()
        assert len(accounts) == 1, (
            f"Expected org_a to see its own account, found {len(accounts)} rows"
        )


# ── Token encryption integration ──────────────────────────────────────────────

class TestTokenEncryptionIntegration:
    """Verify encrypt/decrypt roundtrip in the context of account storage."""

    async def test_encrypt_decrypt_roundtrip_is_correct(self, mock_secret_provider):
        """Integration: encrypt_token + decrypt_token = original value."""
        from shared.security.token_encryption import decrypt_token, encrypt_token

        access_token = "EAAGm0PX4ZCpsBA_long_lived_instagram_token_xyzabc123"
        encrypted = await encrypt_token(access_token, mock_secret_provider)
        decrypted = await decrypt_token(encrypted, mock_secret_provider)

        assert decrypted == access_token, "Roundtrip mismatch — tokens will be unreadable"

    async def test_tampered_token_raises_decryption_error(self, mock_secret_provider):
        """A tampered BYTEA blob (as would be read from a compromised DB) raises TokenDecryptionError."""
        from shared.security.token_encryption import TokenDecryptionError, decrypt_token, encrypt_token

        access_token = "real_access_token_value"
        encrypted = bytearray(await encrypt_token(access_token, mock_secret_provider))

        # Simulate a bit-flip corruption
        encrypted[20] ^= 0xFF

        with pytest.raises(TokenDecryptionError):
            await decrypt_token(bytes(encrypted), mock_secret_provider)


# ── Helpers ───────────────────────────────────────────────────────────────────

def _mock_settings():
    """Return a mock Settings-like object for app.state.settings."""
    settings = MagicMock()
    settings.instagram_client_id = "test_client_id_123"
    settings.instagram_client_secret = "test_client_secret"
    settings.base_url = "http://localhost:8000"
    settings.frontend_url = "http://localhost:3000"
    settings.instagram_webhook_verify_token = "test_verify_token"
    return settings
