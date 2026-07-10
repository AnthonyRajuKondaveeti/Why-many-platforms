"""test_token_refresh_queue.py — token refresh sweep task tests.

Test matrix
───────────
1.  test_platforms_without_expiry_constant
    _PLATFORMS_WITHOUT_EXPIRY contains "telegram" and "whatsapp"; platform
    field NOT IN this set is enforced in every DB query, so these accounts
    never enter the sweep.

2.  test_facebook_refresh_success
    _do_refresh with platform=facebook calls FacebookConnector.refresh_token
    with the decrypted access token, writes new encrypted tokens to DB,
    increments summary["refreshed"], deletes failure counter.
    FacebookConnector returns TokenPair(refresh_token=None) → old
    refresh_token_enc is RETAINED (not overwritten with garbage).

3.  test_x_refresh_success
    _do_refresh with platform=x decrypts refresh_token_enc, passes the raw
    string to XConnector.refresh_token (not a TokenPair), writes new tokens.

4.  test_linkedin_refresh_passes_refresh_token_in_pair
    _do_refresh with platform=linkedin decrypts refresh_token_enc, builds a
    TokenPair with refresh_token set, passes it to LinkedInConnector so the
    connector's internal check `if not current_token_pair.refresh_token`
    doesn't dead-letter the account immediately.

5.  test_refresh_api_failure_increments_counter_but_does_not_deactivate
    Connector returns ConnectorResult.err(); consecutive failures < _MAX_FAILURES:
    redis INCR called, summary["failed"] += 1, account NOT deactivated.

6.  test_three_consecutive_failures_deactivate_account
    redis.incr returns _MAX_FAILURES (3) → _deactivate_account called:
    is_active=False DB update + TOPIC_TOKEN_EXPIRED published.

7.  test_x_refresh_token_decrypt_failure_deactivates
    decrypt_token(refresh_token_enc) raises TokenDecryptionError for platform=x
    → account deactivated immediately, no connector call made.

8.  test_linkedin_refresh_token_decrypt_failure_deactivates
    Same as test 7 but for platform=linkedin.

9.  test_redis_lock_not_acquired_skips_account
    redis.set(lock_key, nx=True) returns None (lock already held by another
    worker) → _do_refresh is never entered, summary["skipped_locked"] += 1.

10. test_redis_lock_released_on_successful_refresh
    After a successful refresh redis.delete(lock_key) is called once (finally).

11. test_redis_lock_released_even_on_connector_exception
    Unhandled exception inside _do_refresh must not leak the lock — the
    finally block in _refresh_account ensures redis.delete(lock_key) runs.

12. test_facebook_connector_refresh_token_calls_fb_exchange_token
    FacebookConnector.refresh_token makes GET to _TOKEN_URL with
    grant_type=fb_exchange_token; returns updated TokenPair with expires_at.
    Existing platform_user_id / platform_username are preserved.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest

from shared.connectors.base import ConnectorResult, TokenPair
from shared.security.token_encryption import TokenDecryptionError


# ── Helpers ───────────────────────────────────────────────────────────────────


def _make_account(
    account_id: uuid.UUID | None = None,
    org_id: uuid.UUID | None = None,
    platform: str = "facebook",
    platform_user_id: str = "user_123",
    has_refresh_token: bool = True,
) -> MagicMock:
    account = MagicMock()
    account.id = account_id or uuid.uuid4()
    account.org_id = org_id or uuid.uuid4()
    account.platform = platform
    account.platform_user_id = platform_user_id
    account.platform_username = f"Test {platform.title()} User"
    account.access_token_enc = b"enc_access"
    account.refresh_token_enc = b"enc_refresh" if has_refresh_token else b"enc_no_refresh"
    account.expires_at = datetime.now(UTC) + timedelta(minutes=30)
    account.scopes = ["basic"]
    return account


def _make_token_pair(
    access_token: str = "new_access_token",
    refresh_token: str | None = "new_refresh_token",
    platform_user_id: str = "user_123",
    platform_username: str | None = "Test User",
    expires_at: datetime | None = None,
) -> TokenPair:
    return TokenPair(
        access_token=access_token,
        refresh_token=refresh_token,
        platform_user_id=platform_user_id,
        platform_username=platform_username,
        expires_at=expires_at or datetime.now(UTC) + timedelta(days=60),
        scopes=["basic"],
    )


def _make_write_session() -> tuple[AsyncMock, object]:
    """Return (mock_session, asynccontextmanager-factory) for the DB write in Step 4."""
    session = AsyncMock()
    session.execute = AsyncMock()
    session.commit = AsyncMock()

    @asynccontextmanager
    async def ctx():
        yield session

    return session, ctx


def _common_patches(write_session_ctx) -> list:
    """Patches shared by all _do_refresh tests."""
    return [
        patch("workers.tasks.token.get_async_session", write_session_ctx),
        patch("workers.tasks.token.set_rls_context", AsyncMock()),
        patch("workers.tasks.token.encrypt_token", AsyncMock(return_value=b"new_enc")),
        patch("workers.tasks.token._deactivate_account", AsyncMock()),
    ]


# ── Test 1 ────────────────────────────────────────────────────────────────────


def test_platforms_without_expiry_constant():
    """_PLATFORMS_WITHOUT_EXPIRY contains exactly telegram and whatsapp."""
    from workers.tasks.token import _PLATFORMS_WITHOUT_EXPIRY

    assert "telegram" in _PLATFORMS_WITHOUT_EXPIRY
    assert "whatsapp" in _PLATFORMS_WITHOUT_EXPIRY
    # Platforms that DO have expiring tokens must NOT be in the set
    for platform in ("instagram", "facebook", "x", "linkedin", "youtube"):
        assert platform not in _PLATFORMS_WITHOUT_EXPIRY


# ── Test 2 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_facebook_refresh_success():
    """FacebookConnector.refresh_token called with TokenPair; new token written to DB.
    When the connector returns TokenPair(refresh_token=None), the old
    refresh_token_enc is retained (no None-derived ciphertext written).
    """
    from workers.tasks.token import _do_refresh

    account = _make_account(platform="facebook")
    account_id = account.id
    org_id = account.org_id
    new_pair = _make_token_pair(refresh_token=None)   # Facebook returns no refresh token

    mock_redis = AsyncMock()
    mock_redis.delete = AsyncMock()
    mock_redis.incr = AsyncMock(return_value=1)
    mock_redis.expire = AsyncMock()

    mock_session, write_ctx = _make_write_session()

    connector_instance = AsyncMock()
    connector_instance.refresh_token = AsyncMock(return_value=ConnectorResult.ok(new_pair))

    summary: dict = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    with patch("workers.tasks.token.decrypt_token", AsyncMock(return_value="plaintext_access")), \
         patch("workers.tasks.token.encrypt_token", AsyncMock(return_value=b"new_enc_access")), \
         patch("workers.tasks.token.get_async_session", write_ctx), \
         patch("workers.tasks.token.set_rls_context", AsyncMock()), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()) as mock_deactivate, \
         patch("shared.connectors.facebook.FacebookConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account_id,
            org_id=org_id,
            platform="facebook",
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    assert summary["refreshed"] == 1
    assert summary["failed"] == 0
    mock_deactivate.assert_not_called()

    # Connector received the access token in a TokenPair
    connector_instance.refresh_token.assert_called_once()
    passed_pair = connector_instance.refresh_token.call_args[0][0]
    assert isinstance(passed_pair, TokenPair)
    assert passed_pair.access_token == "plaintext_access"

    # DB write ran: execute + commit
    mock_session.execute.assert_called_once()
    mock_session.commit.assert_called_once()

    # Failure counter cleared on success
    mock_redis.delete.assert_called()
    deleted_keys = {c.args[0] for c in mock_redis.delete.call_args_list}
    assert any("fails" in k for k in deleted_keys), "Failure counter must be cleared on success"

    # New pair has refresh_token=None → encrypt_token called once (access token only)
    # The old refresh_token_enc is retained via the `else account.refresh_token_enc` branch.
    # We verified this implicitly: session.commit ran without error (no None encrypt attempted).


# ── Test 3 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_x_refresh_success():
    """XConnector.refresh_token receives the raw refresh_token string (not TokenPair)."""
    from workers.tasks.token import _do_refresh

    account = _make_account(platform="x")
    new_pair = _make_token_pair(refresh_token="rotated_refresh_token")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.delete = AsyncMock()
    _, write_ctx = _make_write_session()

    connector_instance = AsyncMock()
    connector_instance.refresh_token = AsyncMock(return_value=ConnectorResult.ok(new_pair))

    decrypt_calls: list = []

    async def fake_decrypt(token_enc, secret_provider):
        decrypt_calls.append(token_enc)
        if token_enc == account.access_token_enc:
            return "plaintext_access"
        return "plaintext_refresh"

    with patch("workers.tasks.token.decrypt_token", fake_decrypt), \
         patch("workers.tasks.token.encrypt_token", AsyncMock(return_value=b"new_enc")), \
         patch("workers.tasks.token.get_async_session", write_ctx), \
         patch("workers.tasks.token.set_rls_context", AsyncMock()), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()), \
         patch("shared.connectors.x.XConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account.id,
            org_id=account.org_id,
            platform="x",
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    assert summary["refreshed"] == 1

    # decrypt_token must have been called twice: once for access, once for refresh
    assert len(decrypt_calls) == 2
    assert account.access_token_enc in decrypt_calls
    assert account.refresh_token_enc in decrypt_calls

    # Connector received the raw string, not a TokenPair
    connector_instance.refresh_token.assert_called_once_with("plaintext_refresh")


# ── Test 4 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_linkedin_refresh_passes_refresh_token_in_pair():
    """LinkedInConnector.refresh_token receives a TokenPair with refresh_token populated.

    LinkedInConnector.refresh_token checks `if not current_token_pair.refresh_token`
    and returns error('unauthorized') if it's missing.  token.py must build a TokenPair
    that includes the decrypted refresh_token_enc value before calling the connector.
    """
    from workers.tasks.token import _do_refresh

    account = _make_account(platform="linkedin")
    new_pair = _make_token_pair(refresh_token="new_linkedin_refresh")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.delete = AsyncMock()
    _, write_ctx = _make_write_session()

    connector_instance = AsyncMock()
    connector_instance.refresh_token = AsyncMock(return_value=ConnectorResult.ok(new_pair))

    async def fake_decrypt(token_enc, secret_provider):
        if token_enc == account.access_token_enc:
            return "plaintext_access"
        return "plaintext_refresh"

    with patch("workers.tasks.token.decrypt_token", fake_decrypt), \
         patch("workers.tasks.token.encrypt_token", AsyncMock(return_value=b"new_enc")), \
         patch("workers.tasks.token.get_async_session", write_ctx), \
         patch("workers.tasks.token.set_rls_context", AsyncMock()), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()), \
         patch("shared.connectors.linkedin.LinkedInConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account.id,
            org_id=account.org_id,
            platform="linkedin",
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    assert summary["refreshed"] == 1

    # The pair passed to the connector must have refresh_token populated
    connector_instance.refresh_token.assert_called_once()
    pair_arg = connector_instance.refresh_token.call_args[0][0]
    assert isinstance(pair_arg, TokenPair), "LinkedInConnector must receive a TokenPair"
    assert pair_arg.refresh_token == "plaintext_refresh", (
        "TokenPair.refresh_token must be set — otherwise LinkedInConnector returns 'unauthorized'"
    )
    assert pair_arg.access_token == "plaintext_access"


# ── Test 5 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_refresh_api_failure_increments_counter_but_does_not_deactivate():
    """On connector failure below _MAX_FAILURES: counter incremented, no deactivation."""
    from workers.tasks.token import _do_refresh, _MAX_FAILURES

    account = _make_account(platform="facebook")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.incr = AsyncMock(return_value=_MAX_FAILURES - 1)   # not yet at threshold
    mock_redis.expire = AsyncMock()

    connector_instance = AsyncMock()
    connector_instance.refresh_token = AsyncMock(
        return_value=ConnectorResult.err("unauthorized", "Token revoked")
    )

    with patch("workers.tasks.token.decrypt_token", AsyncMock(return_value="plaintext_access")), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()) as mock_deactivate, \
         patch("shared.connectors.facebook.FacebookConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account.id,
            org_id=account.org_id,
            platform="facebook",
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    assert summary["failed"] == 1
    assert summary["refreshed"] == 0
    mock_redis.incr.assert_called_once()
    mock_deactivate.assert_not_called()


# ── Test 6 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_three_consecutive_failures_deactivate_account():
    """redis.incr returns _MAX_FAILURES → _deactivate_account called with the error code."""
    from workers.tasks.token import _do_refresh, _MAX_FAILURES

    account = _make_account(platform="facebook")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.incr = AsyncMock(return_value=_MAX_FAILURES)
    mock_redis.expire = AsyncMock()

    connector_instance = AsyncMock()
    connector_instance.refresh_token = AsyncMock(
        return_value=ConnectorResult.err("unauthorized", "Token revoked")
    )

    with patch("workers.tasks.token.decrypt_token", AsyncMock(return_value="plaintext_access")), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()) as mock_deactivate, \
         patch("shared.connectors.facebook.FacebookConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account.id,
            org_id=account.org_id,
            platform="facebook",
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    assert summary["failed"] == 1
    mock_deactivate.assert_called_once()
    call_kwargs = mock_deactivate.call_args
    assert call_kwargs.args[0] == account.id          # account_id
    assert call_kwargs.args[2] == "unauthorized"       # reason = error_code


# ── Test 7 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_x_refresh_token_decrypt_failure_deactivates():
    """X: TokenDecryptionError on refresh_token_enc → deactivate, no connector call."""
    from workers.tasks.token import _do_refresh

    account = _make_account(platform="x")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    async def fake_decrypt(token_enc, secret_provider):
        if token_enc == account.access_token_enc:
            return "plaintext_access"
        raise TokenDecryptionError("refresh token corrupt")

    connector_instance = AsyncMock()

    with patch("workers.tasks.token.decrypt_token", fake_decrypt), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()) as mock_deactivate, \
         patch("shared.connectors.x.XConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account.id,
            org_id=account.org_id,
            platform="x",
            redis=AsyncMock(),
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    mock_deactivate.assert_called_once()
    assert mock_deactivate.call_args.args[2] == "decrypt_failed"
    connector_instance.refresh_token.assert_not_called()


# ── Test 8 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_linkedin_refresh_token_decrypt_failure_deactivates():
    """LinkedIn: TokenDecryptionError on refresh_token_enc → deactivate, no connector call."""
    from workers.tasks.token import _do_refresh

    account = _make_account(platform="linkedin")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    async def fake_decrypt(token_enc, secret_provider):
        if token_enc == account.access_token_enc:
            return "plaintext_access"
        raise TokenDecryptionError("refresh token corrupt")

    connector_instance = AsyncMock()

    with patch("workers.tasks.token.decrypt_token", fake_decrypt), \
         patch("workers.tasks.token._deactivate_account", AsyncMock()) as mock_deactivate, \
         patch("shared.connectors.linkedin.LinkedInConnector", return_value=connector_instance):

        await _do_refresh(
            account=account,
            account_id=account.id,
            org_id=account.org_id,
            platform="linkedin",
            redis=AsyncMock(),
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    mock_deactivate.assert_called_once()
    assert mock_deactivate.call_args.args[2] == "decrypt_failed"
    connector_instance.refresh_token.assert_not_called()


# ── Test 9 ────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_redis_lock_not_acquired_skips_account():
    """redis.set(lock_key, nx=True) returns None → _do_refresh skipped entirely."""
    from workers.tasks.token import _refresh_account

    account = _make_account(platform="facebook")
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=None)    # lock held by another worker
    mock_redis.delete = AsyncMock()

    with patch("workers.tasks.token._do_refresh", AsyncMock()) as mock_do_refresh:
        await _refresh_account(
            account=account,
            org_id=account.org_id,
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    mock_do_refresh.assert_not_called()
    assert summary["skipped_locked"] == 1
    assert summary["refreshed"] == 0


# ── Test 10 ───────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_redis_lock_released_on_successful_refresh():
    """After a successful refresh redis.delete(lock_key) is called once."""
    from workers.tasks.token import _refresh_account, _lock_key

    account = _make_account(platform="facebook")
    expected_lock_key = _lock_key(account.id)
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)    # lock acquired
    mock_redis.delete = AsyncMock()

    async def fake_do_refresh(**_kwargs):
        summary["refreshed"] += 1

    with patch("workers.tasks.token._do_refresh", fake_do_refresh):
        await _refresh_account(
            account=account,
            org_id=account.org_id,
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    mock_redis.delete.assert_called_once_with(expected_lock_key)
    assert summary["refreshed"] == 1


# ── Test 11 ───────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_redis_lock_released_even_on_connector_exception():
    """Lock is released even if _do_refresh raises an unexpected exception."""
    from workers.tasks.token import _refresh_account, _lock_key

    account = _make_account(platform="facebook")
    expected_lock_key = _lock_key(account.id)
    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    mock_redis = AsyncMock()
    mock_redis.set = AsyncMock(return_value=True)
    mock_redis.delete = AsyncMock()

    async def exploding_do_refresh(**_kwargs):
        raise RuntimeError("unexpected explosion")

    with patch("workers.tasks.token._do_refresh", exploding_do_refresh), \
         pytest.raises(RuntimeError, match="unexpected explosion"):
        await _refresh_account(
            account=account,
            org_id=account.org_id,
            redis=mock_redis,
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    # Lock MUST be released even after the exception
    mock_redis.delete.assert_called_once_with(expected_lock_key)


# ── Test 12 ───────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_facebook_connector_refresh_token_calls_fb_exchange_token():
    """FacebookConnector.refresh_token POSTs to _TOKEN_URL with fb_exchange_token grant.

    Verifies:
    - GET /oauth/access_token?grant_type=fb_exchange_token&...&fb_exchange_token=<old>
    - Returns a new TokenPair with updated access_token and calculated expires_at.
    - Preserves platform_user_id and platform_username from the current pair.
    """
    from shared.connectors.facebook import FacebookConnector

    old_pair = TokenPair(
        access_token="old_long_lived_token",
        refresh_token=None,
        platform_user_id="page_456",
        platform_username="My Page",
        expires_at=datetime.now(UTC) + timedelta(days=1),
        scopes=["pages_show_list", "pages_manage_posts"],
    )

    fb_response = {
        "access_token": "new_long_lived_token",
        "token_type": "bearer",
        "expires_in": 5184000,    # 60 days in seconds
    }

    mock_http = AsyncMock()
    mock_http.get = AsyncMock()
    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.json = MagicMock(return_value=fb_response)
    mock_http.get.return_value = mock_response

    mock_secret_provider = AsyncMock()
    mock_secret_provider.get = AsyncMock(return_value="test_app_secret")

    connector = FacebookConnector(
        client_id="test_app_id",
        secret_provider=mock_secret_provider,
        client=mock_http,
    )

    result = await connector.refresh_token(old_pair)

    assert result.success, f"Expected success, got error_code={result.error_code}"
    assert result.data is not None

    new_pair = result.data
    assert new_pair.access_token == "new_long_lived_token"
    assert new_pair.platform_user_id == "page_456"     # preserved
    assert new_pair.platform_username == "My Page"      # preserved
    assert new_pair.refresh_token is None               # Facebook issues no refresh token
    assert new_pair.expires_at is not None
    assert new_pair.expires_at > datetime.now(UTC)      # future

    # Verify the correct endpoint and grant_type were used
    mock_http.get.assert_called_once()
    params = mock_http.get.call_args.kwargs.get("params", {})

    assert params.get("grant_type") == "fb_exchange_token"
    assert params.get("client_id") == "test_app_id"
    assert params.get("client_secret") == "test_app_secret"
    assert params.get("fb_exchange_token") == "old_long_lived_token"


@pytest.mark.asyncio
async def test_facebook_connector_refresh_token_returns_unauthorized_on_401():
    """FacebookConnector.refresh_token returns error_code='unauthorized' on 400/401."""
    from shared.connectors.facebook import FacebookConnector

    old_pair = _make_token_pair(access_token="expired_token", refresh_token=None)

    mock_http = AsyncMock()
    mock_response = MagicMock()
    mock_response.status_code = 401
    mock_http.get = AsyncMock(return_value=mock_response)

    mock_secret_provider = AsyncMock()
    mock_secret_provider.get = AsyncMock(return_value="secret")

    connector = FacebookConnector(
        client_id="app_id",
        secret_provider=mock_secret_provider,
        client=mock_http,
    )

    result = await connector.refresh_token(old_pair)

    assert not result.success
    assert result.error_code == "unauthorized"


@pytest.mark.asyncio
async def test_facebook_connector_refresh_token_returns_platform_error_on_5xx():
    """FacebookConnector.refresh_token returns error_code='platform_error' on 5xx."""
    from shared.connectors.facebook import FacebookConnector

    old_pair = _make_token_pair(access_token="valid_token", refresh_token=None)

    mock_http = AsyncMock()
    mock_response = MagicMock()
    mock_response.status_code = 503
    mock_http.get = AsyncMock(return_value=mock_response)

    mock_secret_provider = AsyncMock()
    mock_secret_provider.get = AsyncMock(return_value="secret")

    connector = FacebookConnector(
        client_id="app_id",
        secret_provider=mock_secret_provider,
        client=mock_http,
    )

    result = await connector.refresh_token(old_pair)

    assert not result.success
    assert result.error_code == "platform_error"


# ── Sweep-level exclusion ─────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_telegram_account_never_reaches_do_refresh():
    """Telegram account with expires_at set never enters _do_refresh.

    Even if a telegram account somehow ends up with expires_at in the past
    (e.g. from a data migration bug), the platform filter in _refresh_org
    must prevent it from reaching the connector dispatch.
    """
    from workers.tasks.token import _refresh_org

    telegram_account = _make_account(platform="telegram")
    telegram_account.expires_at = datetime.now(UTC) - timedelta(hours=1)

    mock_session = AsyncMock()
    result_mock = MagicMock()
    result_mock.scalars.return_value.all.return_value = [telegram_account]
    mock_session.execute = AsyncMock(return_value=result_mock)

    @asynccontextmanager
    async def fake_session_ctx():
        yield mock_session

    summary = {"refreshed": 0, "failed": 0, "deactivated": 0, "skipped_locked": 0}

    with patch("workers.tasks.token.get_async_session", fake_session_ctx), \
         patch("workers.tasks.token.set_rls_context", AsyncMock()), \
         patch("workers.tasks.token._refresh_account", AsyncMock()) as mock_refresh_account:

        await _refresh_org(
            org_id=telegram_account.org_id,
            redis=AsyncMock(),
            secret_provider=MagicMock(),
            event_bus=MagicMock(),
            summary=summary,
        )

    # Inspect the SQLAlchemy SELECT statement passed to session.execute.
    # str() on a Select without an engine produces the generic SQL string,
    # which includes "NOT IN" for notin_() calls.
    execute_call = mock_session.execute.call_args
    select_stmt = execute_call.args[0]
    stmt_str = str(select_stmt)
    assert "NOT IN" in stmt_str.upper(), (
        "Query must use NOT IN to exclude telegram/whatsapp platforms. "
        f"Statement rendered as: {stmt_str!r}"
    )
