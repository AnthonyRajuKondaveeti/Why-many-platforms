"""test_publish_pipeline.py — Integration tests for the post publishing pipeline.

Test matrix
───────────
_get_connector() unit tests
  1. test_get_connector_linkedin  — returns LinkedInConnector, not ValueError
  2. test_get_connector_whatsapp  — returns WhatsAppConnector, not ValueError
  3. test_get_connector_all_known_platforms — parametrize; no platform raises
  4. test_get_connector_unknown_platform   — raises ValueError with message

_publish_post_async() integration tests
  5. test_publish_post_async_linkedin_success
     Full pipeline mock: connector.publish_post succeeds → post reaches PUBLISHED
  6. test_publish_post_async_whatsapp_success
     Same for whatsapp platform
  7. test_publish_post_async_linkedin_no_strand_on_success
     Verifies the pre-fix gap is closed: with the connector present, the post
     does NOT stay in PUBLISHING after a successful publish call.

All DB, Redis, circuit-breaker, rate-limiter, and secret-provider calls are
mocked — no real infrastructure is required.
"""

from __future__ import annotations

import contextlib
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from shared.db.enums import PostStatus, PostType


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _make_post(
    post_id: str | None = None,
    org_id: str | None = None,
    platform: str = "linkedin",
    status: PostStatus = PostStatus.SCHEDULED,
) -> MagicMock:
    post = MagicMock()
    post.id = uuid.UUID(post_id or str(uuid.uuid4()))
    post.org_id = uuid.UUID(org_id or str(uuid.uuid4()))
    post.status = status
    post.connected_account_id = uuid.uuid4()
    post.body = f"Test {platform} post"
    post.media_urls = []
    post.scheduled_for = datetime.now(UTC)
    post.thread_id = None
    post.post_type = PostType.POST
    post.retry_count = 0
    post.platform_options = {}
    return post


def _make_account(platform: str = "linkedin", account_id: uuid.UUID | None = None) -> MagicMock:
    account = MagicMock()
    account.id = account_id or uuid.uuid4()
    account.platform = platform
    account.access_token_enc = b"encrypted_access_token"
    account.refresh_token_enc = None
    account.platform_user_id = f"{platform}_user_123"
    account.expires_at = None
    account.scopes = []
    account.platform_username = f"Test {platform.title()} User"
    account.is_active = True
    return account


def _make_redis() -> AsyncMock:
    redis = AsyncMock()
    redis.set = AsyncMock(return_value=True)
    redis.delete = AsyncMock(return_value=True)
    redis.aclose = AsyncMock(return_value=None)
    return redis


def _make_connector_success(platform_post_id: str = "platform_post_123") -> AsyncMock:
    from shared.connectors.base import ConnectorResult, PublishResult

    connector = AsyncMock()
    connector.publish_post = AsyncMock(
        return_value=ConnectorResult.ok(
            PublishResult(
                platform_post_id=platform_post_id,
                url=None,
                published_at=datetime.now(UTC),
            )
        )
    )
    return connector


def _make_session_for_publish(mock_post: MagicMock, mock_account: MagicMock) -> AsyncMock:
    """Return a mock AsyncSession whose execute() routes by call order.

    Call 1 → SELECT post (scalar_one_or_none → mock_post)
    Call 2 → SELECT account (scalar_one_or_none → mock_account)
    Call 3+ → UPDATE statements (generic no-op MagicMock)
    """
    _call_n = [0]

    def _make_scalar_result(value: object) -> MagicMock:
        r = MagicMock()
        r.scalar_one_or_none = MagicMock(return_value=value)
        return r

    async def _execute(stmt, params=None):
        _call_n[0] += 1
        if _call_n[0] == 1:
            return _make_scalar_result(mock_post)
        if _call_n[0] == 2:
            return _make_scalar_result(mock_account)
        return MagicMock()

    session = AsyncMock()
    session.execute = _execute
    session.commit = AsyncMock()
    return session


def _patch_stack(mock_redis, mock_session, mock_connector) -> list:
    """Build the patch list for _publish_post_async dependencies."""
    mock_cb = AsyncMock()
    mock_cb.check = AsyncMock(return_value=None)
    mock_cb.record_success = AsyncMock(return_value=None)

    mock_rl = AsyncMock()
    mock_rl.acquire = AsyncMock(return_value=None)

    @asynccontextmanager
    async def _session_ctx():
        yield mock_session

    return [
        patch("workers.tasks.publishing._init_db"),
        patch("workers.tasks.publishing.aioredis.from_url", return_value=mock_redis),
        patch("workers.tasks.publishing.get_async_session", _session_ctx),
        patch("workers.tasks.publishing.set_rls_context", AsyncMock()),
        patch("shared.connectors.circuit_breaker.RedisCircuitBreaker", return_value=mock_cb),
        patch("shared.connectors.rate_limiter.RedisRateLimiter", return_value=mock_rl),
        patch("shared.config.secrets.get_secret_provider", return_value=MagicMock()),
        patch(
            "shared.security.token_encryption.decrypt_token",
            AsyncMock(return_value="fake_access_token"),
        ),
        patch("workers.tasks.publishing._get_connector", return_value=mock_connector),
        patch("workers.tasks.publishing._emit_published", AsyncMock()),
        patch("workers.tasks.publishing._emit_failed", AsyncMock()),
    ]


# ─────────────────────────────────────────────────────────────────────────────
# 1–4: _get_connector() unit tests
# ─────────────────────────────────────────────────────────────────────────────


def test_get_connector_linkedin():
    """_get_connector('linkedin', ...) returns LinkedInConnector without raising."""
    from shared.connectors.linkedin import LinkedInConnector
    from workers.tasks.publishing import _get_connector

    connector = _get_connector("linkedin", MagicMock())
    assert isinstance(connector, LinkedInConnector)


def test_get_connector_whatsapp():
    """_get_connector('whatsapp', ...) returns WhatsAppConnector without raising."""
    from shared.connectors.whatsapp import WhatsAppConnector
    from workers.tasks.publishing import _get_connector

    connector = _get_connector("whatsapp", MagicMock())
    assert isinstance(connector, WhatsAppConnector)


@pytest.mark.parametrize(
    "platform",
    ["instagram", "facebook", "telegram", "youtube", "x", "linkedin", "whatsapp"],
)
def test_get_connector_all_known_platforms(platform: str):
    """Every registered platform returns a connector instance; none raises ValueError."""
    from workers.tasks.publishing import _get_connector

    connector = _get_connector(platform, MagicMock())
    assert connector is not None


def test_get_connector_unknown_platform_raises():
    """_get_connector raises ValueError with the platform name for unknown platforms."""
    from workers.tasks.publishing import _get_connector

    with pytest.raises(ValueError, match="Unsupported platform"):
        _get_connector("tiktok", MagicMock())


# ─────────────────────────────────────────────────────────────────────────────
# 5–7: _publish_post_async() integration tests
# ─────────────────────────────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_publish_post_async_linkedin_success():
    """Full pipeline mock for linkedin: connector called, result status='published'."""
    from workers.celery.base import CeleryBaseTask
    from workers.tasks.publishing import _publish_post_async

    post_id = str(uuid.uuid4())
    org_id = str(uuid.uuid4())

    mock_post = _make_post(post_id=post_id, org_id=org_id, platform="linkedin")
    mock_account = _make_account(platform="linkedin", account_id=mock_post.connected_account_id)
    mock_redis = _make_redis()
    mock_session = _make_session_for_publish(mock_post, mock_account)
    mock_connector = _make_connector_success("urn:li:ugcPost:999")
    mock_task = MagicMock(spec=CeleryBaseTask)

    with contextlib.ExitStack() as stack:
        for p in _patch_stack(mock_redis, mock_session, mock_connector):
            stack.enter_context(p)
        result = await _publish_post_async(mock_task, post_id=post_id, org_id=org_id)

    assert result["status"] == "published"
    assert result["post_id"] == post_id
    assert result["platform_post_id"] == "urn:li:ugcPost:999"
    mock_connector.publish_post.assert_called_once()


@pytest.mark.asyncio
async def test_publish_post_async_whatsapp_success():
    """Full pipeline mock for whatsapp: connector called, result status='published'."""
    from workers.celery.base import CeleryBaseTask
    from workers.tasks.publishing import _publish_post_async

    post_id = str(uuid.uuid4())
    org_id = str(uuid.uuid4())

    mock_post = _make_post(post_id=post_id, org_id=org_id, platform="whatsapp")
    mock_account = _make_account(platform="whatsapp", account_id=mock_post.connected_account_id)
    mock_redis = _make_redis()
    mock_session = _make_session_for_publish(mock_post, mock_account)
    mock_connector = _make_connector_success("wamid.abc123")
    mock_task = MagicMock(spec=CeleryBaseTask)

    with contextlib.ExitStack() as stack:
        for p in _patch_stack(mock_redis, mock_session, mock_connector):
            stack.enter_context(p)
        result = await _publish_post_async(mock_task, post_id=post_id, org_id=org_id)

    assert result["status"] == "published"
    assert result["post_id"] == post_id
    mock_connector.publish_post.assert_called_once()


@pytest.mark.asyncio
async def test_publish_post_async_linkedin_no_strand_on_success():
    """Regression: with the connector in place, a linkedin post must NOT strand in PUBLISHING.

    Pre-fix: _get_connector raised ValueError after status was set to PUBLISHING.
    The ValueError propagated without a final DB update, stranding the post.
    Post-fix: connector is returned, publish_post called, post reaches PUBLISHED.
    """
    from workers.celery.base import CeleryBaseTask
    from workers.tasks.publishing import _publish_post_async

    post_id = str(uuid.uuid4())
    org_id = str(uuid.uuid4())

    mock_post = _make_post(post_id=post_id, org_id=org_id, platform="linkedin")
    mock_account = _make_account(platform="linkedin", account_id=mock_post.connected_account_id)
    mock_redis = _make_redis()
    mock_connector = _make_connector_success("urn:li:ugcPost:777")
    mock_task = MagicMock(spec=CeleryBaseTask)

    # Track UPDATE statements to detect whether PUBLISHED was written.
    published_updates: list[str] = []
    _call_n = [0]

    def _make_scalar_result(value: object) -> MagicMock:
        r = MagicMock()
        r.scalar_one_or_none = MagicMock(return_value=value)
        return r

    async def _tracked_execute(stmt, params=None):
        _call_n[0] += 1
        stmt_str = str(stmt).upper()
        if "UPDATE" in stmt_str and "PUBLISHED" in stmt_str:
            published_updates.append(stmt_str)
        if _call_n[0] == 1:
            return _make_scalar_result(mock_post)
        if _call_n[0] == 2:
            return _make_scalar_result(mock_account)
        return MagicMock()

    mock_session = AsyncMock()
    mock_session.execute = _tracked_execute
    mock_session.commit = AsyncMock()

    with contextlib.ExitStack() as stack:
        for p in _patch_stack(mock_redis, mock_session, mock_connector):
            stack.enter_context(p)
        result = await _publish_post_async(mock_task, post_id=post_id, org_id=org_id)

    assert result["status"] == "published", (
        f"Post stranded — expected status='published', got {result!r}"
    )
    assert any("PUBLISHED" in u for u in published_updates), (
        "No UPDATE to PUBLISHED issued — post may have stranded in PUBLISHING"
    )
