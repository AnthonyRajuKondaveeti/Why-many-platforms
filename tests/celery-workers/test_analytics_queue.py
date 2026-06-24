"""test_analytics_queue.py — Unit tests for workers.tasks.analytics.

These tests run the Celery task in always-eager mode (celery_app fixture from
conftest sets task_always_eager=True).  All external dependencies are mocked:
database, Redis, platform connector, event bus, and secrets provider.

Design
──────
The three tests map directly to the spec requirements:

1. published post → analytics row created
   A single published post is returned by the session mock. Verifies that the
   connector is called once and the upsert SQL is executed.

2. rate limit → remaining posts skipped, not failed
   Two posts are returned. Connector returns rate_limited on the first post.
   Verifies the second post is NOT sent to the connector and the task still
   returns success (fetched=0, skipped=2).

3. 30-day window respected
   The session mock returns zero qualifying posts (simulating that the DB
   WHERE clause filtered out all posts older than 30 days). Verifies the
   connector is never called and fetched=0.
"""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from shared.connectors.base import AnalyticsSnapshot, ConnectorResult
from workers.tasks.analytics import pull_platform_analytics


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_account(platform: str = "instagram") -> MagicMock:
    account = MagicMock()
    account.id = uuid.uuid4()
    account.platform = platform
    account.access_token_enc = b"enc_token_bytes"
    account.platform_user_id = "ig_user_1"
    account.expires_at = None
    account.scopes = []
    account.platform_username = "test_user"
    return account


def _make_post(account: MagicMock | None = None) -> MagicMock:
    post = MagicMock()
    post.id = uuid.uuid4()
    post.platform_post_id = f"ig_{uuid.uuid4().hex[:8]}"
    post.connected_account = account or _make_account()
    return post


def _make_analytics() -> AnalyticsSnapshot:
    return AnalyticsSnapshot(
        platform_post_id="ig_abc123",
        reach=1200,
        impressions=3000,
        likes=80,
        comments=12,
        shares=6,
        saves=4,
    )


def _session_mock(*execute_results: MagicMock) -> AsyncMock:
    """Return a mock AsyncSession whose execute() cycles through the given results."""
    session = AsyncMock()
    session.execute = AsyncMock(side_effect=list(execute_results))
    session.commit = AsyncMock()
    return session


def _tenants_result(org_id: uuid.UUID) -> MagicMock:
    result = MagicMock()
    result.fetchall.return_value = [(org_id,)]
    return result


def _posts_result(posts: list[MagicMock]) -> MagicMock:
    result = MagicMock()
    result.unique.return_value.scalars.return_value.all.return_value = posts
    return result


def _upsert_result() -> MagicMock:
    return MagicMock()


# ── Tests ─────────────────────────────────────────────────────────────────────

def test_published_post_creates_analytics_row(celery_app):
    """Connector is called and the upsert SQL is executed for a qualifying post."""
    org_id = uuid.uuid4()
    post = _make_post()
    analytics = _make_analytics()

    mock_session = _session_mock(
        _tenants_result(org_id),   # SELECT id FROM tenants
        _posts_result([post]),     # SELECT Post WHERE ...
        _upsert_result(),          # INSERT INTO post_analytics ... ON CONFLICT
    )

    @asynccontextmanager
    async def mock_get_session():
        yield mock_session

    mock_connector = MagicMock()
    mock_connector.fetch_analytics = AsyncMock(
        return_value=ConnectorResult.ok(analytics)
    )

    with (
        patch("workers.tasks.analytics._init_db"),
        patch("workers.tasks.analytics.get_async_session", mock_get_session),
        patch("workers.tasks.analytics.set_rls_context", AsyncMock()),
        patch("redis.asyncio.from_url", return_value=AsyncMock(aclose=AsyncMock())),
        patch("shared.config.secrets.get_secret_provider", return_value=MagicMock()),
        patch(
            "shared.security.token_encryption.decrypt_token",
            AsyncMock(return_value="plain_access_token"),
        ),
        patch("workers.tasks.analytics._get_connector", return_value=mock_connector),
        patch("workers.tasks.analytics._emit_analytics_synced", AsyncMock()),
    ):
        result = pull_platform_analytics.apply()

    assert result.successful(), result.result
    summary = result.result
    assert summary["fetched"] == 1
    assert summary["skipped"] == 0
    assert summary["org_count"] == 1

    mock_connector.fetch_analytics.assert_called_once()
    call_args = mock_connector.fetch_analytics.call_args
    # Third positional arg is the platform_post_id
    assert call_args.args[2] == post.platform_post_id

    # Verify the upsert was the third execute call
    upsert_call = mock_session.execute.call_args_list[2]
    upsert_sql_str = str(upsert_call.args[0])
    assert "post_analytics" in upsert_sql_str


def test_rate_limit_skips_remaining_posts_without_failing(celery_app):
    """When a connector returns rate_limited the task succeeds; remaining posts skipped."""
    org_id = uuid.uuid4()
    post1 = _make_post()
    post2 = _make_post()

    rate_limited_result = ConnectorResult.err(
        "rate_limited", "API rate limit hit", retry_after=3600
    )

    mock_session = _session_mock(
        _tenants_result(org_id),           # tenants query
        _posts_result([post1, post2]),     # posts query
        # No upsert: post1 is rate-limited, post2 is skipped
    )

    @asynccontextmanager
    async def mock_get_session():
        yield mock_session

    mock_connector = MagicMock()
    # First call → rate limited; second should never be called
    mock_connector.fetch_analytics = AsyncMock(return_value=rate_limited_result)

    with (
        patch("workers.tasks.analytics._init_db"),
        patch("workers.tasks.analytics.get_async_session", mock_get_session),
        patch("workers.tasks.analytics.set_rls_context", AsyncMock()),
        patch("redis.asyncio.from_url", return_value=AsyncMock(aclose=AsyncMock())),
        patch("shared.config.secrets.get_secret_provider", return_value=MagicMock()),
        patch(
            "shared.security.token_encryption.decrypt_token",
            AsyncMock(return_value="plain_access_token"),
        ),
        patch("workers.tasks.analytics._get_connector", return_value=mock_connector),
        patch("workers.tasks.analytics._emit_analytics_synced", AsyncMock()),
    ):
        result = pull_platform_analytics.apply()

    assert result.successful(), result.result
    summary = result.result
    assert summary["fetched"] == 0
    assert summary["skipped"] == 2   # post1 (rate-limited) + post2 (remainder skipped)

    # Connector was called for post1 only — post2 was skipped without a call.
    assert mock_connector.fetch_analytics.call_count == 1


def test_no_qualifying_posts_means_zero_fetched(celery_app):
    """When no posts fall within the 30-day window the connector is never called."""
    org_id = uuid.uuid4()

    mock_session = _session_mock(
        _tenants_result(org_id),   # tenants query
        _posts_result([]),         # posts query returns empty (simulates 30-day filter)
    )

    @asynccontextmanager
    async def mock_get_session():
        yield mock_session

    mock_connector = MagicMock()
    mock_connector.fetch_analytics = AsyncMock()

    with (
        patch("workers.tasks.analytics._init_db"),
        patch("workers.tasks.analytics.get_async_session", mock_get_session),
        patch("workers.tasks.analytics.set_rls_context", AsyncMock()),
        patch("redis.asyncio.from_url", return_value=AsyncMock(aclose=AsyncMock())),
        patch("shared.config.secrets.get_secret_provider", return_value=MagicMock()),
        patch(
            "shared.security.token_encryption.decrypt_token",
            AsyncMock(return_value="plain_access_token"),
        ),
        patch("workers.tasks.analytics._get_connector", return_value=mock_connector),
        patch("workers.tasks.analytics._emit_analytics_synced", AsyncMock()),
    ):
        result = pull_platform_analytics.apply()

    assert result.successful(), result.result
    summary = result.result
    assert summary["fetched"] == 0
    assert summary["skipped"] == 0
    assert summary["org_count"] == 1

    mock_connector.fetch_analytics.assert_not_called()
