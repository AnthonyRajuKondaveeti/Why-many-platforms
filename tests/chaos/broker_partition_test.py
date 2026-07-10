"""broker_partition_test.py — Chaos test: double-publish guard under worker crash.

Guards under test
─────────────────
Layer 2 — Redis NX lock (lock:publish:{post_id}, EX 300):
    Only one worker may hold the lock at a time. A second concurrent invocation
    finds the lock occupied and returns ``skipped_locked`` without calling the
    platform connector.

Layer 3 — Status re-check after lock acquisition:
    If a prior run crashed after writing status=PUBLISHING but before the
    connector returned, the post is left in PUBLISHING state. The next retry
    sees ``PUBLISHING != SCHEDULED`` and returns ``skipped_publishing`` without
    calling the connector.

Together these two layers guarantee: even if a worker is SIGKILL'd mid-publish,
the post is never published twice.
"""
from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


_POST_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
_ORG_ID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"


# ── Helpers ────────────────────────────────────────────────────────────────────

def _mock_post(status: str) -> MagicMock:
    post = MagicMock()
    post.id = uuid.UUID(_POST_ID)
    post.org_id = uuid.UUID(_ORG_ID)
    # Plain string so hasattr(post.status, 'value') is False — matches the
    # guard: ``status_val = post.status.value if hasattr(...) else post.status``
    post.status = status
    post.connected_account_id = uuid.uuid4()
    return post


def _mock_session_ctx(post: MagicMock) -> MagicMock:
    """Async context manager that yields a session returning *post* on execute."""
    select_result = MagicMock()
    select_result.scalar_one_or_none.return_value = post

    session = AsyncMock()
    session.execute = AsyncMock(return_value=select_result)
    session.commit = AsyncMock()

    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=session)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return ctx


def _mock_celery_task(retries: int = 0) -> MagicMock:
    task = MagicMock()
    task.request = MagicMock()
    task.request.retries = retries
    return task


# ── Tests ──────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_publishing_status_blocks_connector_call() -> None:
    """Layer 3: post left in PUBLISHING after crash → connector never called on retry.

    Scenario
    ────────
    1. Worker A sets status=PUBLISHING then is SIGKILL'd.
    2. Redis lock EX expires (300 s) — lock is released.
    3. Worker B retries the task. DB shows status=PUBLISHING.
    4. Layer 3 re-check: PUBLISHING != SCHEDULED → return skipped, no connector call.
    """
    fakeredis = pytest.importorskip("fakeredis", reason="fakeredis not installed")
    import fakeredis.aioredis as fakeredis_aio

    connector_call = AsyncMock()

    with (
        patch("workers.tasks.publishing.aioredis.from_url",
              return_value=fakeredis_aio.FakeRedis()),
        patch("workers.tasks.publishing.get_async_session",
              return_value=_mock_session_ctx(_mock_post("publishing"))),
        patch("workers.tasks.publishing.set_rls_context", new_callable=AsyncMock),
        patch("workers.tasks.publishing._get_connector") as mock_connector_factory,
    ):
        mock_connector_factory.return_value.publish_post = connector_call
        mock_connector_factory.return_value.reply = connector_call

        from workers.tasks.publishing import _publish_post_async

        result = await _publish_post_async(
            _mock_celery_task(retries=1),
            post_id=_POST_ID,
            org_id=_ORG_ID,
        )

    assert result["status"] == "skipped_publishing", (
        f"Layer 3 guard must skip when status=PUBLISHING; got {result['status']!r}."
    )
    connector_call.assert_not_called(), (
        "Connector MUST NOT be called when post is already PUBLISHING — "
        "this would cause a double-publish."
    )


@pytest.mark.asyncio
async def test_redis_lock_blocks_second_concurrent_worker() -> None:
    """Layer 2: pre-occupied Redis NX lock → second worker returns skipped_locked.

    Scenario
    ────────
    1. Worker A acquires lock:publish:{post_id} (NX EX 300).
    2. Worker B tries to acquire the same lock — NX fails → returns skipped_locked.
    3. Connector is never called by Worker B.
    """
    pytest.importorskip("fakeredis", reason="fakeredis not installed")
    import fakeredis.aioredis as fakeredis_aio

    shared_redis = fakeredis_aio.FakeRedis()
    # Pre-seed the lock as if Worker A already holds it.
    lock_key = f"lock:publish:{_POST_ID}".encode()
    await shared_redis.set(lock_key, b"1", nx=True, ex=300)

    connector_call = AsyncMock()

    with (
        patch("workers.tasks.publishing.aioredis.from_url",
              return_value=shared_redis),
        patch("workers.tasks.publishing.get_async_session",
              return_value=_mock_session_ctx(_mock_post("scheduled"))),
        patch("workers.tasks.publishing.set_rls_context", new_callable=AsyncMock),
        patch("workers.tasks.publishing._get_connector") as mock_connector_factory,
    ):
        mock_connector_factory.return_value.publish_post = connector_call

        from workers.tasks.publishing import _publish_post_async

        result = await _publish_post_async(
            _mock_celery_task(retries=0),
            post_id=_POST_ID,
            org_id=_ORG_ID,
        )

    assert result["status"] == "skipped_locked", (
        f"Redis NX lock must block second worker; got {result['status']!r}."
    )
    connector_call.assert_not_called()


@pytest.mark.asyncio
async def test_finally_block_always_releases_lock() -> None:
    """Redis lock is released in the finally block even when an exception is raised.

    Scenario
    ────────
    1. Worker acquires lock, then DB raises an unexpected exception.
    2. finally block runs: lock is deleted.
    3. A subsequent call can acquire the lock again (no deadlock).
    """
    pytest.importorskip("fakeredis", reason="fakeredis not installed")
    import fakeredis.aioredis as fakeredis_aio

    shared_redis = fakeredis_aio.FakeRedis()
    lock_key = f"lock:publish:{_POST_ID}".encode()

    crash_session = MagicMock()
    crash_session.__aenter__ = AsyncMock(side_effect=RuntimeError("DB exploded"))
    crash_session.__aexit__ = AsyncMock(return_value=False)

    with (
        patch("workers.tasks.publishing.aioredis.from_url",
              return_value=shared_redis),
        patch("workers.tasks.publishing.get_async_session",
              return_value=crash_session),
        patch("workers.tasks.publishing.set_rls_context", new_callable=AsyncMock),
    ):
        from workers.tasks.publishing import _publish_post_async

        with pytest.raises(RuntimeError, match="DB exploded"):
            await _publish_post_async(
                _mock_celery_task(),
                post_id=_POST_ID,
                org_id=_ORG_ID,
            )

    # After the crash, the lock must be gone — next attempt can acquire it.
    remaining_ttl = await shared_redis.ttl(lock_key)
    assert remaining_ttl == -2, (  # -2 means key does not exist
        f"Lock key still present (TTL={remaining_ttl}) after finally block ran. "
        "A crashed worker must release the lock so the post can be retried."
    )
