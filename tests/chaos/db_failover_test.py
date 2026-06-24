"""db_failover_test.py — Chaos test: concurrent schedulers dispatch each post exactly once.

Guard under test
─────────────────
Layer 1 — FOR UPDATE SKIP LOCKED in _schedule_due_posts_async:
    When two instances of schedule_due_posts run concurrently against the same
    PostgreSQL database, only one transaction wins the row-level lock on each
    due post. The other instance skips locked rows and dispatches nothing for
    those posts.

This test uses a real PostgreSQL database (via the db_engine session fixture)
to prove the database-level guard works under genuine asyncio concurrency.
Mocking this guard would defeat the purpose — FOR UPDATE SKIP LOCKED is a
database-level mechanism that cannot be validated without a real transaction.

Requires: TEST_ADMIN_DATABASE_URL env var pointing to a live PostgreSQL instance.
"""
from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


# ── Helpers ────────────────────────────────────────────────────────────────────

_ORG_ID = uuid.uuid5(uuid.NAMESPACE_DNS, "chaos.test.scheduler.org")
_POST_ID = uuid.uuid5(uuid.NAMESPACE_DNS, "chaos.test.scheduler.post")
_ACCT_ID = uuid.uuid5(uuid.NAMESPACE_DNS, "chaos.test.scheduler.account")


@asynccontextmanager
async def _make_session(engine):
    """Yield a bare AsyncSession against *engine* (no autocommit)."""
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        yield session


async def _seed(engine) -> None:
    """Insert tenant, connected_account, and one due post into the test DB."""
    async with _make_session(engine) as s:
        await s.execute(
            text("""
                INSERT INTO tenants (id, name, is_active)
                VALUES (:id, 'chaos-scheduler-org', TRUE)
                ON CONFLICT (id) DO NOTHING
            """),
            {"id": str(_ORG_ID)},
        )
        await s.execute(
            text("SET LOCAL app.current_org_id = :oid"),
            {"oid": str(_ORG_ID)},
        )
        await s.execute(
            text("""
                INSERT INTO connected_accounts
                    (id, org_id, platform, platform_user_id, platform_username,
                     access_token_enc, refresh_token_enc, is_active)
                VALUES (:id, :org_id, 'instagram', 'chaos-uid', 'chaos-user',
                        '\\x00'::bytea, '\\x00'::bytea, TRUE)
                ON CONFLICT (id) DO NOTHING
            """),
            {"id": str(_ACCT_ID), "org_id": str(_ORG_ID)},
        )
        await s.execute(
            text("""
                INSERT INTO posts
                    (id, org_id, platform, body, status, scheduled_for,
                     retry_count, post_type, connected_account_id)
                VALUES (:id, :org_id, 'instagram', 'chaos scheduler test',
                        'scheduled', :sched, 0, 'original', :acct_id)
                ON CONFLICT (id) DO NOTHING
            """),
            {
                "id": str(_POST_ID),
                "org_id": str(_ORG_ID),
                "sched": datetime.now(UTC) - timedelta(seconds=30),
                "acct_id": str(_ACCT_ID),
            },
        )
        await s.commit()


async def _cleanup(engine) -> None:
    """Remove all seeded rows unconditionally."""
    async with _make_session(engine) as s:
        await s.execute(
            text("SET LOCAL app.current_org_id = :oid"),
            {"oid": str(_ORG_ID)},
        )
        await s.execute(
            text("DELETE FROM posts WHERE id = :id"), {"id": str(_POST_ID)}
        )
        await s.execute(
            text("DELETE FROM connected_accounts WHERE id = :id"),
            {"id": str(_ACCT_ID)},
        )
        await s.execute(
            text("DELETE FROM tenants WHERE id = :id"), {"id": str(_ORG_ID)}
        )
        await s.commit()


# ── Tests ──────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_skip_locked_prevents_double_dispatch(db_engine) -> None:
    """FOR UPDATE SKIP LOCKED: two concurrent scheduler instances dispatch each post once.

    Test flow
    ─────────
    1. Seed one due post for one org.
    2. Run _schedule_due_posts_async() twice concurrently via asyncio.gather,
       each using sessions from the real test DB.
    3. Assert publish_post.apply_async was called exactly once across both runs.
    """
    await _seed(db_engine)

    dispatched_post_ids: list[str] = []

    # Capture what Celery would dispatch without actually dispatching anything.
    def _capture(**kwargs):
        dispatched_post_ids.append(kwargs.get("post_id", ""))

    mock_apply = MagicMock(side_effect=lambda kwargs, queue: _capture(**kwargs))
    mock_publish_task = MagicMock()
    mock_publish_task.apply_async = mock_apply

    # Build a session factory that always uses the test engine.
    test_session_factory = async_sessionmaker(db_engine, expire_on_commit=False)

    @asynccontextmanager
    async def _test_get_session():
        async with test_session_factory() as session:
            yield session

    try:
        with (
            patch("workers.tasks.publishing._init_db"),
            patch("workers.tasks.publishing.publish_post", mock_publish_task),
            patch(
                "workers.tasks.publishing.get_async_session",
                side_effect=_test_get_session,
            ),
        ):
            from workers.tasks.publishing import _schedule_due_posts_async

            results = await asyncio.gather(
                _schedule_due_posts_async(),
                _schedule_due_posts_async(),
                return_exceptions=True,
            )

    finally:
        await _cleanup(db_engine)

    # Surface any unexpected exceptions before asserting counts.
    errors = [r for r in results if isinstance(r, Exception)]
    assert not errors, f"Scheduler raised unexpected exceptions: {errors}"

    total_dispatched = sum(
        r.get("dispatched", 0) for r in results if isinstance(r, dict)
    )
    assert total_dispatched == 1, (
        f"Expected exactly 1 dispatch for the due post, got {total_dispatched}. "
        f"Dispatched IDs: {dispatched_post_ids}. "
        "FOR UPDATE SKIP LOCKED must prevent both concurrent beat instances "
        "from dispatching the same post."
    )
    assert dispatched_post_ids.count(str(_POST_ID)) == 1, (
        f"Post {_POST_ID} dispatched {dispatched_post_ids.count(str(_POST_ID))} "
        "time(s); expected exactly 1."
    )


@pytest.mark.asyncio
async def test_skip_locked_sql_behavior(db_engine) -> None:
    """FOR UPDATE SKIP LOCKED at the SQL level: two concurrent transactions see at most 1 row.

    This test bypasses the full task machinery and exercises the raw SQL guard
    directly — the same query that schedule_due_posts uses. If this fails, the
    database or driver does not support SKIP LOCKED correctly.
    """
    await _seed(db_engine)

    try:
        # Two separate connections, each opening their own transaction.
        async with db_engine.connect() as conn_a, db_engine.connect() as conn_b:
            await conn_a.execute(
                text("SET LOCAL app.current_org_id = :oid"), {"oid": str(_ORG_ID)}
            )
            await conn_b.execute(
                text("SET LOCAL app.current_org_id = :oid"), {"oid": str(_ORG_ID)}
            )

            query = text("""
                SELECT id FROM posts
                WHERE org_id    = CAST(:org_id AS UUID)
                  AND status    = 'scheduled'
                  AND scheduled_for <= NOW()
                ORDER BY scheduled_for ASC
                LIMIT 50
                FOR UPDATE SKIP LOCKED
            """)

            # Run both queries concurrently — one must skip the locked row.
            rows_a, rows_b = await asyncio.gather(
                conn_a.execute(query, {"org_id": str(_ORG_ID)}),
                conn_b.execute(query, {"org_id": str(_ORG_ID)}),
            )

            ids_a = [str(r[0]) for r in rows_a.fetchall()]
            ids_b = [str(r[0]) for r in rows_b.fetchall()]

    finally:
        await _cleanup(db_engine)

    total = len(ids_a) + len(ids_b)
    assert total == 1, (
        f"Expected exactly 1 row across both concurrent SKIP LOCKED queries, "
        f"got {total} (conn_a={ids_a}, conn_b={ids_b}). "
        "PostgreSQL FOR UPDATE SKIP LOCKED is not working as expected."
    )
