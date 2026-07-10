"""test_rls_isolation.py — Live proof that RLS actually isolates tenants.

Fixes verified here (docs/audit/2026-Q3-audit.md, Flow 5, issues #1/#2):

1. Application services no longer connect as a Postgres superuser. Migration
   022 creates `pycore_app` — NOSUPERUSER, NOBYPASSRLS. Superusers
   unconditionally bypass RLS regardless of policy; a non-superuser,
   non-BYPASSRLS role does not.
2. `conversations` (created without RLS in migration 016) now has
   ENABLE + FORCE ROW LEVEL SECURITY and standard org-scoped policies
   (migration 023).

This test seeds two tenants directly via the test session's admin connection
(``db_engine`` — a superuser, used here only for setup, exactly as
production migrations/admin scripts legitimately run as a superuser), then
opens a SEPARATE connection authenticated as ``pycore_app`` — the same
non-superuser, non-BYPASSRLS role the real application now uses — and proves
that querying as Org B returns zero Org A rows from both ``posts`` and
``conversations``, even though the underlying rows exist.

Requires PYCORE_APP_DB_PASSWORD to match whatever migration 022 set for
pycore_app in the test database (both default to the same dev-only value
when ENVIRONMENT=development, so this works out of the box locally/in CI
without extra configuration).
"""

from __future__ import annotations

import os
import uuid

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from shared.db.rls import set_rls_context

_PYCORE_APP_PASSWORD = os.environ.get(
    "PYCORE_APP_DB_PASSWORD", "pycore_app_dev_password"
)


def _pycore_app_url(db_engine) -> str:
    """Build a connection URL to db_engine's own test DB, as pycore_app.

    Derived from db_engine.url directly (host/port/database — whatever this
    session's fixture actually created and migrated) rather than
    reconstructing it from separately-imported module constants: tests/ has
    no __init__.py, so `import tests.conftest` and pytest's own conftest
    auto-loading can resolve to two different module objects with
    independently-computed random test-DB names. Only the credentials
    differ from the admin connection.
    """
    url = db_engine.url.set(
        drivername="postgresql+asyncpg",
        username="pycore_app",
        password=_PYCORE_APP_PASSWORD,
    )
    return url.render_as_string(hide_password=False)


@pytest_asyncio.fixture
async def seeded_two_orgs(db_engine):
    """Seed one tenant + one post + one conversation for Org A only.

    Uses db_engine (admin/superuser connection), committed — not the
    rollback-per-test db_connection/db_session fixtures — because the
    assertions run through a SEPARATE, independently-opened pycore_app
    connection (a different backend connection entirely) that must see
    this data, and uncommitted work in one connection's transaction is
    never visible to another connection.

    org_ids are freshly random (not the deterministic make_org_id factory)
    specifically because this fixture commits: several test functions in
    this module share the one session-scoped test database, so committed
    rows must not collide on a deterministic primary key across them.
    Explicit teardown deletes what it inserted so tests stay independent.
    """
    org_a = uuid.uuid4()
    org_b = uuid.uuid4()

    async with db_engine.begin() as conn:
        await conn.execute(
            text("INSERT INTO tenants (id, name) VALUES (:a, 'RLS Test Org A'), (:b, 'RLS Test Org B')"),
            {"a": str(org_a), "b": str(org_b)},
        )
        await conn.execute(
            text(
                "INSERT INTO posts (id, org_id, platform, body, status, created_at, updated_at) "
                "VALUES (:id, :org_id, 'facebook', 'org A secret post', 'draft', now(), now())"
            ),
            {"id": str(uuid.uuid4()), "org_id": str(org_a)},
        )
        await conn.execute(
            text(
                "INSERT INTO conversations "
                "(id, org_id, platform, contact_platform_id, contact_name, "
                " last_message_at, last_message_body, last_message_direction, unread_count) "
                "VALUES (:id, :org_id, 'facebook', 'contactA', 'Contact A', "
                " now(), 'org A secret message', 'inbound', 0)"
            ),
            {"id": str(uuid.uuid4()), "org_id": str(org_a)},
        )

    try:
        yield org_a, org_b
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(text("DELETE FROM conversations WHERE org_id = :a"), {"a": str(org_a)})
            await conn.execute(text("DELETE FROM posts WHERE org_id = :a"), {"a": str(org_a)})
            await conn.execute(
                text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                {"a": str(org_a), "b": str(org_b)},
            )


@pytest.mark.asyncio
async def test_org_b_sees_zero_org_a_posts(db_engine, seeded_two_orgs):
    """Querying `posts` as Org B, via pycore_app, must return zero Org A rows."""
    _, org_b = seeded_two_orgs

    engine = create_async_engine(_pycore_app_url(db_engine))
    try:
        async with engine.begin() as conn:
            await set_rls_context(conn, org_b)
            result = await conn.execute(text("SELECT org_id, body FROM posts"))
            rows = result.fetchall()
            assert rows == [], (
                f"RLS leak: Org B's session returned {len(rows)} row(s) from "
                f"`posts` that belong to another org: {rows!r}"
            )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_org_b_sees_zero_org_a_conversations(db_engine, seeded_two_orgs):
    """Querying `conversations` as Org B, via pycore_app, must return zero Org A rows.

    This is the specific regression test for migration 023 — conversations
    was created in migration 016 with no RLS at all, so before that
    migration this assertion would fail (Org A's conversation would leak).
    """
    _, org_b = seeded_two_orgs

    engine = create_async_engine(_pycore_app_url(db_engine))
    try:
        async with engine.begin() as conn:
            await set_rls_context(conn, org_b)
            result = await conn.execute(
                text("SELECT org_id, last_message_body FROM conversations")
            )
            rows = result.fetchall()
            assert rows == [], (
                f"RLS leak: Org B's session returned {len(rows)} row(s) from "
                f"`conversations` that belong to another org: {rows!r}"
            )
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_org_a_still_sees_its_own_rows(db_engine, seeded_two_orgs):
    """Sanity check: pycore_app + RLS must not also block legitimate same-org reads."""
    org_a, _ = seeded_two_orgs

    engine = create_async_engine(_pycore_app_url(db_engine))
    try:
        async with engine.begin() as conn:
            await set_rls_context(conn, org_a)
            posts = (await conn.execute(text("SELECT body FROM posts"))).fetchall()
            convos = (
                await conn.execute(text("SELECT last_message_body FROM conversations"))
            ).fetchall()
            assert [r[0] for r in posts] == ["org A secret post"]
            assert [r[0] for r in convos] == ["org A secret message"]
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_pycore_app_is_not_superuser_and_cannot_bypass_rls(db_engine):
    """Guard against silently reverting to a superuser/BYPASSRLS connection."""
    async with db_engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT rolsuper, rolbypassrls FROM pg_roles WHERE rolname = 'pycore_app'"
            )
        )
        row = result.fetchone()
        assert row is not None, "pycore_app role does not exist — did migration 022 run?"
        rolsuper, rolbypassrls = row
        assert rolsuper is False, "pycore_app must not be a superuser"
        assert rolbypassrls is False, "pycore_app must not have BYPASSRLS"
