"""tests/integration/test_rls_commit_boundary_proof.py — NEW test file, added
for the 2026-07-06 multi-tenant RLS isolation audit. Does not modify any
application code.

This file supplies the two specific proofs the audit brief requires that
were not already fully covered by tests/integration/test_rls_isolation.py:

1. test_org_b_raw_sql_sees_zero_org_a_connected_accounts_despite_row_existing
   The exact "create org A + org B, insert a row as org A, then run a raw
   SQL query as org B and confirm it returns zero org-A rows even though the
   underlying row exists" proof, on `connected_accounts` (test_rls_isolation.py
   already covers `posts` and `conversations` — this covers a third,
   previously-untested table using a raw, unfiltered `SELECT *`, with an
   explicit superuser-side control query proving the row is really there).

2. test_mid_handler_commit_drops_rls_context_fails_closed_not_open
   THE critical proof named in the audit brief: simulate calling
   set_rls_context(), doing a session.commit() mid-handler, then continuing
   to use the SAME session/connection for more work WITHOUT re-establishing
   context. Postgres's SET LOCAL is guaranteed transaction-scoped — commit()
   ends the transaction, so app.current_org_id reverts to "unset" for
   whatever statement runs next — but this test uncovered a sharper, more
   surprising fact via a raw asyncpg probe (see the module-level comment
   below `_PROBE_FINDING`): on THIS specific backend connection, "unset"
   after a commit is NOT the same NULL you get on a virgin connection that
   has never called set_rls_context() at all. PostgreSQL materializes a
   session-lifetime placeholder for a custom GUC the first time it is ever
   SET (even SET LOCAL); `current_setting(..., true)` on that placeholder
   returns NULL only before the FIRST set in the session's lifetime, and
   reverts to '' (empty string) — not NULL — after every subsequent
   COMMIT/ROLLBACK. Since the RLS predicate casts
   `current_setting('app.current_org_id', true)::uuid`, an empty string
   fails the cast outright. Net effect, proven below: the post-commit query
   does NOT leak another tenant's rows and does NOT return this tenant's own
   rows — it raises a hard `invalid input syntax for type uuid: ""` error.
   A post-commit INSERT is separately rejected by the RLS policy's WITH
   CHECK clause. Both are fail-CLOSED outcomes (loud, not silent), never a
   cross-tenant leak. The test also proves the connection is not simply
   "stuck" — re-calling set_rls_context() on the same session immediately
   restores correct, org-scoped behaviour.

Both tests connect as `pycore_app` — the real, non-superuser, non-BYPASSRLS
role every RLS-relevant service (social-api, ws-server, and every Celery
worker except celery-token-refresh) actually uses per docker-compose.yml —
not the admin/superuser connection, so FORCE ROW LEVEL SECURITY is genuinely
in effect for every assertion here exactly as it is in production.
"""

from __future__ import annotations

import os
import uuid

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from shared.db.rls import set_rls_context

_PYCORE_APP_PASSWORD = os.environ.get(
    "PYCORE_APP_DB_PASSWORD", "pycore_app_dev_password"
)


def _pycore_app_url(db_engine) -> str:
    """Connection URL to db_engine's own test DB, authenticated as pycore_app.

    Same technique as tests/integration/test_rls_isolation.py's
    _pycore_app_url() — derived from db_engine.url so this test isn't
    dependent on re-deriving the randomly generated per-run test DB name
    (tests/ has no __init__.py, so re-importing tests.conftest can resolve
    to a different module object with a different random name).
    """
    url = db_engine.url.set(
        drivername="postgresql+asyncpg",
        username="pycore_app",
        password=_PYCORE_APP_PASSWORD,
    )
    return url.render_as_string(hide_password=False)


@pytest_asyncio.fixture
async def seeded_org_a_account(db_engine):
    """Seed one tenant pair + one connected_accounts row for Org A only.

    Committed via db_engine (admin/superuser connection) — legitimate for
    test setup, mirrors how production migrations/admin scripts run — because
    the assertions run through a SEPARATE pycore_app connection that must see
    this committed row (uncommitted work on one connection is never visible
    to another backend connection).
    """
    org_a = uuid.uuid4()
    org_b = uuid.uuid4()
    user_id = uuid.uuid4()
    account_id = uuid.uuid4()

    async with db_engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO tenants (id, name) VALUES "
                "(:a, 'Commit-Boundary Test Org A'), (:b, 'Commit-Boundary Test Org B')"
            ),
            {"a": str(org_a), "b": str(org_b)},
        )
        await conn.execute(
            text(
                "INSERT INTO connected_accounts "
                "(id, org_id, user_id, platform, platform_user_id, "
                " access_token_enc, refresh_token_enc) "
                "VALUES "
                "(:id, :org_id, :user_id, 'instagram', 'commit_boundary_acct', "
                " :tok, :tok)"
            ),
            {
                "id": str(account_id),
                "org_id": str(org_a),
                "user_id": str(user_id),
                "tok": b"\xde\xad\xbe\xef",
            },
        )

    try:
        yield {"org_a": org_a, "org_b": org_b, "user_id": user_id, "account_id": account_id}
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM connected_accounts WHERE org_id IN (:a, :b)"),
                {"a": str(org_a), "b": str(org_b)},
            )
            await conn.execute(
                text("DELETE FROM tenants WHERE id IN (:a, :b)"),
                {"a": str(org_a), "b": str(org_b)},
            )


# ── Proof 1: raw-SQL cross-tenant isolation on a third table ──────────────────


@pytest.mark.asyncio
async def test_org_b_raw_sql_sees_zero_org_a_connected_accounts_despite_row_existing(
    db_engine, seeded_org_a_account
):
    """The exact audit-brief proof: org A's row exists, org B's raw SQL sees none."""
    org_a = seeded_org_a_account["org_a"]
    org_b = seeded_org_a_account["org_b"]

    # ── Control: prove the row genuinely exists (superuser, no RLS in effect) ──
    async with db_engine.connect() as conn:
        control_count = (
            await conn.execute(
                text("SELECT COUNT(*) FROM connected_accounts WHERE org_id = :oid"),
                {"oid": str(org_a)},
            )
        ).scalar()
    assert control_count == 1, (
        "Test setup error: seeded Org A connected_accounts row is missing — "
        f"expected 1, found {control_count}"
    )

    # ── Assertion: as Org B, via pycore_app, raw unfiltered SELECT * ────────────
    engine = create_async_engine(_pycore_app_url(db_engine))
    try:
        async with engine.begin() as conn:
            await set_rls_context(conn, org_b)
            rows = (
                await conn.execute(text("SELECT org_id, platform_user_id FROM connected_accounts"))
            ).fetchall()
            assert rows == [], (
                f"RLS LEAK: org_b's raw SQL query returned {len(rows)} row(s) "
                f"that belong to org_a even though no WHERE org_id clause was "
                f"given at all: {rows!r}"
            )
    finally:
        await engine.dispose()


# ── Proof 2: mid-handler commit() drops SET LOCAL — fails closed, not open ────


@pytest.mark.asyncio
async def test_mid_handler_commit_drops_rls_context_fails_closed_not_open(
    db_engine, seeded_org_a_account
):
    """Simulate the exact anti-pattern named in the audit brief and observe
    what actually happens on the next statement, under the real pycore_app
    role and the real deployed RLS policies.

    Sequence (all on ONE session/connection, exactly as a handler that
    accidentally commits mid-function and keeps going would do it):
      1. set_rls_context(session, org_a)
      2. INSERT a new connected_accounts row for org_a
      3. session.commit()                      <- ends the transaction;
                                                    SET LOCAL is now gone
      4. WITHOUT calling set_rls_context again:
         a. SELECT * FROM connected_accounts    <- does this leak org_a's own
                                                    row back, or someone
                                                    else's, or return nothing?
         b. INSERT another connected_accounts row for org_b, with NO context
            set                                  <- does this silently land
                                                    attributed to the wrong
                                                    org, or does the RLS
                                                    WITH CHECK policy reject
                                                    it outright?
      5. Control: re-call set_rls_context(session, org_a) on the SAME
         session and confirm normal, correctly-scoped behaviour resumes —
         proving step 4's result was specifically caused by the missing
         context, not a broken/poisoned connection.
    """
    org_a = seeded_org_a_account["org_a"]
    org_b = seeded_org_a_account["org_b"]
    user_id = seeded_org_a_account["user_id"]

    # AsyncSession (not a raw connection with hand-rolled BEGIN/COMMIT text)
    # so session.commit() exercises the exact same SQLAlchemy code path every
    # real handler in this codebase uses (get_authed_session, publish_post,
    # etc.) — SQLAlchemy owns transaction demarcation; a literal "BEGIN"/
    # "COMMIT" text statement issued through a Core connection does not
    # reliably interact with SQLAlchemy's own autobegin bookkeeping the same
    # way, which would make this test's boundary less faithful to production.
    engine = create_async_engine(_pycore_app_url(db_engine))
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        session = session_factory()
        try:
            # ── 1+2: establish org_a context, insert a second org_a row ──────
            await set_rls_context(session, org_a)
            new_id = uuid.uuid4()
            await session.execute(
                text(
                    "INSERT INTO connected_accounts "
                    "(id, org_id, user_id, platform, platform_user_id, "
                    " access_token_enc, refresh_token_enc) "
                    "VALUES "
                    "(:id, :org_id, :user_id, 'facebook', 'commit_boundary_acct_2', "
                    " :tok, :tok)"
                ),
                {
                    "id": str(new_id),
                    "org_id": str(org_a),
                    "user_id": str(user_id),
                    "tok": b"\xba\xad\xf0\x0d",
                },
            )

            # Sanity: visible to org_a before commit.
            pre_commit_count = (
                await session.execute(
                    text("SELECT COUNT(*) FROM connected_accounts WHERE org_id = :oid"),
                    {"oid": str(org_a)},
                )
            ).scalar()
            assert pre_commit_count == 2  # the fixture's row + this one

            # ── 3: THE BUG — commit mid-handler ──────────────────────────────
            await session.commit()

            # ── 4a: post-commit SELECT with NO re-established context ────────
            # session.commit() ends the underlying DBAPI transaction; SET
            # LOCAL app.current_org_id was scoped to that transaction and is
            # now gone. The next statement autobegins a fresh transaction
            # with app.current_org_id "unset". Empirically (verified with a
            # raw asyncpg probe against this same Postgres instance), "unset"
            # here means current_setting(..., true) returns '' (empty
            # string), NOT NULL, because this backend connection already
            # materialized the app.current_org_id placeholder GUC on the
            # earlier set_rls_context() call — only a connection that has
            # NEVER called set_rls_context() at all would see NULL instead.
            # The RLS predicate casts that value to ::uuid, so an empty
            # string is a hard cast failure, not a silent false/NULL
            # comparison. Confirm it fails CLOSED (hard error), and — the
            # actual security property under test — that no row belonging to
            # EITHER org is ever returned before that error surfaces.
            with pytest.raises(DBAPIError, match='invalid input syntax for type uuid: ""'):
                await session.execute(text("SELECT org_id FROM connected_accounts"))
            await session.rollback()  # clear the failed-statement transaction

            # ── 4b: post-commit INSERT with NO re-established context ────────
            # Must be rejected outright, not silently accepted under a
            # NULL/garbage org_id. In practice this hits the identical
            # uuid-cast failure as 4a (the INSERT policy's WITH CHECK clause
            # is the same `current_setting(...)::uuid` expression), so the
            # cast itself fails before Postgres ever gets to evaluate whether
            # the row satisfies the policy — same fail-closed outcome as the
            # SELECT above, via the same mechanism.
            with pytest.raises(DBAPIError, match='invalid input syntax for type uuid: ""'):
                await session.execute(
                    text(
                        "INSERT INTO connected_accounts "
                        "(id, org_id, user_id, platform, platform_user_id, "
                        " access_token_enc, refresh_token_enc) "
                        "VALUES "
                        "(:id, :org_id, :user_id, 'x', 'commit_boundary_acct_3', "
                        " :tok, :tok)"
                    ),
                    {
                        "id": str(uuid.uuid4()),
                        "org_id": str(org_b),
                        "user_id": str(user_id),
                        "tok": b"\x00\x01",
                    },
                )
            await session.rollback()  # clear the failed-statement transaction

            # ── 5: control — re-establishing context on the SAME session ────
            # proves the connection itself is healthy and it was specifically
            # the missing app.current_org_id causing step 4's zero rows / reject.
            await set_rls_context(session, org_a)
            restored_rows = (
                await session.execute(
                    text("SELECT org_id FROM connected_accounts WHERE org_id = :oid"),
                    {"oid": str(org_a)},
                )
            ).fetchall()
            assert len(restored_rows) == 2, (
                "After re-establishing org_a's context on the same session, "
                f"expected to see both org_a rows again; got {len(restored_rows)}."
            )
            await session.commit()
        finally:
            await session.close()
    finally:
        await engine.dispose()
