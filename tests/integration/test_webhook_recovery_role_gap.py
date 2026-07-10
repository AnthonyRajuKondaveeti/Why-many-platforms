"""tests/integration/test_webhook_recovery_role_gap.py — Webhook resilience
flow audit (2026-07-06). NEW TEST FILE. Does not modify any application code.

Why this test exists
─────────────────────
tests/celery-workers/test_webhook_recovery.py unit-tests _async_recover() /
_process_rows() thoroughly, but every DB call there is mocked (get_async_session
is patched to a fake context manager) — none of the existing tests run the
recovery worker's actual SELECT/UPDATE SQL against a real Postgres connection
authenticated as a real production DB role.

docker-compose.yml used to dispatch process_webhook_buffer onto inbox_queue,
which runs inside the celery-inbox container — whose DATABASE_URL connects as
pycore_app, not pycore_recovery (this was the KNOWN GAP the file originally
documented, then both docker-compose.yml's comments and
workers/tasks/webhook_recovery.py's own module docstring described the
consequence as the cross-tenant discovery query "return[ing] 0 rows").

FIXED: docker-compose.yml now gives process_webhook_buffer its own dedicated
queue (webhook_recovery_queue) and worker (celery-webhook-recovery), which
connects as pycore_recovery — see docker-compose.yml's celery-webhook-recovery
service and workers/celery/app.py's task_routes
("workers.tasks.webhook_recovery.*": {"queue": "webhook_recovery_queue"}).
celery-inbox only ever consumes inbox_queue and never receives this task.

This file verifies both the historical failure mode (empirically — tests 1-3
and 6 below) and the fix (tests 4, 5, and 7 below), by running the ACTUAL
SELECT_SQL and the ACTUAL _async_recover() from
workers/tasks/webhook_recovery.py (not a re-implementation) against the real
roles created by migration 022 (pycore_app / pycore_recovery / pycore_webhook).

Headline finding (see test_actual_select_sql_as_pycore_app_raises_permission_denied
below): the "0 rows" framing is WRONG for this specific table. It is the
correct description for the analogous token-refresh gap (see
tests/integration/test_token_refresh_e2e.py::test_pycore_token_role_sees_cross_tenant_row_pycore_app_does_not)
because connected_accounts IS in migration 022's `_APP_TABLES` grant list, so
pycore_app has ordinary SELECT there and RLS silently filters cross-tenant
rows to zero. webhook_buffer is explicitly EXCLUDED from `_APP_TABLES`
(migrations/versions/022_app_role_nobypassrls.py:85-86 — "webhook_buffer is
intentionally excluded"), so pycore_app has NO privilege on webhook_buffer at
all. Postgres checks table-level ACLs before evaluating row-security
policies, so the actual failure is a hard `permission denied for table
webhook_buffer` (SQLSTATE 42501) raised out of every SELECT_SQL execution —
not a filtered, successfully-empty result set.

Test matrix
───────────
1. test_grants_confirm_pycore_app_has_no_webhook_buffer_privilege
   Ground truth via has_table_privilege(): pycore_app has neither SELECT nor
   UPDATE on webhook_buffer; pycore_recovery has both, plus BYPASSRLS.

2. test_actual_select_sql_as_pycore_recovery_returns_row
   The literal SELECT_SQL constant, run as pycore_recovery with no
   app.current_org_id set, sees a cross-tenant seeded row.

3. test_actual_select_sql_as_pycore_app_raises_permission_denied
   THE CRUX TEST. Same SELECT_SQL, same seeded row, run as pycore_app
   (celery-inbox's real role) — raises permission-denied, does not silently
   return an empty list.

4. test_redis_down_at_receipt_falls_back_to_buffer_write
   (b) happy path, part 1: services/social_webhook/routers/meta.py's
   _handle_message, given a Redis client that raises ConnectionError on the
   dedup SETNX, writes a normalized row to webhook_buffer via the real
   pycore_webhook role (which needs its BYPASSRLS grant since no
   app.current_org_id is ever set on this path) and returns cleanly (no
   exception propagates — the webhook route must still answer 200).

5. test_end_to_end_recovery_drains_row_under_pycore_recovery_role
   (b) happy path, part 2: seeded buffer row -> _async_recover() run for
   real against DATABASE_URL=<pycore_recovery> and a real Redis -> row is
   marked processed=TRUE and replayed onto the real EventBus (Redis Stream)
   exactly once.

6. test_end_to_end_recovery_fails_hard_under_actual_celery_inbox_role
   Historical/defense-in-depth proof, NOT the current docker-compose
   config (see test 7): if process_webhook_buffer were ever dispatched
   under pycore_app (the bug as originally found), _async_recover() raises
   (does not return {"processed": 0} cleanly) and the buffer row is left
   completely untouched (still processed=FALSE). Kept as a regression guard
   in case queue/role wiring ever drifts back together.

7. test_docker_compose_routes_webhook_recovery_to_dedicated_pycore_recovery_worker
   Proves the actual FIX: parses the real docker-compose.yml and confirms
   celery-webhook-recovery (not celery-inbox) is the only service consuming
   webhook_recovery_queue, and that its DATABASE_URL connects as
   pycore_recovery — i.e. the KNOWN GAP tests 3/6 exercise can no longer
   happen in the committed deployment config.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

import shared.db.session as db_session_module

# Imported at module scope (collection time), NOT inside the test function.
# migrations/env.py:38-44 inserts services/social_api at the FRONT of sys.path
# every time Alembic migrations run (once per session, via the db_engine
# fixture below). services/social_api/services/__init__.py is a real regular
# package (business-logic services for that microservice), so once
# services/social_api out-ranks the repo root on sys.path, `import services`
# resolves to services/social_api/services instead of the repo-root services/
# package, and `services.social_webhook` becomes permanently unreachable via a
# fresh import for the rest of the process (regular packages block namespace
# fallback to later sys.path entries). Importing here, at collection time —
# before any fixture (and therefore before Alembic) has run — caches the
# correct module in sys.modules, which subsequent lookups hit before sys.path
# is ever consulted again. This is a test-file-only workaround; no
# application code is changed.
from services.social_webhook.routers.meta import _handle_message  # noqa: E402

_PYCORE_APP_PASSWORD = os.environ.get("PYCORE_APP_DB_PASSWORD", "pycore_app_dev_password")
_PYCORE_RECOVERY_PASSWORD = os.environ.get(
    "PYCORE_RECOVERY_DB_PASSWORD", "pycore_recovery_dev_password"
)
_PYCORE_WEBHOOK_PASSWORD = os.environ.get(
    "PYCORE_WEBHOOK_DB_PASSWORD", "pycore_webhook_dev_password"
)
# Dedicated DB index, mirrors tests/integration/test_token_refresh_e2e.py /
# test_audit_outbound_publish.py's convention of isolating test traffic from
# whatever else is using the shared tunnelled dev Redis.
_TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6380/15")


def _role_url(db_engine, role: str, password: str) -> str:
    """Build a connection URL to db_engine's own test DB, authenticated as *role*.

    Same technique as tests/integration/test_rls_isolation.py's
    _pycore_app_url() / test_token_refresh_e2e.py's _role_url(): derive
    host/port/database from db_engine.url so this test isn't dependent on
    re-deriving the randomly-generated test DB name.
    """
    url = db_engine.url.set(
        drivername="postgresql+asyncpg",
        username=role,
        password=password,
    )
    return url.render_as_string(hide_password=False)


# ── Fixtures ──────────────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def seeded_buffer_row(db_engine):
    """Insert one normalized-format, unprocessed webhook_buffer row.

    Committed via db_engine directly (admin/superuser connection — legitimate
    for test setup, mirrors how production migrations/admin scripts run),
    because the assertions run through SEPARATE connections (pycore_recovery /
    pycore_app engines) that must see this committed row.

    Payload shape matches exactly what services/social_webhook/routers/meta.py
    writes post payload-normalization-fix (see workers/tasks/webhook_recovery.py
    _REQUIRED_KEYS) so recovery treats it as a deliverable row, not a legacy
    dead-letter.
    """
    row_id = uuid.uuid4()
    org_id = uuid.uuid4()
    message_id = str(uuid.uuid4())
    payload = {
        "org_id": str(org_id),
        "platform": "instagram",
        "message_id": message_id,
        "sender_platform_id": "role-gap-sender-1",
        "sender_name": "Role Gap Test User",
        "thread_id": "role-gap-thread-1",
        "content": "hello from the role-gap audit test",
        "message_type": "dm",
        "received_at": "2026-07-06T00:00:00+00:00",
    }

    async with db_engine.begin() as conn:
        await conn.execute(
            text(
                "INSERT INTO webhook_buffer (id, org_id, platform, raw_payload) "
                "VALUES (:id, :org_id, :platform, CAST(:payload AS jsonb))"
            ),
            {
                "id": str(row_id),
                "org_id": str(org_id),
                "platform": "instagram",
                "payload": json.dumps(payload),
            },
        )

    try:
        yield {"row_id": row_id, "org_id": org_id, "message_id": message_id}
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM webhook_buffer WHERE id = :id"), {"id": str(row_id)}
            )


# ── Test 1: ground truth grants ────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_grants_confirm_pycore_app_has_no_webhook_buffer_privilege(db_engine):
    """pycore_app (celery-inbox's real role) has ZERO grants on webhook_buffer;
    pycore_recovery has SELECT+UPDATE and BYPASSRLS, exactly as migrations
    006/019/022 document.
    """
    async with db_engine.connect() as conn:
        app_select = await conn.scalar(
            text("SELECT has_table_privilege('pycore_app', 'webhook_buffer', 'SELECT')")
        )
        app_update = await conn.scalar(
            text("SELECT has_table_privilege('pycore_app', 'webhook_buffer', 'UPDATE')")
        )
        recovery_select = await conn.scalar(
            text("SELECT has_table_privilege('pycore_recovery', 'webhook_buffer', 'SELECT')")
        )
        recovery_update = await conn.scalar(
            text("SELECT has_table_privilege('pycore_recovery', 'webhook_buffer', 'UPDATE')")
        )
        bypass_rows = (
            await conn.execute(
                text(
                    "SELECT rolname, rolbypassrls FROM pg_roles "
                    "WHERE rolname IN ('pycore_app', 'pycore_recovery') ORDER BY rolname"
                )
            )
        ).fetchall()

    bypass = {row[0]: row[1] for row in bypass_rows}

    assert app_select is False, (
        "pycore_app must NOT have SELECT on webhook_buffer — migration 022's "
        "_APP_TABLES explicitly excludes it"
    )
    assert app_update is False, "pycore_app must NOT have UPDATE on webhook_buffer"
    assert recovery_select is True, "pycore_recovery must have SELECT on webhook_buffer (migration 006)"
    assert recovery_update is True, "pycore_recovery must have UPDATE on webhook_buffer (migration 006)"
    assert bypass.get("pycore_app") is False, "pycore_app must not have BYPASSRLS"
    assert bypass.get("pycore_recovery") is True, "pycore_recovery must have BYPASSRLS (migration 019)"


# ── Test 2: pycore_recovery sees the row ───────────────────────────────────────


@pytest.mark.asyncio
async def test_actual_select_sql_as_pycore_recovery_returns_row(db_engine, seeded_buffer_row):
    """The literal SELECT_SQL from workers/tasks/webhook_recovery.py, run as
    pycore_recovery with NO app.current_org_id set, sees the cross-tenant row.
    """
    from workers.tasks.webhook_recovery import SELECT_SQL, _MAX_RETRY_COUNT

    engine = create_async_engine(_role_url(db_engine, "pycore_recovery", _PYCORE_RECOVERY_PASSWORD))
    try:
        async with engine.connect() as conn:
            result = await conn.execute(SELECT_SQL, {"max_retries": _MAX_RETRY_COUNT})
            rows = result.fetchall()
    finally:
        await engine.dispose()

    ids = {str(row[0]) for row in rows}
    assert str(seeded_buffer_row["row_id"]) in ids, (
        "pycore_recovery (BYPASSRLS, migrations 006/019/022) failed to see the "
        "seeded cross-tenant row with no app.current_org_id set."
    )


# ── Test 3: THE CRUX TEST ───────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_actual_select_sql_as_pycore_app_raises_permission_denied(
    db_engine, seeded_buffer_row
):
    """THE CRUX TEST — independently verifies the KNOWN GAP claim in
    docker-compose.yml (celery-inbox comment) and does so precisely: it does
    NOT just confirm "the gap is real", it confirms the DOCUMENTED MECHANISM
    ("return 0 rows") is inaccurate for this table.

    Runs the exact SELECT_SQL constant under pycore_app — the role
    celery-inbox actually connects as, per docker-compose.yml's
    x-celery-common-env block (DATABASE_URL: postgresql+asyncpg://pycore_app:...).
    Because pycore_app has no grant at all on webhook_buffer (test 1 above),
    Postgres refuses the query at the ACL-check stage, before RLS is ever
    evaluated — this raises a DBAPIError (permission denied, SQLSTATE 42501),
    not an empty result set.
    """
    from workers.tasks.webhook_recovery import SELECT_SQL, _MAX_RETRY_COUNT

    engine = create_async_engine(_role_url(db_engine, "pycore_app", _PYCORE_APP_PASSWORD))
    try:
        with pytest.raises(DBAPIError) as excinfo:
            async with engine.connect() as conn:
                await conn.execute(SELECT_SQL, {"max_retries": _MAX_RETRY_COUNT})
    finally:
        await engine.dispose()

    message = str(excinfo.value).lower()
    sqlstate = getattr(excinfo.value.orig, "sqlstate", None)
    assert "permission denied" in message or sqlstate == "42501", (
        f"expected a permission-denied error under pycore_app, got: {excinfo.value!r}"
    )


# ── Test 4: Redis-down-at-receipt happy path ───────────────────────────────────


@pytest.mark.asyncio
async def test_minimal_repro_named_param_immediately_followed_by_pg_cast_fails_to_compile():
    """SECOND CRUX FINDING — a minimal, app-code-free reproduction.

    services/social_webhook/routers/meta.py:98 (and the byte-identical pattern
    in routers/telegram.py:203, routers/linkedin.py:241, and
    validators/dedup.py:80) writes the webhook_buffer fallback INSERT as:

        "VALUES (:org_id::uuid, :platform, :payload::jsonb)"

    SQLAlchemy's bind-parameter scanner does not treat ":name" immediately
    followed by "::cast" (no space) as a bind parameter at all here — with
    SQLAlchemy 2.0.50 + the asyncpg dialect, the literal text ":org_id::uuid"
    is sent to Postgres verbatim, which is not valid SQL syntax from
    Postgres's point of view (bind params are $1/$2/... for asyncpg, not
    ":name"). Every one of those four call sites raises
    asyncpg.exceptions.PostgresSyntaxError on every single invocation.

    This is reproduced here with ZERO application code and zero migrations —
    a bare SELECT against the admin "postgres" system database — to isolate
    it as a SQLAlchemy/asyncpg compilation issue, independent of anything
    schema- or role-related. The fix (not applied here — audit only) is a
    space before the cast (":org_id ::uuid") or CAST(:org_id AS uuid), both
    demonstrated working below.
    """
    engine = create_async_engine(
        "postgresql+asyncpg://postgres:postgres@localhost:5434/postgres",
        # Exact connect_args used by every webhook_buffer fallback engine in
        # the app (meta.py's _get_fallback_session_factory, dedup.py, etc.)
        connect_args={"statement_cache_size": 0, "prepared_statement_cache_size": 0},
    )
    try:
        async with engine.connect() as conn:
            # The exact broken shape (services/social_webhook/routers/meta.py:98).
            with pytest.raises(DBAPIError) as excinfo:
                await conn.execute(text("SELECT :x::uuid AS val"), {"x": str(uuid.uuid4())})
            assert "syntax error" in str(excinfo.value).lower()
            await conn.rollback()  # clear the aborted-transaction state before continuing

            # Two working alternatives, proving the fix is trivial (a space,
            # or CAST()) — included so the finding can't be dismissed as "the
            # DB doesn't support this at all".
            ok1 = (await conn.execute(text("SELECT :x ::uuid AS val"), {"x": str(uuid.uuid4())})).fetchone()
            ok2 = (await conn.execute(text("SELECT CAST(:x AS uuid) AS val"), {"x": str(uuid.uuid4())})).fetchone()
            assert ok1 is not None and ok2 is not None
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_redis_down_at_receipt_falls_back_to_buffer_write(db_engine):
    """(b) happy path, part 1 — regression guard for a FIXED bug (formerly
    documented here as "THE ACTUAL RESULT IS A SECOND, MORE SEVERE BUG",
    asserting `row is None` to prove the write silently failed).

    Expectation per services/social_webhook/routers/meta.py's own module
    docstring (lines 17-19): "If Redis is unavailable, fall back to
    webhook_buffer table and return 200." services/social_webhook/routers/
    meta.py:_handle_message, given a Redis client whose SETNX (dedup check)
    raises ConnectionError, is expected to write a normalized row to
    webhook_buffer.

    FORMERLY: it did NOT. meta.py:98's INSERT hit a SQL bug — SQLAlchemy +
    asyncpg does not parse ":name" immediately followed by "::cast" (no
    space) as a bind parameter, so ":org_id::uuid" was sent to Postgres
    verbatim and raised PostgresSyntaxError on every invocation.
    _handle_message's `except Exception as buf_exc: logger.error(...)`
    swallowed it silently, so the route still returned 200 (no retry-storm)
    but the message was lost, not buffered — strictly worse than the
    documented "stuck-but-recoverable buffer" gap.

    NOW: meta.py:_write_to_buffer uses `CAST(:org_id AS uuid)` instead of the
    bare `::uuid` suffix (see
    test_minimal_repro_named_param_immediately_followed_by_pg_cast_fails_to_compile
    above for the isolated proof both forms' behavior), and meta.py:_handle_message
    passes the already-normalized per-message fields (not the raw webhook
    body) into the buffer write. This test asserts the row is now actually
    persisted, with the exact normalized shape the recovery worker's
    _REQUIRED_KEYS check needs (workers/tasks/webhook_recovery.py:230) — so a
    future regression of either the SQL bug or the payload shape is caught
    here, not just in production.

    Still uses the REAL pycore_webhook role (not the admin connection) — this
    path never calls set_rls_context()/SET LOCAL app.current_org_id, relying
    entirely on pycore_webhook's BYPASSRLS grant to clear webhook_buffer's
    org_isolation policy's implicit WITH CHECK.
    """
    org_id = str(uuid.uuid4())
    message_id = str(uuid.uuid4())

    broken_redis = AsyncMock()
    broken_redis.set = AsyncMock(side_effect=aioredis.ConnectionError("redis down"))

    engine = create_async_engine(_role_url(db_engine, "pycore_webhook", _PYCORE_WEBHOOK_PASSWORD))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            # Does NOT raise — meta.py's own except Exception swallows the
            # SQL bug. This confirms the webhook route still answers 200
            # (no retry-storm to Meta) even though the write below failed.
            await _handle_message(
                platform="instagram",
                org_id=org_id,
                sender_id="role-gap-sender-2",
                sender_name="Buyer",
                message_id=message_id,
                thread_id="role-gap-thread-2",
                content="is this in stock?",
                redis_client=broken_redis,
                event_bus=MagicMock(),
                session=session,
                raw_payload={"raw": "unused_by_the_normalized_write_path"},
            )

        async with db_engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        "SELECT org_id, raw_payload, processed FROM webhook_buffer "
                        "WHERE raw_payload->>'message_id' = :mid"
                    ),
                    {"mid": message_id},
                )
            ).fetchone()
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM webhook_buffer WHERE raw_payload->>'message_id' = :mid"),
                {"mid": message_id},
            )
        await engine.dispose()

    assert row is not None, (
        "meta.py's webhook_buffer INSERT must land a row when Redis is down "
        "at receipt — the Redis-down 'last resort' must actually buffer the "
        "message, matching meta.py's own module docstring."
    )
    persisted_org_id, persisted_payload, persisted_processed = row
    assert str(persisted_org_id) == org_id
    assert persisted_processed is False

    payload = (
        json.loads(persisted_payload) if isinstance(persisted_payload, str) else persisted_payload
    )
    # Must carry the recovery worker's _REQUIRED_KEYS
    # (workers/tasks/webhook_recovery.py:230) so the row is delivered on
    # recovery instead of being discarded as a schema-mismatched "legacy" row.
    assert payload["message_id"] == message_id
    assert payload["sender_platform_id"] == "role-gap-sender-2"
    assert payload["thread_id"] == "role-gap-thread-2"
    assert payload["content"] == "is this in stock?"


# ── Tests 5 & 6: full _async_recover() end-to-end, both role configurations ────


@pytest_asyncio.fixture
async def _isolated_db_module_state():
    """Save/restore shared.db.session's module-level engine singleton.

    workers.tasks.webhook_recovery._async_recover() calls init_db() only when
    is_db_initialized() is False, and each test below needs to force a FRESH
    connection under a specific role, so the global must be reset before each
    test and the real state restored (old engine disposed) afterward so other
    tests in the same process aren't affected. Mirrors
    tests/integration/test_token_refresh_e2e.py's save/restore pattern.
    """
    saved_engine = db_session_module._engine
    saved_factory = db_session_module._session_factory
    db_session_module._engine = None
    db_session_module._session_factory = None
    try:
        yield
    finally:
        new_engine = db_session_module._engine
        db_session_module._engine = saved_engine
        db_session_module._session_factory = saved_factory
        if new_engine is not None:
            await new_engine.dispose()


@pytest.mark.asyncio
async def test_end_to_end_recovery_drains_row_under_pycore_recovery_role(
    db_engine, seeded_buffer_row, monkeypatch, _isolated_db_module_state,
):
    """(b) happy path, part 2 — CORRECT role.

    Real Postgres (as pycore_recovery) + real Redis. Runs the actual
    _async_recover() end-to-end: SELECT -> dedup check -> EventBus publish
    (real XADD) -> UPDATE processed=TRUE -> gauge set.
    """
    row_id = seeded_buffer_row["row_id"]
    org_id = seeded_buffer_row["org_id"]
    message_id = seeded_buffer_row["message_id"]

    db_url = _role_url(db_engine, "pycore_recovery", _PYCORE_RECOVERY_PASSWORD)
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("REDIS_URL", _TEST_REDIS_URL)

    dedup_key = f"dedup:instagram:{message_id}"
    stream_key = f"social.inbox.message_received:{org_id}"

    r = aioredis.from_url(_TEST_REDIS_URL)
    await r.delete(dedup_key)
    await r.delete(stream_key)
    await r.aclose()

    from workers.tasks.webhook_recovery import _async_recover

    result = await _async_recover()

    assert result["status"] == "ok", f"expected a clean sweep, got {result!r}"
    assert result["processed"] == 1, f"expected the seeded row processed, got {result!r}"
    assert result["failed"] == 0

    async with db_engine.connect() as conn:
        row = (
            await conn.execute(
                text("SELECT processed FROM webhook_buffer WHERE id = :id"),
                {"id": str(row_id)},
            )
        ).fetchone()
    assert row is not None and row[0] is True, "row must be marked processed=TRUE"

    r = aioredis.from_url(_TEST_REDIS_URL)
    try:
        length = await r.xlen(stream_key)
        assert length == 1, "recovery must replay exactly one event onto the real inbox stream"
    finally:
        await r.delete(dedup_key)
        await r.delete(stream_key)
        await r.aclose()


@pytest.mark.asyncio
async def test_end_to_end_recovery_fails_hard_under_actual_celery_inbox_role(
    db_engine, seeded_buffer_row, monkeypatch, _isolated_db_module_state,
):
    """(b) happy path, part 2 — historical/defense-in-depth proof, NOT the
    current docker-compose config (see
    test_docker_compose_routes_webhook_recovery_to_dedicated_pycore_recovery_worker
    below for a proof against the actual current wiring).

    Same seeded row, same real Redis, but DATABASE_URL is pinned directly to
    pycore_app — simulating the ORIGINAL bug, where process_webhook_buffer
    shared inbox_queue (and therefore celery-inbox's pycore_app role) with
    process_inbox_message. Confirms what would happen if that regression ever
    came back:
      1. _async_recover() does NOT return a clean {"processed": 0} summary —
         it raises, because SELECT_SQL itself is rejected by Postgres.
      2. The buffer row is left completely untouched (still processed=FALSE,
         retry_count unchanged) — the sweep never got far enough to even
         increment a retry counter.
    This documents the correction to the originally-suspected mechanism (see
    test 3 above / module docstring): failure, not silent zero-row success —
    and stays in the suite as a regression guard even though the real
    deployment no longer routes this task through pycore_app.
    """
    row_id = seeded_buffer_row["row_id"]

    db_url = _role_url(db_engine, "pycore_app", _PYCORE_APP_PASSWORD)
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("REDIS_URL", _TEST_REDIS_URL)

    from workers.tasks.webhook_recovery import _async_recover

    with pytest.raises(DBAPIError) as excinfo:
        await _async_recover()
    assert "permission denied" in str(excinfo.value).lower()

    async with db_engine.connect() as conn:
        row = (
            await conn.execute(
                text("SELECT processed, retry_count FROM webhook_buffer WHERE id = :id"),
                {"id": str(row_id)},
            )
        ).fetchone()
    assert row is not None
    processed, retry_count = row
    assert processed is False, "row must remain unprocessed — recovery never reached it"
    assert retry_count == 0, "retry_count must be untouched — the failure is pre-SELECT, not per-row"


# ── Test 7: docker-compose.yml itself now routes to pycore_recovery ────────────


def test_docker_compose_routes_webhook_recovery_to_dedicated_pycore_recovery_worker():
    """Regression guard for the FIXED docker-compose misconfiguration.

    Formerly, process_webhook_buffer was scheduled onto inbox_queue, served
    by celery-inbox, whose DATABASE_URL (x-celery-common-env) connects as
    pycore_app — the KNOWN GAP tests 3 and 6 above empirically reproduce.

    This test parses the ACTUAL docker-compose.yml (not a copy or a
    re-description of it) and asserts, structurally:
      1. celery-webhook-recovery exists, its --queues flag is exactly
         webhook_recovery_queue, and its DATABASE_URL connects as
         pycore_recovery.
      2. celery-inbox's --queues flag does NOT include
         webhook_recovery_queue, and its resolved DATABASE_URL (after
         YAML anchor/merge resolution of x-celery-common-env) is pycore_app,
         not pycore_recovery.
      3. No OTHER celery-* service's --queues flag includes
         webhook_recovery_queue either — the queue has exactly one consumer.

    If this ever regresses (e.g. someone merges webhook_recovery_queue back
    into celery-inbox's --queues, or removes celery-webhook-recovery's
    DATABASE_URL override), this test fails without needing a live worker —
    catching the misconfiguration at the same layer the original bug lived
    in (docker-compose.yml), not just at the role-grant layer tests 1-3
    already cover.
    """
    import yaml

    compose_path = Path(__file__).resolve().parent.parent.parent / "docker-compose.yml"
    with open(compose_path, encoding="utf-8") as f:
        compose = yaml.safe_load(f)

    services = compose["services"]
    assert "celery-webhook-recovery" in services, (
        "docker-compose.yml must define a dedicated celery-webhook-recovery "
        "service — process_webhook_buffer must not share celery-inbox's "
        "pycore_app role"
    )

    recovery_svc = services["celery-webhook-recovery"]
    recovery_command = recovery_svc["command"]
    assert "--queues=webhook_recovery_queue" in recovery_command, (
        f"celery-webhook-recovery must consume exactly webhook_recovery_queue, "
        f"got command: {recovery_command!r}"
    )
    recovery_db_url = recovery_svc["environment"]["DATABASE_URL"]
    assert recovery_db_url.startswith("postgresql+asyncpg://pycore_recovery:"), (
        f"celery-webhook-recovery must connect as pycore_recovery, "
        f"got DATABASE_URL={recovery_db_url!r}"
    )

    inbox_svc = services["celery-inbox"]
    inbox_command = inbox_svc["command"]
    assert "webhook_recovery_queue" not in inbox_command, (
        f"celery-inbox must NOT consume webhook_recovery_queue (that was the "
        f"original bug) — got command: {inbox_command!r}"
    )
    inbox_db_url = inbox_svc["environment"]["DATABASE_URL"]
    assert inbox_db_url.startswith("postgresql+asyncpg://pycore_app:"), (
        f"celery-inbox is expected to still connect as pycore_app (it has no "
        f"BYPASSRLS by design — this assertion documents the baseline the "
        f"bug depended on), got DATABASE_URL={inbox_db_url!r}"
    )

    # No other celery-* service should also claim webhook_recovery_queue —
    # the queue must have exactly one consumer.
    other_consumers = [
        name
        for name, svc in services.items()
        if name != "celery-webhook-recovery"
        and name.startswith("celery-")
        and "webhook_recovery_queue" in svc.get("command", "")
    ]
    assert other_consumers == [], (
        f"webhook_recovery_queue must have exactly one consumer "
        f"(celery-webhook-recovery), also found: {other_consumers}"
    )


# ── Tests 8 & 9: Telegram/LinkedIn buffer-write normalization (issue #6) ───────
#
# AUDIT FINDING (docs/audit/2026-Q3-audit.md, Flow 6, issue #6): Telegram's
# and LinkedIn's webhook_buffer fallback writes stored the raw, unnormalized
# platform payload (the full Telegram `update` object / the full LinkedIn
# webhook body) instead of the pre-extracted per-message fields meta.py
# already normalizes. workers/tasks/webhook_recovery.py's _REQUIRED_KEYS
# check (message_id/sender_platform_id/thread_id/content) does not exist at
# the top level of either raw shape, so every such row was silently
# discarded as a "legacy" pre-normalization row and never delivered — even
# though the SQL write itself (issue #4) succeeded.
#
# These two tests exercise the REAL router functions
# (receive_telegram_webhook / _handle_event) end-to-end against real
# Postgres (webhook_buffer write) and real Redis (recovery's dedup check +
# EventBus XADD replay) — not a re-implementation of the normalization logic.


class _FakeAppState:
    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)


class _FakeApp:
    def __init__(self, state: _FakeAppState):
        self.state = state


class _FakeTelegramRequest:
    """Minimal stand-in for starlette.Request — only the attributes/methods
    services/social_webhook/routers/telegram.py:receive_telegram_webhook
    actually touches: .headers.get(...), await .body(), .app.state.*
    """

    def __init__(self, headers: dict[str, str], body: bytes, app_state: _FakeAppState):
        self.headers = headers
        self._body = body
        self.app = _FakeApp(app_state)

    async def body(self) -> bytes:
        return self._body


@pytest.mark.asyncio
async def test_telegram_buffer_write_normalized_and_delivered_by_recovery(
    db_engine, monkeypatch, _isolated_db_module_state,
):
    """Telegram Redis-down → webhook_buffer write is normalized → recovery
    worker actually delivers it (does not discard as 'legacy').
    """
    from services.social_webhook.routers.telegram import receive_telegram_webhook
    from services.social_webhook.settings import Settings

    org_id = str(uuid.uuid4())
    update_id = 987654321
    tg_message_id = 42
    chat_id = 555111
    sender_tg_id = 777222

    update_body = {
        "update_id": update_id,
        "message": {
            "message_id": tg_message_id,
            "date": 1_700_000_000,
            "chat": {"id": chat_id},
            "from": {"id": sender_tg_id, "first_name": "Ada"},
            "text": "is this in stock?",
        },
    }

    secret = "test-telegram-secret"
    broken_redis = AsyncMock()
    broken_redis.set = AsyncMock(side_effect=aioredis.ConnectionError("redis down"))

    # telegram.py caches its fallback engine/session-factory at module scope
    # (services/social_webhook/routers/telegram.py:180-191) — reset it so
    # this test doesn't reuse a stale engine bound to a different role/DB
    # from an earlier test in this process.
    import services.social_webhook.routers.telegram as telegram_module
    _saved_tg_engine = telegram_module._fallback_engine
    _saved_tg_factory = telegram_module._fallback_session_factory
    telegram_module._fallback_engine = None
    telegram_module._fallback_session_factory = None

    webhook_db_url = _role_url(db_engine, "pycore_webhook", _PYCORE_WEBHOOK_PASSWORD)
    app_state = _FakeAppState(
        telegram_webhook_secret=secret,
        redis=broken_redis,
        event_bus=MagicMock(),
        settings=Settings(
            redis_url=_TEST_REDIS_URL,
            database_url=webhook_db_url,
            event_bus_url=_TEST_REDIS_URL,
            instagram_app_secret="unused-in-this-test",
            meta_webhook_verify_token="unused-in-this-test",
            telegram_webhook_secret=secret,
        ),
    )
    fake_request = _FakeTelegramRequest(
        headers={
            "X-Telegram-Bot-Api-Secret-Token": secret,
            "content-type": "application/json",
        },
        body=json.dumps(update_body).encode(),
        app_state=app_state,
    )

    expected_message_id = f"{org_id}:{update_id}"
    try:
        response = await receive_telegram_webhook(org_id=org_id, request=fake_request)
        assert response.status_code == 200

        async with db_engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        "SELECT id, org_id, raw_payload, processed FROM webhook_buffer "
                        "WHERE raw_payload->>'message_id' = :mid"
                    ),
                    {"mid": expected_message_id},
                )
            ).fetchone()
        assert row is not None, "telegram webhook_buffer write must land a row"
        row_id, persisted_org_id, persisted_payload, persisted_processed = row
        assert str(persisted_org_id) == org_id
        assert persisted_processed is False

        payload = (
            json.loads(persisted_payload) if isinstance(persisted_payload, str) else persisted_payload
        )
        # The exact _REQUIRED_KEYS check from workers/tasks/webhook_recovery.py:230.
        assert payload["message_id"] == expected_message_id
        assert payload["sender_platform_id"] == str(sender_tg_id)
        assert payload["thread_id"] == str(chat_id)
        assert payload["content"] == "is this in stock?"

        # ── Now prove the recovery worker actually DELIVERS this row ────────
        recovery_db_url = _role_url(db_engine, "pycore_recovery", _PYCORE_RECOVERY_PASSWORD)
        monkeypatch.setenv("DATABASE_URL", recovery_db_url)
        monkeypatch.setenv("REDIS_URL", _TEST_REDIS_URL)

        dedup_key = f"dedup:telegram:{expected_message_id}"
        stream_key = f"social.inbox.message_received:{org_id}"
        r = aioredis.from_url(_TEST_REDIS_URL)
        await r.delete(dedup_key)
        await r.delete(stream_key)
        await r.aclose()

        from workers.tasks.webhook_recovery import _async_recover

        result = await _async_recover()
        assert result["processed"] == 1, (
            f"expected the telegram row to be delivered, not discarded as "
            f"'legacy' — got {result!r}"
        )
        assert result["skipped"] == 0, (
            f"a skip here means the row was discarded as a schema-mismatched "
            f"'legacy' row — got {result!r}"
        )

        r = aioredis.from_url(_TEST_REDIS_URL)
        try:
            length = await r.xlen(stream_key)
            assert length == 1, "recovery must replay exactly one event onto the real inbox stream"
        finally:
            await r.delete(dedup_key)
            await r.delete(stream_key)
            await r.aclose()
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM webhook_buffer WHERE raw_payload->>'message_id' = :mid"),
                {"mid": expected_message_id},
            )
        if telegram_module._fallback_engine is not None:
            await telegram_module._fallback_engine.dispose()
        telegram_module._fallback_engine = _saved_tg_engine
        telegram_module._fallback_session_factory = _saved_tg_factory


@pytest.mark.asyncio
async def test_linkedin_buffer_write_normalized_and_delivered_by_recovery(
    db_engine, monkeypatch, _isolated_db_module_state,
):
    """LinkedIn Redis-down → webhook_buffer write is normalized → recovery
    worker actually delivers it (does not discard as 'legacy').
    """
    from services.social_webhook.routers.linkedin import _handle_event

    org_id = str(uuid.uuid4())
    message_id = f"urn:li:comment:{uuid.uuid4()}"
    thread_id = "urn:li:activity:role-gap-li-post"
    sender_id = "role-gap-li-actor"

    broken_redis = AsyncMock()

    # is_duplicate() (services/social_webhook/validators/dedup.py:45) calls
    # redis_client.set(key, ..., nx=True, ...) internally — raise the same
    # connection error class _handle_event's except clause expects.
    broken_redis.set = AsyncMock(side_effect=aioredis.ConnectionError("redis down"))

    engine = create_async_engine(_role_url(db_engine, "pycore_webhook", _PYCORE_WEBHOOK_PASSWORD))
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with factory() as session:
            await _handle_event(
                org_id=org_id,
                sender_id=sender_id,
                message_id=message_id,
                thread_id=thread_id,
                content="is this in stock?",
                redis_client=broken_redis,
                event_bus=MagicMock(),
                raw_payload={"events": ["full raw LinkedIn body — unused by the normalized write path"]},
                session=session,
            )

        async with db_engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        "SELECT org_id, raw_payload, processed FROM webhook_buffer "
                        "WHERE raw_payload->>'message_id' = :mid"
                    ),
                    {"mid": message_id},
                )
            ).fetchone()
        assert row is not None, "linkedin webhook_buffer write must land a row"
        persisted_org_id, persisted_payload, persisted_processed = row
        assert str(persisted_org_id) == org_id
        assert persisted_processed is False

        payload = (
            json.loads(persisted_payload) if isinstance(persisted_payload, str) else persisted_payload
        )
        assert payload["message_id"] == message_id
        assert payload["sender_platform_id"] == sender_id
        assert payload["thread_id"] == thread_id
        assert payload["content"] == "is this in stock?"

        # ── Now prove the recovery worker actually DELIVERS this row ────────
        recovery_db_url = _role_url(db_engine, "pycore_recovery", _PYCORE_RECOVERY_PASSWORD)
        monkeypatch.setenv("DATABASE_URL", recovery_db_url)
        monkeypatch.setenv("REDIS_URL", _TEST_REDIS_URL)

        dedup_key = f"dedup:linkedin:{message_id}"
        stream_key = f"social.inbox.message_received:{org_id}"
        r = aioredis.from_url(_TEST_REDIS_URL)
        await r.delete(dedup_key)
        await r.delete(stream_key)
        await r.aclose()

        from workers.tasks.webhook_recovery import _async_recover

        result = await _async_recover()
        assert result["processed"] == 1, (
            f"expected the linkedin row to be delivered, not discarded as "
            f"'legacy' — got {result!r}"
        )
        assert result["skipped"] == 0, (
            f"a skip here means the row was discarded as a schema-mismatched "
            f"'legacy' row — got {result!r}"
        )

        r = aioredis.from_url(_TEST_REDIS_URL)
        try:
            length = await r.xlen(stream_key)
            assert length == 1, "recovery must replay exactly one event onto the real inbox stream"
        finally:
            await r.delete(dedup_key)
            await r.delete(stream_key)
            await r.aclose()
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM webhook_buffer WHERE raw_payload->>'message_id' = :mid"),
                {"mid": message_id},
            )
        await engine.dispose()
