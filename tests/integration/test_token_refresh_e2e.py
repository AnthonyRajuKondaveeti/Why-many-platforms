"""tests/integration/test_token_refresh_e2e.py — End-to-end test for the OAuth
token refresh sweep (workers/tasks/token.py), added for the token-refresh-flow
audit (2026-07-06).

NEW TEST FILE. Does not modify any application code.

Why this test exists
─────────────────────
tests/celery-workers/test_token_refresh_queue.py already unit-tests
_do_refresh()/_refresh_account() thoroughly, but every DB interaction there is
mocked (get_async_session is patched to a fake context manager). None of the
existing tests actually run the cross-tenant discovery query
(_async_refresh()) or the per-org query (_refresh_org()) against a real
Postgres connection authenticated as the production DB role
(``pycore_token``) that docker-compose.yml wires up for the
celery-token-refresh container. That is exactly the part the audit needed
verified independently: does the ``pycore_token`` role's BYPASSRLS grant
(migrations 020 + 022) actually let the discovery query in
_async_refresh() see rows across tenants, the way workers/tasks/token.py's
own module docstring (lines 30-37) claims?

Test 1 (happy path, end-to-end):
  - Seeds one real ConnectedAccount row (facebook, expires in 20 min) in the
    session's throwaway Postgres DB.
  - Points shared.db.session's global engine at the SAME database, but
    authenticated as pycore_token (exactly as docker-compose.yml's
    celery-token-refresh service does), so the code under test queries the
    DB using the real production role for this flow.
  - Uses a real Redis instance for the per-account refresh lock (no mocking
    of shared.db.rls.set_rls_context or the lock logic).
  - Mocks ONLY the outbound HTTP call to the (simulated) Facebook token
    endpoint (patches httpx.AsyncClient.get) — everything else
    (_async_refresh -> _refresh_org -> _refresh_account -> _do_refresh) runs
    for real.
  - Asserts the DB row was updated with a new, re-encryptable access token
    and a pushed-out expires_at.

Test 2 (role verification):
  - Runs the exact discovery query shape from _async_refresh() as both
    pycore_token (BYPASSRLS) and pycore_app (NOBYPASSRLS, migration 022 —
    the role the OTHER shared celery workers use) against the same seeded
    row, with no app.current_org_id set (mirrors the real pre-org-context
    state _async_refresh() runs in). Confirms pycore_token sees the row and
    pycore_app does not — i.e. wiring celery-token-refresh to the wrong role
    (as docker-compose.yml's own comments describe happening to
    celery-inbox/process_webhook_buffer for a different queue) would make
    this sweep silently process 0 accounts, exactly like the webhook-buffer
    bug.
"""

from __future__ import annotations

import os
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

import shared.db.session as db_session_module
from shared.security.token_encryption import decrypt_token, encrypt_token

_REPO_ROOT = str(Path(__file__).resolve().parent.parent.parent)
_SOCIAL_API_ROOT = str(Path(_REPO_ROOT) / "services" / "social_api")


_MODEL_SUBMODULES = (
    "account_model", "ai_suggestion_model", "audit_log_model",
    "conversation_model", "inbox_model", "lead_model", "post_model",
)


def _fixup_services_social_api_import() -> None:
    """Work around two in-process side effects of running Alembic migrations.

    tests/conftest.py's db_engine fixture runs Alembic programmatically
    (asyncio.to_thread(alembic_command.upgrade, ...)) in this same process,
    and migrations/env.py (see its "Path setup" section) does two things that
    only matter to a process that *also*, afterwards, imports
    services.social_api.* for the first time — exactly what
    workers/tasks/token.py's deferred imports do, and exactly the shape of
    this test:

    1. sys.path shadowing. env.py inserts BOTH the repo root AND
       services/social_api onto sys.path (in that order, each via
       sys.path.insert(0, ...), so services/social_api ends up FIRST).
       services/social_api also happens to contain its own subpackage
       literally named `services/` (services/social_api/services/ —
       business-logic service classes, unrelated to the repo-root package of
       the same name). With services/social_api ahead of the repo root, a
       bare `import services` resolves to that inner subpackage instead of
       the real repo-root services/ package, and
       `from services.social_api.models.account_model import ConnectedAccount`
       then fails with "No module named 'services.social_api'". Fixed here
       by putting the repo root back at the front of sys.path.

    2. Duplicate SQLAlchemy table registration. env.py's own `import models`
       (needed for Alembic autogenerate) imports services/social_api/models/
       under the bare top-level name `models`, executing account_model.py
       (and its siblings) once already. Once (1) is fixed, a plain
       `from services.social_api.models.account_model import ConnectedAccount`
       would import the SAME file again under its OTHER valid dotted path —
       re-executing the `class ConnectedAccount(Base, ...)` class body and
       trying to register the `connected_accounts` Table a second time on
       the shared Base.metadata, raising "Table 'connected_accounts' is
       already defined for this MetaData instance". Fixed here by aliasing
       services.social_api.models(.*) to the already-imported bare `models`
       module objects in sys.modules, so the second import path resolves to
       the same objects instead of re-executing the file.

    Both are real, reproducible, pre-existing hazards in migrations/env.py's
    import setup (not introduced by this test) — they only bite a process
    that runs Alembic in-process and afterwards imports services.social_api.*
    for the first time. Application code is not modified to fix them; this
    helper only adjusts this test process's sys.path/sys.modules state.
    """
    # ── 1. sys.path ordering ─────────────────────────────────────────────────
    if _SOCIAL_API_ROOT in sys.path:
        sys.path.remove(_SOCIAL_API_ROOT)
    if _REPO_ROOT in sys.path:
        sys.path.remove(_REPO_ROOT)
    sys.path.insert(0, _REPO_ROOT)

    # ── 2. Alias services.social_api.models(.*) to the already-loaded `models` ──
    if "models" in sys.modules and "services.social_api.models" not in sys.modules:
        import services  # noqa: PLC0415  (repo-root services/__init__.py — empty, safe)
        import services.social_api  # noqa: PLC0415  (empty __init__.py — safe)

        bare_models_pkg = sys.modules["models"]
        services.social_api.models = bare_models_pkg
        sys.modules["services.social_api.models"] = bare_models_pkg
        for _sub in _MODEL_SUBMODULES:
            bare_key = f"models.{_sub}"
            if bare_key in sys.modules:
                sys.modules[f"services.social_api.models.{_sub}"] = sys.modules[bare_key]

_PYCORE_TOKEN_PASSWORD = os.environ.get("PYCORE_TOKEN_DB_PASSWORD", "pycore_token_dev_password")
_PYCORE_APP_PASSWORD = os.environ.get("PYCORE_APP_DB_PASSWORD", "pycore_app_dev_password")
_TEST_REDIS_URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6380/15")


def _role_url(db_engine, role: str, password: str) -> str:
    """Build a connection URL to db_engine's own test DB, authenticated as *role*.

    Same technique as tests/integration/test_rls_isolation.py's
    _pycore_app_url(): derive host/port/database from db_engine.url so this
    test isn't dependent on re-deriving the randomly-generated test DB name.
    """
    url = db_engine.url.set(
        drivername="postgresql+asyncpg",
        username=role,
        password=password,
    )
    return url.render_as_string(hide_password=False)


class _FakeHttpResponse:
    """Minimal stand-in for httpx.Response — only what FacebookConnector reads."""

    def __init__(self, status_code: int, payload: dict):
        self.status_code = status_code
        self._payload = payload
        self.headers: dict = {}
        self.text = str(payload)

    def json(self) -> dict:
        return self._payload


@pytest_asyncio.fixture
async def seeded_expiring_account(db_engine, mock_secret_provider):
    """Insert one real, committed ConnectedAccount row expiring in 20 minutes.

    Committed via db_engine directly (not the rollback-wrapped db_session
    fixture) because the assertions run through a SEPARATE connection
    (pycore_token / pycore_app engines) that must see this row.
    """
    org_id = uuid.uuid4()
    account_id = uuid.uuid4()

    old_access_enc = await encrypt_token("old_access_token_plaintext", mock_secret_provider)
    old_refresh_enc = await encrypt_token("old_refresh_token_plaintext", mock_secret_provider)

    async with db_engine.begin() as conn:
        # A later migration (not 001) added an FK from connected_accounts.org_id
        # to tenants.id, so a tenants row is required even though migration 001
        # itself has no such constraint.
        await conn.execute(
            text("INSERT INTO tenants (id, name) VALUES (:id, 'Token Refresh E2E Test Org')"),
            {"id": str(org_id)},
        )
        await conn.execute(
            text(
                "INSERT INTO connected_accounts "
                "(id, org_id, user_id, platform, platform_user_id, platform_username, "
                " access_token_enc, refresh_token_enc, expires_at, scopes, is_active, "
                " created_at, updated_at) "
                "VALUES (:id, :org_id, :user_id, 'facebook', 'fb_user_1', 'Test FB Page', "
                " :access_enc, :refresh_enc, :expires_at, ARRAY['pages_show_list'], true, "
                " now(), now())"
            ),
            {
                "id": str(account_id),
                "org_id": str(org_id),
                "user_id": str(uuid.uuid4()),
                "access_enc": old_access_enc,
                "refresh_enc": old_refresh_enc,
                "expires_at": datetime.now(UTC) + timedelta(minutes=20),
            },
        )

    try:
        yield {"org_id": org_id, "account_id": account_id}
    finally:
        async with db_engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM connected_accounts WHERE id = :id"),
                {"id": str(account_id)},
            )
            await conn.execute(
                text("DELETE FROM tenants WHERE id = :id"),
                {"id": str(org_id)},
            )


@pytest.mark.asyncio
async def test_token_refresh_sweep_happy_path_e2e(
    db_engine, seeded_expiring_account, mock_secret_provider, monkeypatch,
):
    """Full sweep, real Postgres (as pycore_token) + real Redis; only the
    outbound Facebook HTTP call is mocked.
    """
    import httpx

    _fixup_services_social_api_import()  # see docstring — works around migrations/env.py import hazards
    from workers.tasks.token import _async_refresh

    org_id = seeded_expiring_account["org_id"]
    account_id = seeded_expiring_account["account_id"]

    # ── Point shared.db.session's global engine at pycore_token, same DB ────
    # This mirrors docker-compose.yml's celery-token-refresh DATABASE_URL
    # override exactly (see docker-compose.yml, celery-token-refresh service).
    saved_engine = db_session_module._engine
    saved_factory = db_session_module._session_factory
    token_role_url = _role_url(db_engine, "pycore_token", _PYCORE_TOKEN_PASSWORD)
    db_session_module.init_db(database_url=token_role_url, use_null_pool=True)

    # ── Real Redis, isolated DB index ────────────────────────────────────────
    monkeypatch.setenv("REDIS_URL", _TEST_REDIS_URL)

    # ── Secret provider: use the shared mock (TOKEN_ENCRYPTION_KEY + FB secret) ─
    monkeypatch.setattr(
        "workers.tasks.token.get_secret_provider", lambda: mock_secret_provider
    )

    # ── Mock ONLY the outbound HTTP call to the platform ─────────────────────
    fb_response = _FakeHttpResponse(
        200,
        {
            "access_token": "new_access_token_from_platform",
            "token_type": "bearer",
            "expires_in": 5184000,  # 60 days
        },
    )
    monkeypatch.setattr(httpx.AsyncClient, "get", AsyncMock(return_value=fb_response))

    try:
        summary = await _async_refresh()
    finally:
        # Restore shared.db.session global state so other tests aren't affected.
        new_engine = db_session_module._engine
        db_session_module._engine = saved_engine
        db_session_module._session_factory = saved_factory
        if new_engine is not None:
            await new_engine.dispose()

    assert summary["refreshed"] == 1, f"expected 1 account refreshed, got summary={summary!r}"
    assert summary["failed"] == 0
    assert summary["deactivated"] == 0

    # ── Verify the DB row was actually updated (query via admin connection) ──
    async with db_engine.connect() as conn:
        result = await conn.execute(
            text(
                "SELECT access_token_enc, refresh_token_enc, expires_at, is_active "
                "FROM connected_accounts WHERE id = :id"
            ),
            {"id": str(account_id)},
        )
        row = result.fetchone()

    assert row is not None
    access_enc, refresh_enc, expires_at, is_active = row
    assert is_active is True

    new_plaintext_access = await decrypt_token(bytes(access_enc), mock_secret_provider)
    assert new_plaintext_access == "new_access_token_from_platform"

    # expires_at must have moved out ~60 days, well past the original 20-minute window
    assert expires_at > datetime.now(UTC) + timedelta(days=30)

    # Facebook's refresh_token() returns refresh_token=None -> old refresh_token_enc retained
    old_refresh_plaintext = await decrypt_token(bytes(refresh_enc), mock_secret_provider)
    assert old_refresh_plaintext == "old_refresh_token_plaintext"


@pytest.mark.asyncio
async def test_pycore_token_role_sees_cross_tenant_row_pycore_app_does_not(
    db_engine, seeded_expiring_account,
):
    """Directly verifies the audit's central DB-role question.

    Runs the exact discovery-query shape from workers/tasks/token.py's
    _async_refresh() (SELECT DISTINCT org_id ... WHERE is_active AND
    expires_at <= now()+1h AND platform NOT IN (telegram, whatsapp), with NO
    app.current_org_id set) as both pycore_token and pycore_app against the
    row seeded above.
    """
    org_id = seeded_expiring_account["org_id"]

    discovery_sql = text(
        "SELECT DISTINCT org_id FROM connected_accounts "
        "WHERE is_active = true "
        "AND expires_at <= now() + interval '1 hour' "
        "AND platform NOT IN ('telegram', 'whatsapp')"
    )

    # ── pycore_token: BYPASSRLS (migrations 020 + 022) ───────────────────────
    token_engine = create_async_engine(_role_url(db_engine, "pycore_token", _PYCORE_TOKEN_PASSWORD))
    try:
        async with token_engine.connect() as conn:
            result = await conn.execute(discovery_sql)
            org_ids = {row[0] for row in result.fetchall()}
    finally:
        await token_engine.dispose()

    assert org_id in org_ids, (
        "pycore_token (BYPASSRLS, migrations 020/022) failed to see the seeded "
        "cross-tenant row with no app.current_org_id set — the token refresh "
        "sweep's discovery query would silently process 0 accounts under this role."
    )

    # ── pycore_app: NOBYPASSRLS (migration 022) — the OTHER workers' role ───
    app_engine = create_async_engine(_role_url(db_engine, "pycore_app", _PYCORE_APP_PASSWORD))
    try:
        async with app_engine.connect() as conn:
            result = await conn.execute(discovery_sql)
            org_ids_as_app = {row[0] for row in result.fetchall()}
    finally:
        await app_engine.dispose()

    assert org_id not in org_ids_as_app, (
        "pycore_app unexpectedly saw a cross-tenant row with no RLS context set — "
        "either RLS is misconfigured or pycore_app has an unexpected BYPASSRLS grant."
    )
