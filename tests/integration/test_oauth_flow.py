"""test_oauth_flow.py — Integration test for the OAuth account-connect flow.

WRITTEN FOR AUDIT (see docs/audit) — this file replaces a previously-empty stub
(the entire file used to be a single one-line docstring naming the file, with
zero test functions). No application code is modified by this file.

Scope: GET /api/v1/oauth/callback/instagram end to end, exercising
services/social_api/routers/oauth_router.py::instagram_oauth_callback.

Real infrastructure used (per audit instructions — only the platform HTTP call
is mocked):
  - Real Postgres — a throwaway ``test_pycore_oauth_<hex>`` database, migrated
    with a real ``alembic upgrade head`` run. shared.db.session.init_db() is
    pointed at this DB so that oauth_router's own ``get_async_session()``
    calls (it does not take a DB session as a FastAPI dependency) hit the
    real, migrated test database.
  - Real Redis — localhost:6380 (tunnelled dev Redis), used both for the PKCE
    state GETDEL and for the real ``RedisStreamsEventBus`` (get_event_bus) so
    the emitted TOPIC_ACCOUNT_CONNECTED event can be read back with XRANGE.

Only mocked:
  - InstagramConnector.exchange_code — the actual outbound HTTPS call to
    Instagram's token endpoints (api.instagram.com / graph.instagram.com).
  - The Step-8 webhook-subscription POST to graph.instagram.com/.../
    subscribed_apps (also a genuine outbound platform call, unrelated to
    token exchange but equally impossible to hit from a test run).
  - get_secret_provider() → returns the shared mock_secret_provider fixture
    (deterministic AES key) so encrypt_token/decrypt_token run for real.

Everything else — Redis GETDEL, encryption, the ON CONFLICT DO UPDATE upsert,
RLS context, and the EventBus publish — runs unmocked against real services.

Why this file does NOT use tests/conftest.py's session-scoped ``db_engine``
fixture
─────────────────────────────────────────────────────────────────────────────
``db_engine`` (tests/conftest.py:118-171) runs Alembic in-process via
``asyncio.to_thread(alembic_command.upgrade, ...)``. migrations/env.py:38-44
prepends ``<repo>/services/social_api`` to ``sys.path`` (so a bare
``import models`` resolves standalone, for CLI ``alembic upgrade head`` use).
Because ``services/social_api/services/__init__.py`` also exists (an
unrelated business-logic package that happens to be named ``services``),
once ``services/social_api`` sits *ahead of* the repo root on ``sys.path``,
Python's import machinery resolves the top-level name ``services`` to
``services/social_api/services`` instead of ``<repo>/services`` for the rest
of the interpreter process. Reproduced directly (scratch probe, not part of
this diff): after the first ``db_engine`` use in a process,
``import services.social_api`` raises
``ModuleNotFoundError: No module named 'services.social_api'`` because the
shadowed ``services`` package has no ``social_api`` submodule. Separately,
if ``services.social_api.models.account_model`` is *also* imported in that
same process (as oauth_router.py does internally, to build the upsert
statement), the two module identities (``models.account_model`` from
Alembic's bare import vs. ``services.social_api.models.account_model``) both
register a ``connected_accounts`` table on the same shared
``shared.db.base.Base.metadata``, raising
``sqlalchemy.exc.InvalidRequestError: Table 'connected_accounts' is already
defined for this MetaData instance`` — this is reproducible today by running
``tests/social_api/test_accounts_router.py`` as-is (see audit report).
This is very likely *why* this file and tests/social_api/test_oauth_router.py
were both empty one-line-docstring stubs before this audit — an end-to-end
test that both drives a real migrated schema and exercises the real router
module trips this collision. Per the task's "do not modify application code"
constraint, migrations/env.py is left untouched; instead this file runs
``alembic upgrade head`` in a **subprocess**, so the sys.path mutation and
duplicate imports are confined to that short-lived child process and never
touch this test's own interpreter.
"""

from __future__ import annotations

import os
import subprocess
import sys
import urllib.parse
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from shared.connectors.base import ConnectorResult, TokenPair
from shared.core.eventbus.factory import get_event_bus
from shared.core.eventbus.schemas import TOPIC_ACCOUNT_CONNECTED
from shared.security.token_encryption import decrypt_token

_REAL_REDIS_URL = "redis://localhost:6380/0"
_ADMIN_URL = os.getenv(
    "TEST_ADMIN_DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/postgres",
)
_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


def _mock_settings() -> MagicMock:
    settings = MagicMock()
    settings.instagram_client_id = "test_client_id_123"
    settings.base_url = "http://localhost:8000"
    settings.linkedin_org_urn = ""
    return settings


def _dummy_ok_httpx_client() -> AsyncMock:
    """An async-context-manager httpx.AsyncClient stand-in for the Step-8
    webhook-subscription POST (graph.instagram.com/.../subscribed_apps)."""
    client = AsyncMock()
    client.__aenter__.return_value = client
    client.__aexit__.return_value = False
    client.post = AsyncMock(
        return_value=MagicMock(status_code=200, json=lambda: {"success": True})
    )
    return client


# ── Fixtures ────────────────────────────────────────────────────────────────


@pytest_asyncio.fixture
async def real_redis() -> AsyncGenerator[aioredis.Redis, None]:
    """Real Redis client (localhost:6380) — no fakeredis."""
    client = aioredis.Redis.from_url(_REAL_REDIS_URL, decode_responses=False)
    await client.ping()  # fail fast if the tunnel isn't up
    yield client
    await client.aclose()


@pytest_asyncio.fixture(scope="module")
async def oauth_db_engine() -> AsyncGenerator[AsyncEngine, None]:
    """Throwaway Postgres DB, migrated via ``alembic upgrade head`` run as a
    subprocess (see module docstring for why: avoids a real sys.path /
    SQLAlchemy-metadata collision between migrations/env.py and this test
    process both needing to import services.social_api.*)."""
    db_name = f"test_pycore_oauth_{uuid.uuid4().hex[:8]}"

    admin_conn = await asyncpg.connect(_ADMIN_URL)
    try:
        await admin_conn.execute(f'CREATE DATABASE "{db_name}"')
    finally:
        await admin_conn.close()

    parsed = urllib.parse.urlparse(_ADMIN_URL)
    test_url_async = urllib.parse.urlunparse(
        parsed._replace(scheme="postgresql+asyncpg", path=f"/{db_name}")
    )

    env = dict(os.environ)
    env["DATABASE_URL"] = test_url_async
    # NOTE: this occasionally fails transiently against the shared/tunnelled
    # dev Postgres with e.g. "tuple concurrently updated" on the pg_authid
    # catalog row for a role created by migrations 018-022 (ALTER/CREATE ROLE
    # are cluster-global, not per-database) — observed empirically to be a
    # flaky contention issue on the shared instance, not a deterministic
    # ordering bug in this fixture (a bare rerun of the exact same command
    # against a fresh DB consistently succeeds). Retries are deliberately not
    # added here so a real regression in the migration chain still fails loud.
    subprocess.run(
        [sys.executable, "-m", "alembic", "-c", "migrations/alembic.ini", "upgrade", "head"],
        cwd=str(_PROJECT_ROOT),
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )

    engine = create_async_engine(test_url_async, echo=False)
    try:
        yield engine
    finally:
        await engine.dispose()
        admin_conn = await asyncpg.connect(_ADMIN_URL)
        try:
            await admin_conn.execute(f'DROP DATABASE IF EXISTS "{db_name}" WITH (FORCE)')
        finally:
            await admin_conn.close()


@pytest_asyncio.fixture
async def wired_app(oauth_db_engine, mock_secret_provider) -> AsyncGenerator[FastAPI, None]:
    """FastAPI app with only oauth_router mounted, DB pointed at the real
    (throwaway) test database used by shared.db.session.get_async_session()."""
    from shared.db import session as db_session_module

    # oauth_router calls get_async_session() directly (module-level singleton),
    # not via FastAPI Depends — so we must point the module's engine at the
    # test DB for the duration of this test, and restore it afterwards so we
    # don't leak state into other test modules that run in the same process.
    prev_engine = db_session_module._engine
    prev_factory = db_session_module._session_factory

    # AsyncEngine.url stringifies with the password redacted ("***") by
    # design (SQLAlchemy URL.__str__ / __repr__ hide it) — render_as_string
    # with hide_password=False is required or init_db() gets an
    # unauthenticatable URL and every query fails with InvalidPasswordError.
    db_session_module.init_db(
        oauth_db_engine.url.render_as_string(hide_password=False),
        pool_size=2,
        max_overflow=2,
    )

    from services.social_api.routers.oauth_router import router as oauth_router

    app = FastAPI()
    app.include_router(oauth_router, prefix="/api/v1")

    yield app

    if db_session_module._engine is not None:
        await db_session_module._engine.dispose()
    db_session_module._engine = prev_engine
    db_session_module._session_factory = prev_factory


@pytest_asyncio.fixture
async def async_client(wired_app) -> AsyncGenerator[AsyncClient, None]:
    async with AsyncClient(
        transport=ASGITransport(app=wired_app), base_url="http://test"
    ) as client:
        yield client


async def _make_tenant(engine: AsyncEngine, org_id: uuid.UUID, name: str) -> None:
    """Insert the tenants(id) row FK-required by connected_accounts.org_id
    (migration 013_org_id_fk_constraints.py adds
    connected_accounts.org_id -> tenants(id))."""
    async with engine.connect() as conn:
        await conn.execute(
            text(
                "INSERT INTO tenants (id, name, plan, is_active) "
                "VALUES (:id, :name, 'starter', true) "
                "ON CONFLICT (id) DO NOTHING"
            ),
            {"id": str(org_id), "name": name},
        )
        await conn.commit()


async def _fetch_connected_account(db_engine, org_id: uuid.UUID) -> object | None:
    """Read back the row with a fresh connection + RLS context, bypassing the ORM
    session the router used (proves the write is actually committed & visible)."""
    async with db_engine.connect() as conn:
        await conn.execute(text(f"SET LOCAL app.current_org_id = '{org_id}'"))
        result = await conn.execute(
            text(
                "SELECT id, platform, platform_user_id, platform_username, "
                "access_token_enc, refresh_token_enc, expires_at, scopes, is_active "
                "FROM connected_accounts WHERE org_id = :org_id AND platform = 'instagram'"
            ),
            {"org_id": str(org_id)},
        )
        return result.fetchone()


# ── Happy path ────────────────────────────────────────────────────────────


class TestInstagramOAuthCallbackHappyPath:
    async def test_full_flow_state_to_event(
        self, wired_app, async_client, real_redis, mock_secret_provider, oauth_db_engine,
    ):
        """callback with valid PKCE state in Redis -> mocked token exchange ->
        encrypted token stored -> ConnectedAccount row -> event emitted."""
        # A fresh uuid4 per run, not tests/conftest.py's deterministic
        # make_org_id/make_user_id — this org_id doubles as the Redis Stream
        # partition key (topic:org_id, see redis_backend.py:134-135) on a
        # REAL, persistent Redis instance, so a repeatable id would silently
        # accumulate events from previous runs and break the "exactly one
        # event" assertion below (this was caught empirically: two entries
        # were found on the second run against the same shared dev Redis).
        org_id = uuid.uuid4()
        user_id = uuid.uuid4()
        state = f"state_{uuid.uuid4().hex}"
        code_verifier = "test_code_verifier_xyz"
        plaintext_access_token = "long_lived_ig_token_abc123"

        await _make_tenant(oauth_db_engine, org_id, "oauth-happy-path-tenant")

        # Pre-populate Redis exactly as accounts_router.initiate_connect() would
        # (services/social_api/routers/accounts_router.py:358-362).
        state_value = f"{code_verifier}:{org_id}:{user_id}"
        await real_redis.setex(f"oauth:state:{state}", 600, state_value)

        wired_app.state.redis = real_redis
        wired_app.state.settings = _mock_settings()
        wired_app.state.event_bus = get_event_bus(
            redis_client=real_redis, group="test-oauth-group", consumer="test-oauth-consumer"
        )

        mock_token_pair = TokenPair(
            access_token=plaintext_access_token,
            platform_user_id="ig_platform_user_999",
            platform_username="ig_test_user",
            refresh_token=None,
            expires_at=datetime.now(UTC),
            scopes=["instagram_business_basic"],
        )

        with (
            patch(
                "services.social_api.routers.oauth_router.InstagramConnector"
            ) as MockConnector,
            patch(
                "services.social_api.routers.oauth_router.get_secret_provider",
                return_value=mock_secret_provider,
            ),
            patch("httpx.AsyncClient", return_value=_dummy_ok_httpx_client()),
        ):
            mock_connector = AsyncMock()
            mock_connector.exchange_code = AsyncMock(
                return_value=ConnectorResult.ok(mock_token_pair)
            )
            MockConnector.return_value = mock_connector

            resp = await async_client.get(
                "/api/v1/oauth/callback/instagram",
                params={"code": "auth_code_abc", "state": state},
            )

        # ── (1) Response ─────────────────────────────────────────────────
        assert resp.status_code == 200
        assert "text/html" in resp.headers["content-type"]
        assert "success: true" in resp.text
        mock_connector.exchange_code.assert_awaited_once()
        assert mock_connector.exchange_code.call_args.kwargs["code"] == "auth_code_abc"
        assert mock_connector.exchange_code.call_args.kwargs["code_verifier"] == code_verifier

        # ── (2) Redis state was consumed (GETDEL) — replay must now fail ──
        assert await real_redis.get(f"oauth:state:{state}") is None

        # ── (3) ConnectedAccount row exists, token is encrypted at rest ───
        row = await _fetch_connected_account(oauth_db_engine, org_id)
        assert row is not None, "no connected_accounts row was written"
        assert row.platform_user_id == "ig_platform_user_999"
        assert row.platform_username == "ig_test_user"
        assert row.is_active is True
        assert row.access_token_enc != plaintext_access_token.encode()
        assert plaintext_access_token.encode() not in bytes(row.access_token_enc)

        decrypted = await decrypt_token(bytes(row.access_token_enc), mock_secret_provider)
        assert decrypted == plaintext_access_token

        # ── (4) Event was actually published to the real Redis stream ─────
        stream_key = f"{TOPIC_ACCOUNT_CONNECTED}:{org_id}"
        entries = await real_redis.xrange(stream_key)
        assert len(entries) == 1, f"expected exactly one event on {stream_key}"
        _msg_id, fields = entries[0]
        assert fields[b"event_type"] == TOPIC_ACCOUNT_CONNECTED.encode()
        assert fields[b"org_id"] == str(org_id).encode()
        import json as _json
        payload = _json.loads(fields[b"data"])["payload"]
        assert payload["platform"] == "instagram"
        assert payload["platform_user_id"] == "ig_platform_user_999"
        assert payload["account_id"] == str(row.id)

    async def test_state_replay_after_consumption_is_rejected(
        self, wired_app, async_client, real_redis, mock_secret_provider, oauth_db_engine,
    ):
        """Using the same (code, state) pair twice: the 2nd request must hit the
        'state not found' branch, proving GETDEL is a true one-shot consume —
        not a GET-then-DEL race an attacker could win twice."""
        org_id = uuid.uuid4()
        user_id = uuid.uuid4()
        state = f"state_replay_{uuid.uuid4().hex}"
        code_verifier = "verifier_replay"

        await _make_tenant(oauth_db_engine, org_id, "oauth-replay-tenant")

        await real_redis.setex(
            f"oauth:state:{state}", 600, f"{code_verifier}:{org_id}:{user_id}"
        )

        wired_app.state.redis = real_redis
        wired_app.state.settings = _mock_settings()
        wired_app.state.event_bus = get_event_bus(
            redis_client=real_redis, group="test-oauth-group-2", consumer="test-oauth-consumer-2"
        )

        mock_token_pair = TokenPair(
            access_token="tok_replay_1",
            platform_user_id="ig_replay_user",
            platform_username="replay_user",
        )

        with (
            patch(
                "services.social_api.routers.oauth_router.InstagramConnector"
            ) as MockConnector,
            patch(
                "services.social_api.routers.oauth_router.get_secret_provider",
                return_value=mock_secret_provider,
            ),
            patch("httpx.AsyncClient", return_value=_dummy_ok_httpx_client()),
        ):
            mock_connector = AsyncMock()
            mock_connector.exchange_code = AsyncMock(
                return_value=ConnectorResult.ok(mock_token_pair)
            )
            MockConnector.return_value = mock_connector

            first = await async_client.get(
                "/api/v1/oauth/callback/instagram",
                params={"code": "code_1", "state": state},
            )
            second = await async_client.get(
                "/api/v1/oauth/callback/instagram",
                params={"code": "code_1", "state": state},
            )

        assert first.status_code == 200
        assert "success: true" in first.text

        assert second.status_code == 200
        assert "Session expired" in second.text
        # Only one exchange_code call — the replay never reached the connector.
        assert mock_connector.exchange_code.await_count == 1
