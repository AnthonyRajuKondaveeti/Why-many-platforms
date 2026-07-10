"""Root pytest fixtures — async DB lifecycle, session isolation, RLS context.

Architecture
────────────
┌────────────────────────────────────────────────────────────────────────┐
│ session scope                                                          │
│   db_engine — create test DB → run Alembic → yield engine → drop DB   │
├────────────────────────────────────────────────────────────────────────┤
│ function scope (per test)                                              │
│   db_connection — raw AsyncConnection, BEGIN + ROLLBACK on teardown   │
│   db_session    — AsyncSession bound to db_connection                 │
└────────────────────────────────────────────────────────────────────────┘

Why a raw connection AND a session?
  - db_connection is exposed for tests that need low-level control:
    explicit SAVEPOINT, SET LOCAL, direct SQL (e.g. RLS isolation tests).
  - db_session wraps db_connection for tests that use ORM queries.

Session-scoped event_loop
  pytest-asyncio < 0.23 requires an explicit ``event_loop`` fixture at
  session scope to allow session-scoped async fixtures. This fixture
  replaces the default function-scoped loop.

Test database lifecycle
  1. asyncpg admin connection creates an isolated test DB per test run.
  2. Alembic runs synchronously against the test DB using a psycopg2
     (sync) URL so we don't need alembic-asyncio extras.
  3. The async engine (asyncpg) is used for all test queries.
  4. After the session, the engine is disposed, then the test DB is
     dropped via asyncpg WITH (FORCE) to terminate any stray connections.

Environment variables
  TEST_ADMIN_DATABASE_URL  Admin URL used to create/drop the test DB.
                           Default: postgresql://postgres:postgres@localhost:5432/postgres
  TEST_DATABASE_URL        Override the auto-generated test DB URL.
                           Useful in CI where the DB is pre-created.
"""

import asyncio
import os
import urllib.parse
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from alembic import command as alembic_command
from alembic.config import Config as AlembicConfig
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncSession,
    create_async_engine,
)

# ── URL constants ─────────────────────────────────────────────────────────────

_ADMIN_URL: str = os.getenv(
    "TEST_ADMIN_DATABASE_URL",
    "postgresql://postgres:postgres@localhost:5432/postgres",
)

_TEST_DB_NAME: str = f"test_pycore_{uuid.uuid4().hex[:8]}"


def _build_test_db_url(admin_url: str, db_name: str) -> str:
    """Derive the test-DB async URL from the admin URL.

    Replaces only the database name so that host, port, user, and password
    are inherited from TEST_ADMIN_DATABASE_URL automatically.  This prevents
    credential drift between the admin connection and the test engine.
    """
    parsed = urllib.parse.urlparse(admin_url)
    if not parsed.username:
        raise RuntimeError(
            "TEST_ADMIN_DATABASE_URL is missing credentials. "
            "Expected format: postgresql://user:password@host:port/dbname"
        )
    test_parsed = parsed._replace(
        scheme="postgresql+asyncpg",
        path=f"/{db_name}",
    )
    return urllib.parse.urlunparse(test_parsed)


# Async URL — asyncpg driver, used by the test engine
_TEST_DB_URL_ASYNC: str = (
    os.getenv("TEST_DATABASE_URL")
    or _build_test_db_url(_ADMIN_URL, _TEST_DB_NAME)
)

# Sync URL — psycopg2 driver, used by Alembic (no async support in Alembic core)
_TEST_DB_URL_SYNC: str = _TEST_DB_URL_ASYNC.replace(
    "postgresql+asyncpg://", "postgresql+psycopg2://"
).replace(
    "postgresql://", "postgresql+psycopg2://"
)

# Project root for locating alembic.ini
_PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent


# ── Database engine (session scope) ───────────────────────────────────────────
#
# Session-scoped async fixtures (db_engine below) are supported via
# asyncio_default_fixture_loop_scope = "session" in pyproject.toml
# ([tool.pytest.ini_options]) — the installed pytest-asyncio (>=0.24) ignores
# a hand-rolled `event_loop` fixture (this file used to define one; removed —
# it was written for pytest-asyncio < 0.23 and its presence alongside 0.24's
# own loop-scope handling caused session-scoped async fixtures to bind to a
# different event loop than individual test functions, raising "another
# operation is in progress" / "Event loop is closed" as soon as more than one
# test used db_engine/db_session in the same run).

@pytest_asyncio.fixture(scope="session")
async def db_engine():
    """Create test database, run all migrations, yield engine, then clean up.

    This fixture runs ONCE per test session. All tests share the same
    migrated schema but get isolated connections (see db_connection below).
    """
    # ── 1. Create the test database ─────────────────────────────────────────
    admin_conn: asyncpg.Connection = await asyncpg.connect(_ADMIN_URL)
    try:
        await admin_conn.execute(f'CREATE DATABASE "{_TEST_DB_NAME}"')
    finally:
        await admin_conn.close()

    # ── 2. Run Alembic migrations (synchronous) ──────────────────────────────
    # alembic.ini lives inside migrations/. script_location must be set to an
    # absolute path so it resolves correctly regardless of test CWD.
    _migrations_dir = _PROJECT_ROOT / "migrations"
    alembic_cfg = AlembicConfig(str(_migrations_dir / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(_migrations_dir))
    alembic_cfg.set_main_option("sqlalchemy.url", _TEST_DB_URL_SYNC)
    # migrations/env.py ignores the sqlalchemy.url set above — it
    # unconditionally reads os.environ["DATABASE_URL"] itself (and calls its
    # own load_dotenv(), which only fills in variables that aren't already
    # set). Whenever a .env file is present (any normal local checkout),
    # migrations would otherwise silently run against .env's DATABASE_URL —
    # the real dev database — instead of this fixture's freshly-created,
    # isolated test database. Setting it explicitly here, before .env can be
    # loaded, ensures env.py picks up the correct per-test-run database.
    _prev_database_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = _TEST_DB_URL_ASYNC
    # Programmatic upgrade — equivalent to `alembic upgrade head`.
    # migrations/env.py is async-native (asyncio.run() inside
    # run_migrations_online()). This fixture is itself an async fixture
    # running under pytest-asyncio's event loop (asyncio_mode="auto" in
    # pyproject.toml), so calling alembic_command.upgrade() directly here
    # raises "asyncio.run() cannot be called from a running event loop".
    # Running it in a worker thread (no event loop of its own) avoids the
    # conflict without touching migrations/env.py or any app code.
    try:
        await asyncio.to_thread(alembic_command.upgrade, alembic_cfg, "head")
    finally:
        if _prev_database_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = _prev_database_url

    # ── 3. Create async engine ───────────────────────────────────────────────
    engine = create_async_engine(_TEST_DB_URL_ASYNC, echo=False)

    yield engine

    # ── 4. Teardown ──────────────────────────────────────────────────────────
    await engine.dispose()

    admin_conn = await asyncpg.connect(_ADMIN_URL)
    try:
        # WITH (FORCE) terminates all remaining connections before dropping
        await admin_conn.execute(
            f'DROP DATABASE IF EXISTS "{_TEST_DB_NAME}" WITH (FORCE)'
        )
    finally:
        await admin_conn.close()


# ── Per-test connection (function scope) ──────────────────────────────────────

@pytest_asyncio.fixture
async def db_connection(db_engine) -> AsyncGenerator[AsyncConnection, None]:
    """Yield a raw async connection inside an open transaction.

    The transaction is rolled back unconditionally on teardown, so no test
    data persists across tests. Tests that need savepoint-level isolation
    (e.g. RLS cross-tenant tests) should use this fixture directly.

    Example::

        async def test_something(db_connection):
            await db_connection.execute(
                text("SET LOCAL app.current_org_id = :id"), {"id": str(org_id)}
            )
            result = await db_connection.execute(text("SELECT ..."))
            ...
    """
    async with db_engine.connect() as conn:
        await conn.execute(text("BEGIN"))
        try:
            yield conn
        finally:
            await conn.execute(text("ROLLBACK"))


# ── Per-test ORM session (function scope) ─────────────────────────────────────

@pytest_asyncio.fixture
async def db_session(db_connection) -> AsyncGenerator[AsyncSession, None]:
    """Yield an AsyncSession bound to the per-test connection.

    The session is closed and the underlying connection is rolled back after
    each test. No data committed inside the test survives.

    Example::

        async def test_something(db_session):
            from shared.db.rls import set_rls_context
            await set_rls_context(db_session, org_id)
            account = ConnectedAccount(org_id=org_id, ...)
            db_session.add(account)
            await db_session.flush()
            result = await db_session.execute(select(ConnectedAccount))
            ...
    """
    session = AsyncSession(bind=db_connection, expire_on_commit=False)
    try:
        yield session
    finally:
        await session.close()


# ── Convenience factories ─────────────────────────────────────────────────────

@pytest.fixture
def make_org_id():
    """Return a factory that generates a deterministic UUID for a named org.

    Usage::

        def test_something(make_org_id):
            org_a = make_org_id("acme")
            org_b = make_org_id("rival")
    """
    def _factory(name: str = "default-org") -> uuid.UUID:
        return uuid.uuid5(uuid.NAMESPACE_DNS, f"pycore.test.org.{name}")

    return _factory


@pytest.fixture
def make_user_id():
    """Return a factory that generates a deterministic UUID for a named user."""
    def _factory(name: str = "default-user") -> uuid.UUID:
        return uuid.uuid5(uuid.NAMESPACE_DNS, f"pycore.test.user.{name}")

    return _factory


# ── JWT / Auth fixtures ───────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def rsa_test_keypair():
    """Session-scoped RSA-2048 key pair for JWT signing in tests.

    A fresh key pair is generated ONCE per test session. The private key is
    used by make_jwt(); the public key is returned by mock_secret_provider.

    Returns: (private_key_pem: str, public_key_pem: str)

    SECURITY NOTE: These keys are for testing only. They are generated at
    runtime and are never persisted or shared outside the test process.
    """
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048,
    )
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()
    public_pem = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode()
    return private_pem, public_pem


@pytest.fixture
def make_jwt(rsa_test_keypair):
    """Factory: create a valid signed RS256 JWT for test scenarios.

    Usage::

        def test_something(make_jwt, make_org_id, make_user_id):
            token = make_jwt(
                org_id=make_org_id("acme"),
                user_id=make_user_id("alice"),
                role="admin",
            )

        # Expired token
        expired_token = make_jwt(
            org_id=make_org_id("acme"),
            user_id=make_user_id("bob"),
            role="agent",
            exp_offset_seconds=-60,  # expired 60 s ago
        )

    Args:
        org_id:              Tenant UUID.
        user_id:             User UUID.
        role:                Role string ("owner"|"admin"|"agent"|"analyst").
        exp_offset_seconds:  Seconds from now until expiry (default 3600).
        extra_claims:        Additional claims merged into the payload.
    """
    import jwt as pyjwt

    private_pem, _ = rsa_test_keypair

    def _factory(
        org_id: uuid.UUID | str,
        user_id: uuid.UUID | str,
        role: str = "admin",
        *,
        exp_offset_seconds: int = 3600,
        extra_claims: dict | None = None,
    ) -> str:
        now = datetime.now(tz=UTC)
        payload: dict = {
            "org_id": str(org_id),
            "user_id": str(user_id),
            "role": role,
            "iat": int(now.timestamp()),
            "exp": int((now + timedelta(seconds=exp_offset_seconds)).timestamp()),
            "jti": str(uuid.uuid4()),
        }
        if extra_claims:
            payload.update(extra_claims)

        return pyjwt.encode(payload, private_pem, algorithm="RS256")

    return _factory


@pytest.fixture
def mock_secret_provider(rsa_test_keypair):
    """Return a SecretProvider that serves the test RSA public key.

    Overrides the real secret backend so tests never hit AWS or Vault.
    The provider returns the test public key for "JWT_PUBLIC_KEY" lookups
    and raises SecretNotFoundError for any other key.

    Usage::

        # In a FastAPI endpoint test:
        from shared.auth.middleware import get_secret_provider_dep

        app.dependency_overrides[get_secret_provider_dep] = lambda: mock_secret_provider

        # In a unit test calling get_current_claims directly:
        claims = await get_current_claims(token=valid_jwt, secret_provider=mock_secret_provider)
    """
    import base64

    from shared.config.secrets import SecretNotFoundError

    _, public_pem = rsa_test_keypair

    # Deterministic 32-byte AES-256 key for token encryption tests
    _test_enc_key = base64.b64encode(b"\x42" * 32).decode()

    class _MockProvider:
        _secrets: dict = {
            "JWT_PUBLIC_KEY": public_pem,
            # AES-256-GCM key for token encryption/decryption tests
            "TOKEN_ENCRYPTION_KEY": _test_enc_key,
            # Instagram credentials (used in connector tests)
            "INSTAGRAM_CLIENT_SECRET": "test_instagram_client_secret",
            "INSTAGRAM_APP_SECRET": "test_instagram_app_secret",
            # Facebook credentials (used in connector tests)
            "FACEBOOK_CLIENT_SECRET": "test_facebook_client_secret",
        }

        async def get(self, key: str) -> str:
            if key in self._secrets:
                return self._secrets[key]
            raise SecretNotFoundError(key)

    return _MockProvider()


@pytest.fixture
def expired_jwt(make_jwt, make_org_id, make_user_id):
    """A pre-built expired JWT for testing 401 paths.

    Expired 60 seconds before the test runs. Role = admin on the default
    test org and user.
    """
    return make_jwt(
        org_id=make_org_id("expired-org"),
        user_id=make_user_id("expired-user"),
        role="admin",
        exp_offset_seconds=-60,
    )
