"""Alembic env.py — async SQLAlchemy 2.0 with PostgreSQL CONCURRENTLY support.

Design notes
────────────
• async engine via create_async_engine / run_sync so migrations execute
  against the same asyncpg driver the application uses.
• transaction_per_migration is NOT set to False globally. Migration 001
  manages its own COMMIT / BEGIN around the CONCURRENTLY index block.
• All models are imported before target_metadata is referenced so that
  Alembic autogenerate sees the complete table graph.
• DATABASE_URL is read from the environment; the sqlalchemy.url in
  alembic.ini is intentionally left as a placeholder and is always
  overridden here.
"""

import asyncio
import os
import sys
from logging.config import fileConfig
from pathlib import Path

# Load .env so DATABASE_URL and other vars are available when running locally
try:
    from dotenv import load_dotenv
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
except ImportError:
    pass

from alembic import context
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import create_async_engine

# ── Path setup ──────────────────────────────────────────────────────────────
# Add the monorepo root and the social-api service root so all packages are
# importable whether running via `alembic upgrade head` from the CLI or from
# a programmatic call in the test suite.
_repo_root = Path(__file__).resolve().parent.parent
_social_api_root = _repo_root / "services" / "social_api"

for _p in (_repo_root, _social_api_root):
    _p_str = str(_p)
    if _p_str not in sys.path:
        sys.path.insert(0, _p_str)

# ── Alembic config ───────────────────────────────────────────────────────────
config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

# ── Model imports (MUST precede target_metadata reference) ───────────────────
# Import shared base first, then all models so their tables are registered.
# Importing via the package __init__ triggers all model registrations.
import models  # noqa: E402, F401  (social-api/models/__init__.py)

from shared.db.base import Base  # noqa: E402

target_metadata = Base.metadata

# ── Database URL ─────────────────────────────────────────────────────────────
_database_url: str = os.environ["DATABASE_URL"]
# alembic.ini sqlalchemy.url is a placeholder — override it with the real URL.
config.set_main_option("sqlalchemy.url", _database_url)


# ── Offline mode ─────────────────────────────────────────────────────────────

def run_migrations_offline() -> None:
    """Emit SQL to stdout without connecting to the database.

    Useful for generating migration scripts in environments where a live
    DB connection is not available (e.g. CI diff checks).
    """
    context.configure(
        url=_database_url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
        compare_server_default=True,
    )
    with context.begin_transaction():
        context.run_migrations()


# ── Online mode (async) ───────────────────────────────────────────────────────

def _do_run_migrations(connection: Connection) -> None:
    """Synchronous callback invoked inside run_sync — configures context and
    runs the migration chain.

    Note: transaction_per_migration is left at its default (True per migration).
    Migration 001 handles CONCURRENTLY by manually issuing COMMIT / BEGIN around
    the index creation block.
    """
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
        compare_server_default=True,
    )
    with context.begin_transaction():
        context.run_migrations()


async def _run_async_migrations() -> None:
    """Create a temporary NullPool async engine, run all pending migrations,
    then dispose the engine.

    NullPool is used so that each `alembic upgrade` invocation gets a fresh
    connection; pooling is unnecessary and can cause test-isolation issues.
    """
    engine = create_async_engine(_database_url, poolclass=pool.NullPool)
    try:
        async with engine.connect() as conn:
            await conn.run_sync(_do_run_migrations)
    finally:
        await engine.dispose()


def run_migrations_online() -> None:
    """Entry point for the online (connected) migration path."""
    asyncio.run(_run_async_migrations())


# ── Dispatch ─────────────────────────────────────────────────────────────────

if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
