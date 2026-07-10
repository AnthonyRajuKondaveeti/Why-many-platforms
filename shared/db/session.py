"""Async SQLAlchemy engine factory and session lifecycle.

Call init_db() once at service startup (in the FastAPI lifespan handler
or Celery app setup). All other code uses get_async_session().

The engine is module-level so it can be accessed by tests that need
to bind connections directly (e.g. for savepoint-based test isolation).
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

_engine: AsyncEngine | None = None
_session_factory: async_sessionmaker[AsyncSession] | None = None


def init_db(
    database_url: str,
    pool_size: int = 5,
    max_overflow: int = 5,
    echo: bool = False,
    use_null_pool: bool = False,
) -> None:
    """Initialise the async engine. Call once at startup.

    Pool sizing (PgBouncer in transaction mode in the connection path)
    ──────────────────────────────────────────────────────────────────
    PgBouncer multiplexes all app connections onto 20 real Postgres connections
    (default_pool_size=20 in infra/pgbouncer/pgbouncer.ini).  Each replica
    therefore only needs a small client-side pool:

      pool_size=5, max_overflow=5  →  10 max PgBouncer client connections per replica

    With 3 service types × 10 = 30 slots plus ~20 Celery NullPool spot
    connections, PgBouncer stays well under max_client_conn=200.  Postgres
    itself sees only the 20–25 connections from PgBouncer regardless of how
    many app replicas are running.

    Direct Postgres (no PgBouncer)
    ────────────────────────────────
    Raise pool_size to 10–15 and max_overflow to 10.  Three services at the
    old default of pool_size=20, max_overflow=10 = 90 peak connections, which
    exhausts Postgres' default max_connections=100 before Celery workers.

    asyncpg prepared statement cache
    ──────────────────────────────────
    prepared_statement_cache_size=0 prevents "prepared statement X does not
    exist" errors when PgBouncer (transaction mode) routes successive
    transactions to different server connections.  This is a no-op when
    connecting directly to Postgres.

    Set use_null_pool=True in Celery workers — each asyncio.run() creates a
    new event loop; NullPool prevents asyncpg connections from being reused
    across event loops (which raises 'Future attached to different loop').
    """
    global _engine, _session_factory
    # Disable asyncpg's prepared-statement cache so PgBouncer transaction mode
    # doesn't get "prepared statement X does not exist" errors when it routes
    # successive transactions to different server connections.
    # "statement_cache_size" is asyncpg's own parameter; "prepared_statement_cache_size"
    # is the SQLAlchemy dialect wrapper — both must be 0.
    _no_ps = {"statement_cache_size": 0, "prepared_statement_cache_size": 0}

    if use_null_pool:
        _engine = create_async_engine(
            database_url,
            echo=echo,
            poolclass=NullPool,
            connect_args=_no_ps,
        )
    else:
        _engine = create_async_engine(
            database_url,
            pool_size=pool_size,
            max_overflow=max_overflow,
            pool_pre_ping=False,  # PgBouncer handles keepalive; pre-ping reuses stale statements
            echo=echo,
            connect_args=_no_ps,
        )
    _session_factory = async_sessionmaker(_engine, expire_on_commit=False)


def is_db_initialized() -> bool:
    """Return True if init_db() has already been called in this process.

    Used by Celery task functions to skip re-initialisation when the
    worker_process_init signal already set up a persistent connection pool.
    """
    return _engine is not None


def get_engine() -> AsyncEngine:
    """Return the engine — primarily used in tests for direct connection access."""
    if _engine is None:
        raise RuntimeError("Database not initialised. Call init_db() first.")
    return _engine


@asynccontextmanager
async def get_async_session() -> AsyncGenerator[AsyncSession, None]:
    """Yield a session, committing on success and rolling back on exception.

    Usage:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            result = await session.execute(...)
    """
    if _session_factory is None:
        raise RuntimeError("Database not initialised. Call init_db() first.")
    async with _session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
