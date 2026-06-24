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
    pool_size: int = 20,
    echo: bool = False,
    use_null_pool: bool = False,
) -> None:
    """Initialise the async engine. Call once at startup.

    Set use_null_pool=True in Celery workers — each asyncio.run() creates a
    new event loop; NullPool prevents asyncpg connections from being reused
    across event loops (which raises 'Future attached to different loop').
    """
    global _engine, _session_factory
    if use_null_pool:
        _engine = create_async_engine(database_url, echo=echo, poolclass=NullPool)
    else:
        _engine = create_async_engine(
            database_url,
            pool_size=pool_size,
            max_overflow=10,
            pool_pre_ping=True,
            echo=echo,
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
