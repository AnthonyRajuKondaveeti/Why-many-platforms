"""Persistent asyncio event loop and DB connection pool for Celery worker processes.

In production, each Celery prefork worker process executes one task at a time.
Sharing a single event loop and asyncpg connection pool across task invocations
within the same process eliminates:
  - ~3 ms  asyncio.run() event loop creation per task
  - ~5 ms  asyncpg TCP connection handshake per get_async_session() with NullPool

With a pool_size=3 persistent pool, session acquisition costs ~0.1 ms (pool
checkout) rather than ~5 ms (TCP handshake + TLS + postgres auth).

Signals are connected with weak=False so they are not garbage-collected after
this module is imported.

Usage in task modules:

    from workers.celery.async_setup import run_async

    @celery_app.task(...)
    def my_task(...):
        return run_async(_async_impl(...))

The loop and pool are initialised in worker_process_init (runs after fork) and
disposed in worker_process_shutdown.  Between tasks the loop is idle; it is
never shared between processes.
"""

from __future__ import annotations

import asyncio
import logging
import os

from celery.signals import worker_process_init, worker_process_shutdown

logger = logging.getLogger(__name__)

# Set after fork, per worker process.  None in the main process, beat, and tests.
_worker_loop: asyncio.AbstractEventLoop | None = None


@worker_process_init.connect(weak=False)
def _init_worker_process(sender=None, **kwargs) -> None:
    """Create the persistent event loop and DB pool after the prefork fork."""
    global _worker_loop
    _worker_loop = asyncio.new_event_loop()
    asyncio.set_event_loop(_worker_loop)
    _worker_loop.run_until_complete(_async_init())
    logger.info("celery.worker: persistent loop + DB pool ready pid=%d", os.getpid())


async def _async_init() -> None:
    database_url = os.environ.get("DATABASE_URL", "")
    if not database_url:
        return
    from shared.db.session import get_async_session, init_db, is_db_initialized  # noqa: PLC0415
    from shared.db.rls import assert_bypassrls  # noqa: PLC0415
    if not is_db_initialized():
        # pool_size=3: one active connection per task + one spare.
        # AI tasks open at most 2 sessions concurrently (upsert+query merged).
        init_db(database_url=database_url, pool_size=3)
    # Refuse to serve traffic when the connecting role lacks BYPASSRLS.
    # All Celery workers make cross-tenant queries on tables with FORCE ROW LEVEL
    # SECURITY (connected_accounts, webhook_buffer).  Without BYPASSRLS every
    # such query returns zero rows while reporting success.
    # Roles: pycore_webhook (018), pycore_recovery (019), pycore_token (020);
    # dev uses pycore (granted BYPASSRLS by migration 018).
    async with get_async_session() as session:
        await assert_bypassrls(
            session,
            "celery-worker",
            environment=os.environ.get("ENVIRONMENT", "development"),
        )


@worker_process_shutdown.connect(weak=False)
def _shutdown_worker_process(sender=None, **kwargs) -> None:
    """Dispose the pool and close the loop on graceful shutdown."""
    global _worker_loop
    if _worker_loop and not _worker_loop.is_closed():
        _worker_loop.run_until_complete(_async_shutdown())
        _worker_loop.close()
        _worker_loop = None
    logger.info("celery.worker: loop closed pid=%d", os.getpid())


async def _async_shutdown() -> None:
    try:
        from shared.db.session import get_engine  # noqa: PLC0415
        await get_engine().dispose()
    except Exception as exc:
        logger.warning("celery.worker: engine dispose failed error=%s", type(exc).__name__)


def run_async(coro):
    """Run *coro* on the persistent worker event loop.

    Falls back to asyncio.run() when called outside a Celery worker process
    (tests, celery beat, the EventBus consumer) so those paths are unaffected.
    """
    if _worker_loop is not None and not _worker_loop.is_closed():
        return _worker_loop.run_until_complete(coro)
    # Fallback: no persistent loop (test/beat/consumer context).
    return asyncio.run(coro)
