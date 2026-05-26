"""Async DB health check. Phase 0."""

from sqlalchemy import text

from shared.core.logging import get_logger
from shared.db.session import get_async_session

logger = get_logger(__name__)


async def check_db_health(timeout: float = 2.0) -> bool:
    """Returns True if database is reachable, False otherwise."""
    try:
        async with get_async_session() as session:
            await session.execute(text("SELECT 1"))
        return True
    except Exception as e:
        logger.error(f"DB health check failed: {e}")
        return False
