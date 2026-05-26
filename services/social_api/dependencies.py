"""FastAPI dependency providers for social-api."""

from collections.abc import AsyncGenerator

from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from shared.core.logging import get_logger
from shared.db.rls import set_rls_context
from shared.db.session import get_async_session

logger = get_logger(__name__)
bearer = HTTPBearer()


async def get_db_session(
    token: HTTPAuthorizationCredentials = Depends(bearer),
) -> AsyncGenerator[AsyncSession, None]:
    """Yield a DB session with RLS context set from JWT claims."""
    # TODO: decode JWT, extract org_id
    org_id = _decode_jwt(token.credentials)
    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        yield session


async def get_current_org_id(token: HTTPAuthorizationCredentials = Depends(bearer)) -> str:
    """Extract and validate org_id from JWT."""
    return _decode_jwt(token.credentials)


def _decode_jwt(token: str) -> str:
    """Decode JWT and return org_id. Raises 401 on invalid token."""
    # Implementation in Phase 1
    raise NotImplementedError
