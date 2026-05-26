"""shared.auth — JWT middleware and RBAC for every service.

Typical FastAPI route usage::

    from shared.auth import get_current_claims, JWTClaims, require_permission
    from shared.auth.rbac import Permission

    @router.get("/inbox")
    async def list_inbox(
        claims: JWTClaims = Depends(get_current_claims),
        session: AsyncSession = Depends(get_authed_session),
    ):
        ...

    @router.post("/posts", dependencies=[Depends(require_permission(Permission.SCHEDULE_POST))])
    async def schedule_post(...):
        ...
"""

from shared.auth.middleware import JWTClaims, Role, get_authed_session, get_current_claims
from shared.auth.rbac import Permission, require_permission, role_permissions

__all__ = [
    "JWTClaims",
    "Role",
    "get_current_claims",
    "get_authed_session",
    "Permission",
    "require_permission",
    "role_permissions",
]
