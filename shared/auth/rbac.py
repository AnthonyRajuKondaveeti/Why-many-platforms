"""Role-Based Access Control — permissions, role definitions, and FastAPI dependency.

Permission model
────────────────
Every API action maps to exactly one Permission. Routes declare the required
permission via Depends(require_permission(Permission.XXX)). The dependency
verifies the caller's role has that permission and raises HTTP 403 if not.

Role hierarchy (descending privilege):
  OWNER    — all permissions; typically the account creator
  ADMIN    — all except MANAGE_TEAM (by default); can manage the social accounts
  AGENT    — inbox read/reply only (customer support seat)
  ANALYST  — read-only analytics and lead visibility; no write operations

The role_permissions dict is the single source of truth. All permission
checks go through has_permission() or require_permission() — never compare
Role values directly in application code.

403 vs 401 distinction:
  401 = not authenticated (handled in middleware.py)
  403 = authenticated but insufficiently privileged (handled here)
Both responses use identical timing to prevent role-inference oracles.
"""

from __future__ import annotations

import enum
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from fastapi import Depends, HTTPException

if TYPE_CHECKING:
    pass


# ── Role ──────────────────────────────────────────────────────────────────────

class Role(enum.StrEnum):
    """User roles within a tenant organisation.

    Stored as a lowercase string in the JWT ``role`` claim so the token
    is human-readable without decoding.
    """

    OWNER = "owner"
    ADMIN = "admin"
    AGENT = "agent"
    ANALYST = "analyst"


# ── Permissions ───────────────────────────────────────────────────────────────

class Permission(enum.StrEnum):
    """Granular API permissions.

    Each permission maps to one or more API endpoints. Routes declare their
    required permission; the role_permissions table defines which roles carry
    which permissions.
    """

    READ_INBOX = "read_inbox"
    """Read inbox messages and message threads."""

    REPLY = "reply"
    """Send replies to inbox messages."""

    SCHEDULE_POST = "schedule_post"
    """Create, edit, and schedule social media posts."""

    VIEW_ANALYTICS = "view_analytics"
    """Read post analytics and engagement metrics."""

    MANAGE_ACCOUNTS = "manage_accounts"
    """Connect, disconnect, and configure social accounts."""

    VIEW_LEADS = "view_leads"
    """Read CRM leads extracted from inbox messages."""

    MANAGE_TEAM = "manage_team"
    """Invite, remove, and change roles for team members."""

    MANAGE_KNOWLEDGE_BASE = "manage_knowledge_base"
    """Upload, delete, and reindex knowledge base documents."""


# ── Role → Permission mapping ─────────────────────────────────────────────────

#: Single source of truth for role permissions.
#: All permission checks must use this dict (via has_permission or require_permission).
role_permissions: dict[Role, frozenset[Permission]] = {
    Role.OWNER: frozenset(Permission),  # all permissions
    Role.ADMIN: frozenset({
        Permission.READ_INBOX,
        Permission.REPLY,
        Permission.SCHEDULE_POST,
        Permission.VIEW_ANALYTICS,
        Permission.MANAGE_ACCOUNTS,
        Permission.VIEW_LEADS,
        Permission.MANAGE_KNOWLEDGE_BASE,
        # MANAGE_TEAM intentionally excluded: only OWNER can manage team
    }),
    Role.AGENT: frozenset({
        Permission.READ_INBOX,
        Permission.REPLY,
    }),
    Role.ANALYST: frozenset({
        Permission.READ_INBOX,
        Permission.VIEW_ANALYTICS,
        Permission.VIEW_LEADS,
    }),
}

# Sanity-check: every role must be in the table (catches future enum additions)
_missing_roles = set(Role) - set(role_permissions)
if _missing_roles:
    raise RuntimeError(
        f"role_permissions is incomplete — missing roles: {_missing_roles}. "
        "Add an entry in shared/auth/rbac.py for each new role."
    )


# ── Helper ────────────────────────────────────────────────────────────────────

def has_permission(role: Role, permission: Permission) -> bool:
    """Return True if *role* carries *permission*.

    Prefer this over ``permission in role_permissions[role]`` in application
    code — it handles missing-role gracefully and is easier to mock in tests.
    """
    return permission in role_permissions.get(role, frozenset())


# ── FastAPI dependency factory ────────────────────────────────────────────────

def require_permission(permission: Permission) -> Callable[..., Any]:
    """Return a FastAPI dependency that enforces *permission* on the caller.

    Usage::

        @router.post(
            "/posts",
            dependencies=[Depends(require_permission(Permission.SCHEDULE_POST))],
        )
        async def schedule_post(...):
            ...

        # Or to get the claims too:
        @router.get("/leads")
        async def list_leads(
            claims: JWTClaims = Depends(require_permission(Permission.VIEW_LEADS)),
        ):
            ...

    The dependency depends on get_current_claims() (via middleware.py) so JWT
    validation always happens before the permission check.

    Raises:
        HTTP 403: If the caller's role does not carry *permission*.
        HTTP 401: (propagated from get_current_claims) If the JWT is invalid.

    Timing:
        The 403 response is always raised after JWT validation completes, so
        the response time is the same whether the token is valid-wrong-role or
        invalid-token (both paths execute the full JWT crypto verification).
    """
    from shared.auth.middleware import get_current_claims  # local import avoids circular

    # Use the explicit `= Depends()` style instead of `Annotated[..., Depends()]`.
    # rbac.py has `from __future__ import annotations`, which turns ALL annotations
    # into strings. When FastAPI calls get_type_hints(_enforcer), it tries to evaluate
    # the string `'Annotated["JWTClaims", Depends(get_current_claims)]'` in this
    # module's global namespace, where `get_current_claims` does not exist (it's a
    # local). Using `= Depends()` bypasses annotation resolution entirely — FastAPI
    # reads the default value directly.
    async def _enforcer(claims = Depends(get_current_claims)):  # type: ignore[no-untyped-def]
        if not has_permission(claims.role, permission):
            raise HTTPException(
                status_code=403,
                detail=(
                    f"Permission denied: {permission.value!r} is required. "
                    f"Your role ({claims.role.value!r}) does not have this permission."
                ),
            )
        return claims

    # Set a meaningful name so FastAPI's dependency graph renders correctly
    _enforcer.__name__ = f"require_{permission.value}"
    return _enforcer
