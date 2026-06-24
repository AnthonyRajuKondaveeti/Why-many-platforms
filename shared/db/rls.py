"""PostgreSQL Row-Level Security context management.

Every request must call set_rls_context() once, immediately after opening
a session. This executes:

    SET LOCAL app.current_org_id = '<uuid>'

which PostgreSQL's RLS policies read via:

    current_setting('app.current_org_id', true)::uuid

The 'true' flag makes current_setting return NULL (rather than raise) when
the variable is unset — this allows migrations and admin scripts to run
without an org context while still blocking app-level cross-tenant reads
(because NULL != any org_id).

The ContextVar mirrors the DB setting for application-layer code that needs
the current org without an extra DB round-trip.
"""

from contextvars import ContextVar
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

_current_org_id: ContextVar[str] = ContextVar("current_org_id", default="")


async def set_rls_context(session: AsyncSession, org_id: UUID | str) -> None:
    """Set the PostgreSQL RLS context for this session.

    Must be called once per request, before any query that touches
    RLS-protected tables. Uses SET LOCAL so the setting is automatically
    cleared at transaction end — no manual cleanup needed.
    """
    org_id_str = str(org_id)
    _current_org_id.set(org_id_str)
    # SET LOCAL does not support bind parameters — must interpolate directly.
    # org_id_str is always a UUID string (hex + hyphens only), safe to inline.
    await session.execute(
        text(f"SET LOCAL app.current_org_id = '{org_id_str}'")
    )


async def clear_rls_context(session: AsyncSession) -> None:
    """Explicitly clear the RLS context (e.g. in admin/migration paths)."""
    _current_org_id.set("")
    await session.execute(text("RESET app.current_org_id"))


def get_current_org_id() -> str:
    """Return the org_id set on the current async context (no DB round-trip)."""
    return _current_org_id.get()
