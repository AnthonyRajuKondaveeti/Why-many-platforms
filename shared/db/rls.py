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

import logging
from contextvars import ContextVar
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger(__name__)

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


async def assert_bypassrls(
    session: AsyncSession,
    service_name: str,
    *,
    environment: str = "development",
) -> None:
    """Verify at startup that the connecting role carries BYPASSRLS.

    Both the webhook ingest service and the recovery worker query tables
    (connected_accounts, webhook_buffer) that have FORCE ROW LEVEL SECURITY.
    They do so cross-tenant — no app.current_org_id is set — so the
    connecting role MUST have BYPASSRLS or every query returns zero rows.

    Call this once in each service's startup path (FastAPI lifespan /
    Celery worker_process_init) BEFORE accepting traffic.

    Behaviour
    ─────────
    • rolbypassrls = true  → silent return; startup continues normally.
    • rolbypassrls = false, ENVIRONMENT ∈ {production, staging}
          → raises RuntimeError; service refuses to start.  A service that
            starts without BYPASSRLS will silently drop every inbound
            webhook or process zero recovery rows — fail-fast is safer.
    • rolbypassrls = false, ENVIRONMENT = development (default)
          → logs WARNING; startup continues.  Allows iterating locally
            before running migrations, but the warning is unmissable in
            structured logs.

    Migrations
    ──────────
    • webhook service  (pycore_webhook role) — migration 018
    • recovery worker  (pycore_recovery role) — migration 019
    • token worker     (pycore_token role)    — migration 020
    • dev convenience  (pycore role)          — migration 018 (dev-only block)
    """
    result = await session.execute(
        text("SELECT rolbypassrls FROM pg_roles WHERE rolname = current_user")
    )
    row = result.fetchone()
    has_bypassrls = bool(row and row[0])

    if has_bypassrls:
        return

    msg = (
        f"{service_name}: connecting role lacks BYPASSRLS — "
        "cross-tenant queries on connected_accounts and webhook_buffer "
        "return 0 rows under FORCE ROW LEVEL SECURITY. "
        "Run migration 018 (webhook service) / 019 (recovery worker) "
        "/ 020 (token worker) to grant BYPASSRLS to the connecting role."
    )
    if environment.lower() in ("production", "staging"):
        raise RuntimeError(msg)
    logger.warning(msg)
