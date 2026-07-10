"""022_app_role_nobypassrls — Create a non-superuser, non-BYPASSRLS app role.

Problem
───────
Every application service currently connects to Postgres as the bootstrap
`postgres` role created by the official Postgres/pgvector Docker image at
initdb time. That role is a superuser (`rolsuper=true`) *and* has
`rolbypassrls=true`. Postgres superusers unconditionally bypass row-level
security regardless of `FORCE ROW LEVEL SECURITY` or policy definitions
(this is separate from, and broader than, the per-role `BYPASSRLS` grants
in migrations 018-020). Live-proven in the 2026-Q3 audit
(docs/audit/2026-Q3-audit.md, Flow 5): querying as Org B while connected as
`postgres` returned Org A's rows from both `posts` and `conversations`.
Every RLS policy in the system is currently decorative.

Migration 001's own safety check (`upgrade()`'s superuser guard, skipped only
when ENVIRONMENT=development) already anticipated this — it refuses to
proceed in production/staging if the connecting role is a superuser. But
nothing before this migration ever *created* the non-superuser role that
check assumes exists.

Also: migrations 018/019/020 grant BYPASSRLS + table privileges to
`pycore_webhook` / `pycore_recovery` / `pycore_token` "IF EXISTS" — they
document these as infra-provisioned roles. In this deployment, no such
infra provisioning has ever happened (confirmed: only `pycore_webhook`
existed, with `rolcanlogin=false` — created out-of-band at some point,
unable to actually authenticate, and `pycore_recovery`/`pycore_token` did
not exist at all). Migrations 018-020's "IF EXISTS" grants have therefore
been silent no-ops in this deployment since the day they were written.

Fix
───
1. Create `pycore_app` — NOSUPERUSER, NOBYPASSRLS, LOGIN. This is the new
   general-purpose connection role for social-api, ws-server, and the
   Celery workers that do normal per-tenant work (celery-ai,
   celery-publishing, celery-background, celery-beat, inbox-consumer).
   Grant it SELECT/INSERT/UPDATE/DELETE on every per-tenant table, and
   SELECT-only on `tenants` (the only cross-tenant read observed anywhere
   in the codebase — beat sweeps enumerating active orgs; no code path
   inserts/updates `tenants`, so no broader grant is made there).
2. Ensure `pycore_webhook` / `pycore_recovery` / `pycore_token` actually
   exist, can log in, and carry the exact BYPASSRLS + table grants
   migrations 018-020 already describe — completing what those migrations
   assumed was already true, not duplicating their intent.

`social-webhook` (the FastAPI ingest service) is deliberately NOT switched
to `pycore_app`: its entire workload is the cross-tenant `_resolve_org_id()`
lookup and the `webhook_buffer` fallback write that migration 018 exists
for. It must keep connecting as `pycore_webhook`.

Passwords
─────────
Read from environment variables (never hardcoded): PYCORE_APP_DB_PASSWORD,
PYCORE_WEBHOOK_DB_PASSWORD, PYCORE_RECOVERY_DB_PASSWORD,
PYCORE_TOKEN_DB_PASSWORD. A fixed, clearly-dev-only fallback is used only
when ENVIRONMENT=development (mirroring migration 018's exact pattern for
its dev-convenience BYPASSRLS grant) so `docker compose up` keeps working
out of the box; production/staging must set real secrets or this migration
raises.

Superuser requirement
──────────────────────
CREATE ROLE / ALTER ROLE require a superuser (or CREATEROLE) connection.
Run this migration with the DBA/infra account, same as 018-020.

Revision ID: 022
Revises: 021
Create Date: 2026-07-03
"""

from __future__ import annotations

import os

import sqlalchemy as sa
from alembic import op

revision = "022"
down_revision = "021"
branch_labels = None
depends_on = None


# Tables that need standard per-tenant CRUD for the general app role.
# webhook_buffer is intentionally excluded — that table belongs to
# pycore_webhook/pycore_recovery per migrations 006/018/019.
_APP_TABLES: tuple[str, ...] = (
    "connected_accounts",
    "posts",
    "inbox_messages",
    "conversations",
    "leads",
    "ai_suggestions",
    "audit_log",
    "post_analytics",
    "kb_documents",
    "kb_document_chunks",
    "message_embeddings",
)

_DEV_FALLBACK_PASSWORDS: dict[str, str] = {
    "PYCORE_APP_DB_PASSWORD": "pycore_app_dev_password",
    "PYCORE_WEBHOOK_DB_PASSWORD": "pycore_webhook_dev_password",
    "PYCORE_RECOVERY_DB_PASSWORD": "pycore_recovery_dev_password",
    "PYCORE_TOKEN_DB_PASSWORD": "pycore_token_dev_password",
}


def _resolve_password(env_var: str) -> str:
    """Read a role password from the environment.

    Falls back to a fixed, clearly-labelled dev-only value ONLY when
    ENVIRONMENT=development — mirrors migration 018's dev-convenience
    pattern exactly. Raises in production/staging so a missing secret
    fails the deploy instead of silently using a guessable password.
    """
    value = os.environ.get(env_var)
    if value:
        return value
    if os.getenv("ENVIRONMENT", "development").lower() == "development":
        return _DEV_FALLBACK_PASSWORDS[env_var]
    raise RuntimeError(
        f"{env_var} is not set. Refusing to create/alter a login role with no "
        f"real password outside development. Set {env_var} via your secret "
        f"manager before running migrations in production/staging."
    )


def _quote_literal(value: str) -> str:
    """Escape a string for safe use inside a single-quoted SQL literal.

    CREATE ROLE / ALTER ROLE do not support bind parameters for PASSWORD —
    it is DDL, not DML. Values here come from trusted, ops-controlled
    environment variables (not end-user input), so literal-escaping by
    doubling embedded single quotes is sufficient, matching the same
    threat model shared/db/rls.py's set_rls_context() documents for its
    own necessarily-interpolated SET LOCAL statement.
    """
    return value.replace("'", "''")


def _ensure_login_role(role: str, password_env_var: str) -> None:
    """Create *role* if it doesn't exist, and always (re)set its password.

    Idempotent: safe to run against a fresh database or one where the role
    already exists (e.g. `pycore_webhook`, which pre-dates this migration
    in some deployments but was never given LOGIN or a known password).
    """
    password = _quote_literal(_resolve_password(password_env_var))
    op.execute(sa.text(f"""
        DO $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN
                CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                    NOBYPASSRLS PASSWORD '{password}';
            ELSE
                ALTER ROLE {role} LOGIN PASSWORD '{password}';
            END IF;
        END
        $$
    """))


def upgrade() -> None:
    # ── 1. pycore_app — the new general-purpose, non-bypass role ────────────
    _ensure_login_role("pycore_app", "PYCORE_APP_DB_PASSWORD")

    for table in _APP_TABLES:
        op.execute(sa.text(
            f"GRANT SELECT, INSERT, UPDATE, DELETE ON {table} TO pycore_app"
        ))
    # tenants has no RLS by design (no per-tenant sensitive rows) — every
    # observed use is a cross-tenant SELECT enumerating active orgs for beat
    # sweeps; nothing in the codebase inserts/updates it, so only SELECT is
    # granted here.
    op.execute(sa.text("GRANT SELECT ON tenants TO pycore_app"))

    # ── 2. Complete migrations 018-020's intent for the narrow bypass roles ──
    # These roles were only ever conditionally altered "IF EXISTS" by
    # 018-020, assuming infra provisioned them. In this deployment none of
    # them reliably existed with LOGIN + a known password, so those
    # migrations' grants have been silent no-ops. This section makes them
    # real without changing what was granted.
    _ensure_login_role("pycore_webhook", "PYCORE_WEBHOOK_DB_PASSWORD")
    op.execute(sa.text("ALTER ROLE pycore_webhook BYPASSRLS"))
    op.execute(sa.text("GRANT INSERT ON webhook_buffer TO pycore_webhook"))
    op.execute(sa.text("GRANT SELECT ON connected_accounts TO pycore_webhook"))

    _ensure_login_role("pycore_recovery", "PYCORE_RECOVERY_DB_PASSWORD")
    op.execute(sa.text("ALTER ROLE pycore_recovery BYPASSRLS"))
    op.execute(sa.text("GRANT SELECT, UPDATE ON webhook_buffer TO pycore_recovery"))

    _ensure_login_role("pycore_token", "PYCORE_TOKEN_DB_PASSWORD")
    op.execute(sa.text("ALTER ROLE pycore_token BYPASSRLS"))
    op.execute(sa.text("GRANT SELECT, UPDATE ON connected_accounts TO pycore_token"))


def downgrade() -> None:
    # Revoke grants and drop the login capability from the narrow roles
    # (leave BYPASSRLS/existence alone — migrations 018-020 already own
    # dropping those, and re-running them independently must stay safe).
    op.execute(sa.text("REVOKE SELECT, UPDATE ON connected_accounts FROM pycore_token"))
    op.execute(sa.text("REVOKE SELECT, UPDATE ON webhook_buffer FROM pycore_recovery"))
    op.execute(sa.text("REVOKE SELECT ON connected_accounts FROM pycore_webhook"))
    op.execute(sa.text("REVOKE INSERT ON webhook_buffer FROM pycore_webhook"))

    op.execute(sa.text("REVOKE SELECT ON tenants FROM pycore_app"))
    for table in _APP_TABLES:
        op.execute(sa.text(
            f"REVOKE SELECT, INSERT, UPDATE, DELETE ON {table} FROM pycore_app"
        ))
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_app') THEN
                DROP ROLE pycore_app;
            END IF;
        END
        $$
    """))
