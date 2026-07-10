"""018_webhook_bypassrls — Grant BYPASSRLS to the webhook service role.

Problem
───────
connected_accounts (and webhook_buffer) are created with FORCE ROW LEVEL
SECURITY in migration 001.  The RLS policies check:

    org_id = current_setting('app.current_org_id', true)::uuid

_resolve_org_id() in social_webhook/routers/meta.py queries connected_accounts
*before* it knows the org (that's the whole point of the function), so
app.current_org_id is never set.  current_setting(..., true) returns NULL when
the variable is unset, and NULL != any org_id — so every lookup returns 0 rows
and every inbound webhook is dropped as org_not_found.

The same problem affects the webhook_buffer INSERT fallback: its org_isolation
policy also checks app.current_org_id, so a buffer write without an org context
fails the WITH CHECK and is silently discarded.

Fix
───
Grant BYPASSRLS to pycore_webhook.  Roles with BYPASSRLS always bypass the row
security system even when FORCE ROW LEVEL SECURITY is active (PostgreSQL docs:
"Superusers and roles with the BYPASSRLS attribute always bypass the row
security system when accessing a table").  This is the correct grant because the
webhook service legitimately resolves org_ids across all tenants.

Also grant SELECT on connected_accounts — migration 006 only granted INSERT on
webhook_buffer; the webhook service has no SELECT right on connected_accounts.

Dev convenience
───────────────
The default database_url in settings.py connects as 'pycore', not
'pycore_webhook' (pycore_webhook is an infra-provisioned role that may not
exist in local dev).  When ENVIRONMENT=development the migration also grants
BYPASSRLS to pycore so that _resolve_org_id() works in local dev without
requiring the full infra role setup.  This grant is intentionally omitted for
production and staging.

Superuser requirement
─────────────────────
ALTER ROLE ... BYPASSRLS requires a superuser connection.  Run this migration
with the DBA/infra connection, not the app service account.  Both statements
are wrapped in DO blocks that skip gracefully when the target role does not
exist (e.g. CI pipelines that don't provision infra roles).

Revision ID: 018
Revises: 017
Create Date: 2026-06-30
"""

from __future__ import annotations

import os

import sqlalchemy as sa
from alembic import op

revision = "018"
down_revision = "017"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── Production fix: pycore_webhook ───────────────────────────────────────
    # BYPASSRLS lets the role bypass FORCE ROW LEVEL SECURITY on both
    # connected_accounts (SELECT for org resolution) and webhook_buffer
    # (INSERT for the Redis-unavailable fallback path).
    # SELECT on connected_accounts is a new grant — migration 006 only gave
    # INSERT on webhook_buffer.
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_webhook') THEN
                ALTER ROLE pycore_webhook BYPASSRLS;
                GRANT SELECT ON connected_accounts TO pycore_webhook;
            END IF;
        END
        $$
    """))

    # ── Dev convenience: pycore ───────────────────────────────────────────────
    # Only applied when ENVIRONMENT=development (the default from settings.py).
    # In production the app role must NOT have BYPASSRLS — the webhook service
    # connects as pycore_webhook, not pycore.
    if os.getenv("ENVIRONMENT", "development").lower() == "development":
        op.execute(sa.text("""
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore') THEN
                    ALTER ROLE pycore BYPASSRLS;
                END IF;
            END
            $$
        """))


def downgrade() -> None:
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_webhook') THEN
                REVOKE SELECT ON connected_accounts FROM pycore_webhook;
                ALTER ROLE pycore_webhook NOBYPASSRLS;
            END IF;
        END
        $$
    """))

    if os.getenv("ENVIRONMENT", "development").lower() == "development":
        op.execute(sa.text("""
            DO $$
            BEGIN
                IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore') THEN
                    ALTER ROLE pycore NOBYPASSRLS;
                END IF;
            END
            $$
        """))
