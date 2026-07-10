"""020_token_bypassrls — Grant BYPASSRLS to the token refresh worker role.

Problem
───────
workers/tasks/token.py:_async_refresh() queries connected_accounts cross-tenant
to discover distinct org_ids with tokens expiring within the next hour.
connected_accounts has FORCE ROW LEVEL SECURITY (migration 001).  The policy:

    org_id = current_setting('app.current_org_id', true)::uuid

The discovery query runs before any org context is established (that is the
whole point of the query), so current_setting returns NULL and the policy
matches zero rows.  The sweep reports success but refreshes nothing.

Per-org sub-queries in _refresh_org() and token UPDATE writes in _do_refresh()
are unaffected — they call set_rls_context(session, org_id) first.  Only the
initial cross-tenant discovery needs BYPASSRLS.

Fix
───
Grant BYPASSRLS to pycore_token.  Also grant SELECT and UPDATE on
connected_accounts — the token worker reads expiring account records and
writes refreshed tokens back.

Role comparison
───────────────
Role             Tables                    Added in    BYPASSRLS source
pycore_webhook   INSERT webhook_buffer     006         018
                 SELECT connected_accounts 018
pycore_recovery  SELECT, UPDATE            006         019
                 webhook_buffer
pycore_token     SELECT, UPDATE            —           020 ← this migration
                 connected_accounts

Dev note
────────
The dev convenience grant (ALTER ROLE pycore BYPASSRLS) is already in
migration 018.  Because down_revision = "019" (which chains to 018), Alembic
guarantees 018 has run before 020, so the dev pycore role will already have
BYPASSRLS in local development.  The DO block here is a no-op in dev when
DATABASE_URL connects as pycore rather than pycore_token.

Superuser requirement
─────────────────────
ALTER ROLE ... BYPASSRLS requires a superuser connection.  Run Alembic
migrations with the DBA/infra account.  The DO block skips gracefully when
pycore_token does not exist (CI environments that do not provision infra roles).

Revision ID: 020
Revises: 019
Create Date: 2026-06-30
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "020"
down_revision = "019"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # BYPASSRLS lets pycore_token bypass FORCE ROW LEVEL SECURITY on
    # connected_accounts for the initial cross-tenant org_id discovery query in
    # workers/tasks/token.py:_async_refresh().  Per-org reads and writes
    # continue to use set_rls_context() as before.
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_token') THEN
                ALTER ROLE pycore_token BYPASSRLS;
                GRANT SELECT, UPDATE ON connected_accounts TO pycore_token;
            END IF;
        END
        $$
    """))


def downgrade() -> None:
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_token') THEN
                REVOKE SELECT, UPDATE ON connected_accounts FROM pycore_token;
                ALTER ROLE pycore_token NOBYPASSRLS;
            END IF;
        END
        $$
    """))
