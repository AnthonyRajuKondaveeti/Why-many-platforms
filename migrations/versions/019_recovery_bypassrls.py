"""019_recovery_bypassrls — Grant BYPASSRLS to the recovery worker role.

Background
──────────
Migration 006 provisioned pycore_recovery with SELECT + UPDATE on
webhook_buffer so the recovery worker can drain buffered rows and mark
them processed.  webhook_buffer (and connected_accounts, which the worker
does not touch) are created with FORCE ROW LEVEL SECURITY in migration 001.

The org_isolation policy on webhook_buffer checks:

    org_id = current_setting('app.current_org_id', true)::uuid

The recovery worker is a cross-tenant sweep — it must see and update ALL
unprocessed rows regardless of org.  It never sets app.current_org_id, so
without BYPASSRLS the SELECT and the subsequent UPDATE both see 0 rows:
the SELECT returns nothing (nothing to process), and any UPDATE issued by
matching on a row id it just selected would also see nothing.  The result
is a sweep that completes successfully but processes zero events, with the
Prometheus gauge reporting a permanently growing backlog.

Why a separate migration from 018
──────────────────────────────────
Migration 018 (webhook_bypassrls) covers the webhook ingest service role
(pycore_webhook), which has a different set of grants and a different
purpose.  Separating the migrations keeps each grant's audit scope clear
and lets infra teams apply them independently per workload.

Role comparison
───────────────
Role             Tables                    Added in    BYPASSRLS source
pycore_webhook   INSERT webhook_buffer     006         018
                 SELECT connected_accounts 018
pycore_recovery  SELECT, UPDATE            006         019 ← this migration
                 webhook_buffer

Dev note
────────
The dev convenience grant (ALTER ROLE pycore BYPASSRLS) is already in
migration 018 and does not need to be repeated here.  Because
down_revision = "018", Alembic guarantees 018 has run before 019, so
the dev pycore role will have BYPASSRLS before this migration executes.

Superuser requirement
─────────────────────
ALTER ROLE ... BYPASSRLS requires a superuser connection.  Run Alembic
migrations with the DBA/infra account.  The DO block is a no-op when the
role does not exist (CI environments that do not provision infra roles).

Revision ID: 019
Revises: 018
Create Date: 2026-06-30
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "019"
down_revision = "018"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # BYPASSRLS lets pycore_recovery bypass FORCE ROW LEVEL SECURITY on
    # webhook_buffer for both the SELECT (fetch rows) and UPDATE (mark
    # processed / increment retry_count).  The role still only has the
    # table-level privileges granted in migration 006 — BYPASSRLS does not
    # expand which tables it can access, only removes the RLS row filter on
    # the tables it already has access to.
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_recovery') THEN
                ALTER ROLE pycore_recovery BYPASSRLS;
            END IF;
        END
        $$
    """))


def downgrade() -> None:
    op.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pycore_recovery') THEN
                ALTER ROLE pycore_recovery NOBYPASSRLS;
            END IF;
        END
        $$
    """))
