"""023_conversations_rls — Enable row-level security on conversations.

Problem
───────
Migration 016 created `conversations` (per-org inbox thread previews —
contact name, last message body, unread count) without ever enabling RLS or
defining a policy on it, unlike every sibling per-tenant table (`posts`,
`inbox_messages`, `leads`, etc. — see migration 001's `_enable_rls`/
`_add_standard_policies`). Live-proven in the 2026-Q3 audit
(docs/audit/2026-Q3-audit.md, Flow 5): querying `conversations` as Org B
returns Org A's rows even under a correctly-scoped, non-superuser,
non-BYPASSRLS role (`pycore_app`, created in migration 022) — this gap is
independent of, and additional to, the superuser-bypass problem that
migration 022 fixes.

Fix
───
Mirror migration 001's exact pattern for a standard per-tenant table:
ENABLE + FORCE ROW LEVEL SECURITY, then SELECT/INSERT/UPDATE/DELETE
policies scoped to `org_id = current_setting('app.current_org_id', true)::uuid`.
`conversations` is not append-only (unread_count/last_message_* are
legitimately updated in place by workers/tasks/inbox.py), so it gets the
full standard policy set, not the append-only variant used for
`leads`/`audit_log`.

Revision ID: 023
Revises: 022
Create Date: 2026-07-03
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "023"
down_revision = "022"
branch_labels = None
depends_on = None

_ORG_CHECK = "org_id = current_setting('app.current_org_id', true)::uuid"


def upgrade() -> None:
    op.execute(sa.text("ALTER TABLE conversations ENABLE ROW LEVEL SECURITY"))
    op.execute(sa.text("ALTER TABLE conversations FORCE ROW LEVEL SECURITY"))

    op.execute(sa.text(
        f"CREATE POLICY conversations_select ON conversations FOR SELECT "
        f"USING ({_ORG_CHECK})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY conversations_insert ON conversations FOR INSERT "
        f"WITH CHECK ({_ORG_CHECK})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY conversations_update ON conversations FOR UPDATE "
        f"USING ({_ORG_CHECK}) WITH CHECK ({_ORG_CHECK})"
    ))
    op.execute(sa.text(
        f"CREATE POLICY conversations_delete ON conversations FOR DELETE "
        f"USING ({_ORG_CHECK})"
    ))


def downgrade() -> None:
    op.execute(sa.text("DROP POLICY IF EXISTS conversations_delete ON conversations"))
    op.execute(sa.text("DROP POLICY IF EXISTS conversations_update ON conversations"))
    op.execute(sa.text("DROP POLICY IF EXISTS conversations_insert ON conversations"))
    op.execute(sa.text("DROP POLICY IF EXISTS conversations_select ON conversations"))
    op.execute(sa.text("ALTER TABLE conversations NO FORCE ROW LEVEL SECURITY"))
    op.execute(sa.text("ALTER TABLE conversations DISABLE ROW LEVEL SECURITY"))
