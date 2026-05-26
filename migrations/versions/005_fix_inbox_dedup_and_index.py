"""005_fix_inbox_dedup_and_index — Fix inbox dedup scope and rename index.

Revision ID: 005
Revises: 004
Create Date: 2026-05-26

What this migration does
─────────────────────────
Addresses two Phase 0 audit failures:

CF-09 — Inbox dedup constraint had wrong scope (included org_id).
  OLD: UNIQUE(org_id, platform, platform_message_id)
       → Same platform_message_id could exist for two different orgs, allowing
         duplicates on webhook replays that span tenant boundaries.
  NEW: UNIQUE(platform, platform_message_id)
       → Platform message IDs are globally unique per platform by design.
         RLS still prevents cross-tenant reads at query time. The constraint
         guarantees at-most-one row per (platform, message_id) globally.

NCF-03 — Index idx_inbox_messages_org_created renamed to idx_inbox_org_received.
  OLD name: idx_inbox_messages_org_created
  NEW name: idx_inbox_org_received
  Columns and partial filter unchanged: (org_id, created_at DESC) WHERE status != 'replied'
  The new name correctly expresses intent: "messages received per org, unactioned only".

Execution order
───────────────
Phase 1 — Transactional DDL (inside Alembic's implicit transaction):
  • Drop old UNIQUE constraint
  • Create new platform-scoped UNIQUE constraint

Phase 2 — Non-transactional (after explicit COMMIT):
  • DROP INDEX CONCURRENTLY old_name
  • CREATE INDEX CONCURRENTLY new_name
  • BEGIN to re-enter transaction for Alembic version write

Down migration
──────────────
Reverses both changes: drops new constraint/index, restores old ones.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

# ── Migration metadata ────────────────────────────────────────────────────────

revision = "005"
down_revision = "004"
branch_labels = None
depends_on = None


# ── Upgrade ───────────────────────────────────────────────────────────────────

def upgrade() -> None:
    # Bind the raw connection so we can issue explicit COMMIT/BEGIN for
    # CONCURRENTLY index operations (which cannot run inside a transaction).
    conn = op.get_bind()

    # ════════════════════════════════════════════════════════════════════════
    # Phase 1 — Transactional DDL
    # Alembic wraps this in a transaction automatically.
    # ════════════════════════════════════════════════════════════════════════

    # CF-09: Replace org-scoped UNIQUE with platform-scoped UNIQUE.
    # Drop must come before create to avoid temporary duplicate-key violations.
    op.drop_constraint(
        "uq_inbox_messages_org_platform_msg",
        "inbox_messages",
        type_="unique",
    )
    op.create_unique_constraint(
        "uq_inbox_messages_platform_msg",
        "inbox_messages",
        ["platform", "platform_message_id"],
    )

    # ════════════════════════════════════════════════════════════════════════
    # Phase 2 — Non-transactional: CONCURRENTLY index operations
    # CREATE/DROP INDEX CONCURRENTLY cannot run inside a transaction block.
    # Explicit COMMIT ends the Alembic transaction, allowing CONCURRENTLY
    # operations to proceed. BEGIN re-enters a transaction so Alembic can
    # write the alembic_version row normally.
    # ════════════════════════════════════════════════════════════════════════
    conn.execute(sa.text("COMMIT"))

    # NCF-03: Rename the inbox pagination index.
    # Drop old name, create new name — same columns and partial filter.
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS idx_inbox_messages_org_created"
    ))
    conn.execute(sa.text(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_inbox_org_received "
        "ON inbox_messages (org_id, created_at DESC) "
        "WHERE status != 'replied'"
    ))

    # Re-enter transaction for Alembic version write.
    conn.execute(sa.text("BEGIN"))


# ── Downgrade ─────────────────────────────────────────────────────────────────

def downgrade() -> None:
    conn = op.get_bind()

    # ── Phase 1 — Transactional ───────────────────────────────────────────────

    # Restore org-scoped UNIQUE constraint.
    op.drop_constraint(
        "uq_inbox_messages_platform_msg",
        "inbox_messages",
        type_="unique",
    )
    op.create_unique_constraint(
        "uq_inbox_messages_org_platform_msg",
        "inbox_messages",
        ["org_id", "platform", "platform_message_id"],
    )

    # ── Phase 2 — Non-transactional ──────────────────────────────────────────

    conn.execute(sa.text("COMMIT"))

    # Restore old index name.
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS idx_inbox_org_received"
    ))
    conn.execute(sa.text(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_inbox_messages_org_created "
        "ON inbox_messages (org_id, created_at DESC) "
        "WHERE status != 'replied'"
    ))

    conn.execute(sa.text("BEGIN"))
