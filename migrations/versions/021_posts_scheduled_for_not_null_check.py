"""021_posts_scheduled_for_not_null_check — Enforce scheduled_for IS NOT NULL for scheduled posts.

Problem
───────
The Post model documents scheduled_for as "NULL for immediate/draft posts."
A post with status='scheduled' AND scheduled_for IS NULL is therefore a
contradictory state: the beat query in schedule_due_posts contained an
or_(Post.scheduled_for <= now, Post.scheduled_for.is_(None)) clause that
silently matched these rows.  Each 30-second beat tick dispatched a new
publish_post task for every such post.  The Redis NX lock prevented actual
double-publish, but each spurious dispatch consumed a broker slot, logged
"lock busy," and held a lock for up to 300 seconds.

Root cause: the IS NULL branch was added to handle data that should never
exist.  The fix removes the branch from the query and adds a constraint so
the invalid state cannot be created.

Fix
───
1. Backfill: set scheduled_for = NOW() for all posts where status='scheduled'
   AND scheduled_for IS NULL.  This turns the anomalous rows into valid
   immediately-due posts that the beat picks up and publishes on the next
   tick.

2. Add CHECK constraint: status != 'scheduled' OR scheduled_for IS NOT NULL.
   This is a row-level constraint — PostgreSQL evaluates it per row, so it
   correctly allows scheduled_for IS NULL for draft/immediate/published posts
   while rejecting the specific (status='scheduled', scheduled_for IS NULL)
   combination.

Why not a full NOT NULL constraint?
────────────────────────────────────
scheduled_for is legitimately NULL for draft posts (user hasn't chosen a
time yet) and for posts that were immediately dispatched (no scheduling
needed).  A column-level NOT NULL would reject those valid cases.  The CHECK
constraint precisely targets only the status='scheduled' invariant.

Downgrade
─────────
Drops the CHECK constraint.  The backfilled rows keep their scheduled_for
values — they will not revert to NULL.

Revision ID: 021
Revises: 020
Create Date: 2026-06-30
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "021"
down_revision = "020"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── Step 1: backfill anomalous rows ──────────────────────────────────────
    # Any existing status='scheduled' + scheduled_for IS NULL row becomes
    # immediately due so the beat publishes it on the next 30-second tick.
    op.execute(sa.text("""
        UPDATE posts
        SET scheduled_for = NOW()
        WHERE status::text = 'scheduled'
          AND scheduled_for IS NULL
    """))

    # ── Step 2: add constraint ────────────────────────────────────────────────
    # After the backfill the table has no violating rows, so this is safe.
    op.execute(sa.text("""
        ALTER TABLE posts
        ADD CONSTRAINT chk_posts_scheduled_for_required_when_scheduled
        CHECK (status::text != 'scheduled' OR scheduled_for IS NOT NULL)
    """))


def downgrade() -> None:
    op.execute(sa.text("""
        ALTER TABLE posts
        DROP CONSTRAINT IF EXISTS chk_posts_scheduled_for_required_when_scheduled
    """))
