"""011_post_analytics_schema — Evolve post_analytics to the analytics worker contract.

Revision ID: 011
Revises: 010
Create Date: 2026-06-11

What this migration does
────────────────────────
Migration 004 created post_analytics with a minimal schema (no platform column,
no saves, metrics NOT NULL with server_default=0, and pulled_at instead of
fetched_at).  The analytics task written in Phase 6 requires:

  • fetched_at (renamed from pulled_at) — keep NOT NULL; existing rows keep value
  • platform TEXT NOT NULL — analytics dashboard filters by platform without joining
  • saves INTEGER NULL — saves is returned by Instagram but absent from some platforms
  • nullable metrics — not all platforms return all fields; 0-default was misleading
  • engagement_rate dropped — not used by the analytics task; keeps the schema minimal
  • UNIQUE expression index on (post_id, (fetched_at::date)) — enables the upsert in
    workers.tasks.analytics._UPSERT_SQL
  • Composite index on (org_id, post_id, fetched_at DESC) — replaces the two separate
    indexes from migration 004 with a single covering index for the analytics API

All CONCURRENTLY index operations run outside a transaction using the
COMMIT / BEGIN pattern established in migrations 001 and 010.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op


revision = "011"
down_revision = "010"
branch_labels = None
depends_on = None


def upgrade() -> None:
    conn = op.get_bind()

    # All steps use conditional SQL so the migration is safe to re-run after
    # a partial failure (the previous attempt committed DDL but not the
    # Alembic version record).

    # ── 1. Rename pulled_at → fetched_at (idempotent) ────────────────────────
    conn.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'post_analytics' AND column_name = 'pulled_at'
            ) THEN
                ALTER TABLE post_analytics RENAME COLUMN pulled_at TO fetched_at;
            END IF;
        END;
        $$
    """))

    # ── 2. Make metric columns nullable (idempotent) ──────────────────────────
    # ALTER COLUMN … DROP NOT NULL is a no-op if already nullable; likewise
    # ALTER COLUMN … SET DEFAULT / DROP DEFAULT is always safe to repeat.
    for col in ("impressions", "reach", "likes", "comments", "shares"):
        conn.execute(sa.text(
            f"ALTER TABLE post_analytics ALTER COLUMN {col} DROP NOT NULL"
        ))
        conn.execute(sa.text(
            f"ALTER TABLE post_analytics ALTER COLUMN {col} DROP DEFAULT"
        ))

    # ── 3. Add platform column if not present ────────────────────────────────
    conn.execute(sa.text("""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'post_analytics' AND column_name = 'platform'
            ) THEN
                ALTER TABLE post_analytics
                    ADD COLUMN platform TEXT NOT NULL DEFAULT 'unknown';
                ALTER TABLE post_analytics
                    ALTER COLUMN platform DROP DEFAULT;
            END IF;
        END;
        $$
    """))

    # ── 4. Add saves column if not present ───────────────────────────────────
    conn.execute(sa.text("""
        DO $$
        BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'post_analytics' AND column_name = 'saves'
            ) THEN
                ALTER TABLE post_analytics ADD COLUMN saves INTEGER;
            END IF;
        END;
        $$
    """))

    # ── 5. Drop engagement_rate if still present ──────────────────────────────
    conn.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'post_analytics' AND column_name = 'engagement_rate'
            ) THEN
                ALTER TABLE post_analytics DROP COLUMN engagement_rate;
            END IF;
        END;
        $$
    """))

    # ── 6. Convert fetched_at to TIMESTAMP WITHOUT TIME ZONE ─────────────────
    # The expression index (post_id, (fetched_at::date)) requires an IMMUTABLE
    # function. Casting TIMESTAMPTZ→date is STABLE (timezone-dependent).
    # Converting the column to plain TIMESTAMP (UTC) makes ::date IMMUTABLE.
    conn.execute(sa.text("""
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'post_analytics'
                  AND column_name = 'fetched_at'
                  AND data_type = 'timestamp with time zone'
            ) THEN
                ALTER TABLE post_analytics
                    ALTER COLUMN fetched_at TYPE TIMESTAMP WITHOUT TIME ZONE
                    USING fetched_at AT TIME ZONE 'UTC';
            END IF;
        END;
        $$
    """))

    # ── 7. Drop old indexes, create new ones CONCURRENTLY ────────────────────
    conn.execute(sa.text("DROP INDEX IF EXISTS idx_post_analytics_post_id"))
    conn.execute(sa.text("DROP INDEX IF EXISTS idx_post_analytics_org_id"))

    # CONCURRENTLY requires auto-commit mode.
    conn.execute(sa.text("COMMIT"))

    conn.execute(sa.text(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_post_analytics_org_post_fetched "
        "ON post_analytics (org_id, post_id, fetched_at DESC)"
    ))

    # Unique expression index — enables ON CONFLICT (post_id, (fetched_at::date)).
    conn.execute(sa.text(
        "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_post_analytics_post_date "
        "ON post_analytics (post_id, (fetched_at::date))"
    ))

    # Re-open the Alembic transaction for the version table write.
    conn.execute(sa.text("BEGIN"))


def downgrade() -> None:
    conn = op.get_bind()

    # Drop new CONCURRENTLY indexes (outside transaction).
    conn.execute(sa.text("COMMIT"))
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS uq_post_analytics_post_date"
    ))
    conn.execute(sa.text(
        "DROP INDEX CONCURRENTLY IF EXISTS idx_post_analytics_org_post_fetched"
    ))
    conn.execute(sa.text("BEGIN"))

    # Reverse column additions.
    op.drop_column("post_analytics", "saves")
    op.drop_column("post_analytics", "platform")

    # Re-add engagement_rate.
    op.add_column(
        "post_analytics",
        sa.Column(
            "engagement_rate",
            sa.Numeric(5, 4),
            nullable=True,
            comment="(likes + comments + shares) / reach. NULL if reach = 0.",
        ),
    )

    # Restore NOT NULL + server defaults on metric columns.
    for col in ("impressions", "reach", "likes", "comments", "shares"):
        op.alter_column(
            "post_analytics",
            col,
            nullable=False,
            server_default=sa.text("0"),
        )

    # Restore TIMESTAMPTZ and rename back to pulled_at.
    op.execute(sa.text(
        "ALTER TABLE post_analytics "
        "ALTER COLUMN fetched_at TYPE TIMESTAMPTZ "
        "USING fetched_at AT TIME ZONE 'UTC'"
    ))
    op.alter_column("post_analytics", "fetched_at", new_column_name="pulled_at")

    # Restore old indexes.
    conn.execute(sa.text("COMMIT"))
    conn.execute(sa.text(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_post_analytics_post_id "
        "ON post_analytics (post_id, pulled_at DESC)"
    ))
    conn.execute(sa.text(
        "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_post_analytics_org_id "
        "ON post_analytics (org_id, pulled_at DESC)"
    ))
    conn.execute(sa.text("BEGIN"))
