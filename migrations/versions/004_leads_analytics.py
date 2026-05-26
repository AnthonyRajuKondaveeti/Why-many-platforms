"""004_leads_analytics — post_analytics table (Phase 5 analytics module).

Revision ID: 004
Revises: 003
Create Date: 2026-05-25

What changed from the original 004
────────────────────────────────────
• The `leads` table was originally here but has been moved to migration 001
  as part of the Phase 2 base schema consolidation.
• The `post_analytics` table remains here — it belongs to the Phase 5
  analytics module, not the core Phase 2 schema.
• RLS predicate updated from ``app.tenant_id`` to ``app.current_org_id``
  to match the correct setting name used across the codebase.

post_analytics design
──────────────────────
A single analytics row is created per (post, pull_window). The analytics
worker polls each published post on a configurable schedule (15 min, 1 h,
24 h, 7 d) and upserts a new row for each pull. The `pulled_at` column
records when the metrics were fetched from the platform API; staleness is
defined as NOW() - MAX(pulled_at) > threshold.
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import UUID

revision = "004"
down_revision = "003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "post_analytics",
        sa.Column(
            "id",
            UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", UUID(as_uuid=True), nullable=False),
        sa.Column(
            "post_id",
            UUID(as_uuid=True),
            sa.ForeignKey("posts.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column(
            "pulled_at",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="When these metrics were fetched from the platform API.",
        ),
        sa.Column(
            "reach",
            sa.Integer,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "impressions",
            sa.Integer,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "likes",
            sa.Integer,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "comments",
            sa.Integer,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "shares",
            sa.Integer,
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column(
            "engagement_rate",
            sa.Numeric(5, 4),
            nullable=True,
            comment="(likes + comments + shares) / reach. NULL if reach = 0.",
        ),
    )

    op.execute("ALTER TABLE post_analytics ENABLE ROW LEVEL SECURITY")
    op.execute("ALTER TABLE post_analytics FORCE ROW LEVEL SECURITY")

    _org_check = "org_id = current_setting('app.current_org_id', true)::uuid"
    op.execute(
        f"CREATE POLICY post_analytics_select ON post_analytics "
        f"FOR SELECT USING ({_org_check})"
    )
    op.execute(
        f"CREATE POLICY post_analytics_insert ON post_analytics "
        f"FOR INSERT WITH CHECK ({_org_check})"
    )
    op.execute(
        f"CREATE POLICY post_analytics_update ON post_analytics "
        f"FOR UPDATE USING ({_org_check}) WITH CHECK ({_org_check})"
    )
    op.execute(
        f"CREATE POLICY post_analytics_delete ON post_analytics "
        f"FOR DELETE USING ({_org_check})"
    )

    # CONCURRENTLY index — commit first
    conn = op.get_bind()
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


def downgrade() -> None:
    for policy in ("post_analytics_select", "post_analytics_insert",
                   "post_analytics_update", "post_analytics_delete"):
        op.execute(f"DROP POLICY IF EXISTS {policy} ON post_analytics")
    op.drop_table("post_analytics")
