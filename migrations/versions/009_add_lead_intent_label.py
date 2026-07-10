"""009_add_lead_intent_label — Add intent_label enum + column to leads.

Revision ID: 009
Revises: 008
Create Date: 2026-06-10
"""

import sqlalchemy as sa
from alembic import op

revision = "009"
down_revision = "008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Create the enum type (idempotent via DO block).
    op.execute("""
        DO $$ BEGIN
            CREATE TYPE intent_label AS ENUM ('lead', 'support', 'spam', 'other');
        EXCEPTION WHEN duplicate_object THEN NULL;
        END $$
    """)

    op.add_column(
        "leads",
        sa.Column(
            "intent_label",
            sa.Enum("lead", "support", "spam", "other", name="intent_label", create_type=False),
            nullable=False,
            server_default=sa.text("'other'"),
            comment="Classifier label: lead | support | spam | other.",
        ),
    )


def downgrade() -> None:
    op.drop_column("leads", "intent_label")
    op.execute("DROP TYPE IF EXISTS intent_label")
