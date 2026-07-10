"""024_instagram_business_account_id — Add platform_business_id to connected_accounts.

Problem
───────
Instagram exposes two independent, non-interchangeable ID namespaces for the
same professional account, depending on which Meta login product issued them:

  - Instagram Login (graph.instagram.com/me) — what our connect flow uses to
    obtain platform_user_id. All messaging/publishing API calls in
    shared/connectors/instagram.py are keyed off this ID and its matching
    access token, and must keep working unchanged.
  - Facebook Login for Business (Page-linked) — the ID exposed via
    Instagram Business Account ID (Page's `instagram_business_account`
    field). This is the ID Meta sends as `entry.id` in webhook deliveries
    when the account's messaging webhook is authorized through Business
    Manager / a linked Facebook Page, independent of which product our own
    OAuth connect flow used.

services/social_webhook/routers/instagram.py resolves org_id by matching
entry.id against connected_accounts.platform_user_id — which silently drops
every real inbound message when the two IDs differ (confirmed in production:
webhook delivered entry_id=17841435165253200, stored platform_user_id was
the Instagram Login ID, no match, entry dropped).

Fix
───
Add a second, nullable identifier column so the webhook resolver can match
on either ID without disturbing platform_user_id (which must stay as the
Instagram Login ID for fetch_messages/send_dm/publish_post to keep working).

Revision ID: 024
Revises: 023
Create Date: 2026-07-04
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "024"
down_revision = "023"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "connected_accounts",
        sa.Column(
            "platform_business_id",
            sa.Text(),
            nullable=True,
            comment=(
                "Facebook-Page-linked Instagram Business Account ID — the "
                "entry.id Meta sends in webhook deliveries when this account's "
                "messaging is authorized via Business Manager / a linked Page. "
                "May differ from platform_user_id (the Instagram Login ID used "
                "for API calls). NULL for platforms other than Instagram, or "
                "Instagram accounts with no linked Facebook Page."
            ),
        ),
    )


def downgrade() -> None:
    op.drop_column("connected_accounts", "platform_business_id")
