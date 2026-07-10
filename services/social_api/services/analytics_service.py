"""analytics_service — DB query logic for the social-analytics dashboard.

Metric semantics
────────────────
workers/tasks/analytics.py polls each platform's Graph API and upserts one
post_analytics row per (post, calendar day). The values it stores
(impressions, likes, etc.) are the platform's own CUMULATIVE lifetime counts
for that post as of the poll time, not daily deltas — polling twice in one
day overwrites that day's row (see the upsert's ON CONFLICT), and polling on
a new day adds another cumulative snapshot.

That means:
  - To get a post's current standing, take its MOST RECENT post_analytics
    row (max fetched_at) — summing every row a post has ever accumulated
    would multiply-count the same lifetime totals.
  - A day-by-day trend line is still meaningful: summing each day's
    snapshot across all posts shows total account-wide reach/engagement as
    it stood on that day.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def list_connected_platforms(
    *, session: AsyncSession, org_id: uuid.UUID
) -> list[str]:
    """Return the distinct platforms with an active connected account."""
    result = await session.execute(
        text(
            "SELECT DISTINCT platform FROM connected_accounts "
            "WHERE org_id = :org_id AND is_active = TRUE"
        ),
        {"org_id": str(org_id)},
    )
    return [row[0] for row in result.fetchall()]


async def list_posts_with_latest_analytics(
    *, session: AsyncSession, org_id: uuid.UUID, range_start: datetime
):
    """Published posts in the window, each joined to its most recent
    post_analytics snapshot (NULL metrics if not polled yet)."""
    result = await session.execute(
        text(
            """
            SELECT
                p.id AS post_id,
                p.platform,
                p.post_type,
                p.body,
                p.published_at,
                pa.impressions,
                pa.reach,
                pa.likes,
                pa.comments,
                pa.shares,
                pa.saves
            FROM posts p
            LEFT JOIN LATERAL (
                SELECT impressions, reach, likes, comments, shares, saves
                FROM post_analytics
                WHERE post_analytics.post_id = p.id
                ORDER BY fetched_at DESC
                LIMIT 1
            ) pa ON true
            WHERE p.org_id = :org_id
              AND p.status = 'published'
              AND p.published_at >= :range_start
            ORDER BY p.published_at DESC
            """
        ),
        {"org_id": str(org_id), "range_start": range_start},
    )
    return result.fetchall()


async def get_daily_timeseries(
    *, session: AsyncSession, org_id: uuid.UUID, range_start: datetime
):
    """Sum of each day's cumulative post_analytics snapshots, by calendar day."""
    result = await session.execute(
        text(
            """
            SELECT
                (fetched_at AT TIME ZONE 'UTC')::date AS day,
                SUM(COALESCE(impressions, 0)) AS impressions,
                SUM(
                    COALESCE(likes, 0) + COALESCE(comments, 0)
                    + COALESCE(shares, 0) + COALESCE(saves, 0)
                ) AS engagements
            FROM post_analytics
            WHERE org_id = :org_id AND fetched_at >= :range_start
            GROUP BY day
            ORDER BY day
            """
        ),
        {"org_id": str(org_id), "range_start": range_start},
    )
    return result.fetchall()
