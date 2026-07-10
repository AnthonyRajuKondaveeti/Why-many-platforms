"""analytics_router — GET /social/analytics for the Social Analytics dashboard.

Requires VIEW_ANALYTICS permission. Aggregates real post_analytics /
posts / connected_accounts rows over a caller-selected day range — see
services/social_api/services/analytics_service.py for the metric semantics
(post_analytics rows are cumulative-per-post snapshots, not daily deltas).
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from datetime import UTC, datetime, timedelta

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from services.social_api.services.analytics_service import (
    get_daily_timeseries,
    list_connected_platforms,
    list_posts_with_latest_analytics,
)
from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission

router = APIRouter(tags=["analytics_router"])


# ── Response models ────────────────────────────────────────────────────────────

class AnalyticsTotals(BaseModel):
    impressions: int
    reach: int
    engagements: int
    posts_published: int


class PlatformBreakdown(BaseModel):
    platform: str
    posts: int
    impressions: int
    engagements: int
    engagement_rate: float
    share_pct: float


class TimeseriesPoint(BaseModel):
    date: str
    impressions: int
    engagements: int


class TopPost(BaseModel):
    id: uuid.UUID
    platform: str
    post_type: str
    body_preview: str
    published_at: datetime | None
    impressions: int
    engagements: int


class AnalyticsResponse(BaseModel):
    range_days: int
    totals: AnalyticsTotals
    platforms: list[PlatformBreakdown]
    timeseries: list[TimeseriesPoint]
    top_posts: list[TopPost]


# ── Route ───────────────────────────────────────────────────────────────────────

@router.get("/social/analytics", response_model=AnalyticsResponse)
async def get_social_analytics(
    days: int = Query(30, ge=1, le=90, description="Lookback window: 7, 30, or 90 days"),
    claims: JWTClaims = Depends(require_permission(Permission.VIEW_ANALYTICS)),
    session=Depends(get_authed_session),
) -> AnalyticsResponse:
    org_id = claims.org_id if isinstance(claims.org_id, uuid.UUID) else uuid.UUID(str(claims.org_id))

    range_start_tz = datetime.now(UTC) - timedelta(days=days)
    range_start_naive = range_start_tz.replace(tzinfo=None)

    connected_platforms = await list_connected_platforms(session=session, org_id=org_id)
    post_rows = await list_posts_with_latest_analytics(
        session=session, org_id=org_id, range_start=range_start_tz
    )
    timeseries_rows = await get_daily_timeseries(
        session=session, org_id=org_id, range_start=range_start_naive
    )

    # ── Totals + per-platform aggregation ─────────────────────────────────────
    total_impressions = 0
    total_reach = 0
    total_engagements = 0

    per_platform: dict[str, dict[str, int]] = defaultdict(
        lambda: {"posts": 0, "impressions": 0, "engagements": 0}
    )

    top_posts_data: list[dict] = []

    for row in post_rows:
        impressions = row.impressions or 0
        reach = row.reach or 0
        engagements = (row.likes or 0) + (row.comments or 0) + (row.shares or 0) + (row.saves or 0)

        total_impressions += impressions
        total_reach += reach
        total_engagements += engagements

        platform_str = row.platform.value if hasattr(row.platform, "value") else str(row.platform)
        bucket = per_platform[platform_str]
        bucket["posts"] += 1
        bucket["impressions"] += impressions
        bucket["engagements"] += engagements

        body = row.body or ""
        top_posts_data.append({
            "id": row.post_id,
            "platform": platform_str,
            "post_type": row.post_type.value if hasattr(row.post_type, "value") else str(row.post_type),
            "body_preview": body[:120],
            "published_at": row.published_at,
            "impressions": impressions,
            "engagements": engagements,
        })

    # Platforms with a connected account but zero qualifying posts still show
    # up (at 0) — "only real connected platforms", not just ones with data.
    for p in connected_platforms:
        per_platform.setdefault(p, {"posts": 0, "impressions": 0, "engagements": 0})

    max_impressions = max((b["impressions"] for b in per_platform.values()), default=0)
    platforms = [
        PlatformBreakdown(
            platform=platform,
            posts=bucket["posts"],
            impressions=bucket["impressions"],
            engagements=bucket["engagements"],
            engagement_rate=(
                round(bucket["engagements"] / bucket["impressions"] * 100, 2)
                if bucket["impressions"] > 0
                else 0.0
            ),
            share_pct=(
                round(bucket["impressions"] / max_impressions * 100, 1)
                if max_impressions > 0
                else 0.0
            ),
        )
        for platform, bucket in sorted(per_platform.items())
    ]

    top_posts_data.sort(key=lambda p: p["engagements"], reverse=True)
    top_posts = [TopPost(**p) for p in top_posts_data[:5]]

    timeseries = [
        TimeseriesPoint(
            date=row.day.isoformat(),
            impressions=int(row.impressions or 0),
            engagements=int(row.engagements or 0),
        )
        for row in timeseries_rows
    ]

    return AnalyticsResponse(
        range_days=days,
        totals=AnalyticsTotals(
            impressions=total_impressions,
            reach=total_reach,
            engagements=total_engagements,
            posts_published=len(post_rows),
        ),
        platforms=platforms,
        timeseries=timeseries,
        top_posts=top_posts,
    )
