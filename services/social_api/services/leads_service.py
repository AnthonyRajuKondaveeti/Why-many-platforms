"""leads_service — DB query logic for the leads router."""

from __future__ import annotations

import logging
import uuid
from datetime import datetime

from fastapi import HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import joinedload

logger = logging.getLogger(__name__)


async def list_leads(
    *,
    session: AsyncSession,
    org_id: uuid.UUID,
    platform: str | None = None,
    crm_status: str | None = None,
    date_from: str | None = None,
    date_to: str | None = None,
    min_score: int | None = None,
    before: str | None = None,
    limit: int = 50,
    intent_label: str | None = "lead",
):
    """Return (rows, next_cursor) for the leads list endpoint.

    Eagerly loads the source_message relationship via LEFT OUTER JOIN so the
    router can access message body and id without triggering lazy loads.

    Fetches limit+1 rows to detect whether a next page exists; the sentinel
    row is popped and its created_at returned as next_cursor.

    intent_label defaults to "lead" for backward compatibility. Pass None to
    return all intent labels.
    """
    from sqlalchemy import select  # noqa: PLC0415

    from services.social_api.models.lead_model import Lead  # noqa: PLC0415

    stmt = (
        select(Lead)
        .options(joinedload(Lead.source_message))
        .where(Lead.org_id == org_id)
        .order_by(Lead.created_at.desc())
    )

    if intent_label is not None:
        stmt = stmt.where(Lead.intent_label == intent_label)

    if platform is not None:
        stmt = stmt.where(Lead.platform == platform)

    if crm_status == "synced":
        stmt = stmt.where(Lead.crm_synced_at.is_not(None))
    elif crm_status == "pending":
        stmt = stmt.where(Lead.crm_synced_at.is_(None))

    if date_from is not None:
        from_dt = datetime.fromisoformat(date_from)
        stmt = stmt.where(Lead.created_at >= from_dt)

    if date_to is not None:
        to_dt = datetime.fromisoformat(date_to)
        stmt = stmt.where(Lead.created_at <= to_dt)

    if min_score is not None:
        stmt = stmt.where(Lead.intent_score >= min_score)

    if before is not None:
        before_dt = datetime.fromisoformat(before)
        stmt = stmt.where(Lead.created_at < before_dt)

    stmt = stmt.limit(limit + 1)
    result = await session.execute(stmt)
    rows: list[Lead] = list(result.unique().scalars().all())

    next_cursor: str | None = None
    if len(rows) > limit:
        extra = rows.pop()
        next_cursor = extra.created_at.isoformat()

    return rows, next_cursor


async def get_lead(
    *,
    session: AsyncSession,
    org_id: uuid.UUID,
    lead_id: uuid.UUID,
):
    """Return a single lead with its source message, or raise 404."""
    from sqlalchemy import select  # noqa: PLC0415

    from services.social_api.models.lead_model import Lead  # noqa: PLC0415

    result = await session.execute(
        select(Lead)
        .options(joinedload(Lead.source_message))
        .where(Lead.id == lead_id, Lead.org_id == org_id)
    )
    lead = result.unique().scalar_one_or_none()
    if lead is None:
        raise HTTPException(status_code=404, detail="Lead not found")
    return lead
