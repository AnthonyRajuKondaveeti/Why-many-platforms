"""leads_router — GET /social/leads endpoint.

Requires VIEW_LEADS permission (granted to OWNER, ADMIN, ANALYST roles).
Joins leads → inbox_messages for message preview and full body.
Cursor-paginated by leads.created_at DESC using the ``before`` ISO-8601 query
parameter and the limit+1 sentinel technique (same as inbox_router).

Intent score threshold can be applied server-side via ``min_score`` query
parameter; the React client also applies a local slider filter without
re-fetching so the two approaches coexist without conflict.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy.ext.asyncio import AsyncSession

from services.social_api.services.leads_service import list_leads
from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission
from shared.db.enums import IntentLabel, PlatformType

router = APIRouter(tags=["leads"])


# ── Pydantic response models ──────────────────────────────────────────────────

class LeadOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    platform: str | None
    sender_platform_id: str | None
    name: str | None
    email: str | None
    intent_score: int
    intent_label: str
    crm_id: str | None
    crm_synced_at: datetime | None
    crm_status: str = Field(description='"synced" | "pending"')
    created_at: datetime

    # Joined from inbox_messages
    message_id: UUID | None
    message_preview: str | None = Field(description="First 120 chars of message body")
    message_body: str | None


class LeadListResponse(BaseModel):
    leads: list[LeadOut]
    next_cursor: str | None


class CreateLeadRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    email: str | None = Field(None, max_length=320)
    platform: str | None = Field(None, description="Platform slug e.g. 'instagram'")
    note: str | None = Field(None, max_length=2000)

    @field_validator("platform")
    @classmethod
    def validate_platform(cls, v: str | None) -> str | None:
        if v is None or v == "":
            return None
        valid = {p.value for p in PlatformType}
        if v not in valid:
            raise ValueError(f"platform must be one of {sorted(valid)}")
        return v


# ── Helper ────────────────────────────────────────────────────────────────────

def _to_lead_out(lead: Any) -> LeadOut:
    """Translate a Lead ORM row (with eagerly loaded source_message) to LeadOut."""
    msg = lead.source_message
    msg_body: str | None = msg.body if msg is not None else None
    msg_id: uuid.UUID | None = msg.id if msg is not None else None

    platform_str: str | None
    if lead.platform is None:
        platform_str = None
    elif hasattr(lead.platform, "value"):
        platform_str = lead.platform.value
    else:
        platform_str = str(lead.platform)

    return LeadOut(
        id=lead.id,
        platform=platform_str,
        sender_platform_id=lead.sender_platform_id,
        name=lead.name,
        email=lead.email,
        intent_score=lead.intent_score,
        intent_label=(
            lead.intent_label.value
            if hasattr(lead.intent_label, "value")
            else (lead.intent_label or "other")
        ),
        crm_id=lead.crm_id,
        crm_synced_at=lead.crm_synced_at,
        crm_status="synced" if lead.crm_synced_at is not None else "pending",
        created_at=lead.created_at,
        message_id=msg_id,
        message_preview=(msg_body[:120] if msg_body else None),
        message_body=msg_body,
    )


# ── Route ─────────────────────────────────────────────────────────────────────

@router.get("/social/leads", response_model=LeadListResponse)
async def get_leads(
    platform: str | None = Query(None, description="Filter by platform slug, e.g. 'instagram'"),
    crm_status: str | None = Query(None, description='"synced" or "pending"'),
    date_from: str | None = Query(None, description="ISO-8601 lower bound for created_at"),
    date_to: str | None = Query(None, description="ISO-8601 upper bound for created_at"),
    min_score: int | None = Query(None, ge=0, le=100, description="Minimum intent score (0-100)"),
    before: str | None = Query(None, description="Cursor: ISO-8601 created_at of the last seen row"),
    limit: int = Query(50, ge=1, le=100),
    intent_label: str | None = Query("lead", description='Filter by intent label. Default "lead". Pass empty string to return all labels.'),
    claims: JWTClaims = Depends(require_permission(Permission.VIEW_LEADS)),
    session=Depends(get_authed_session),
) -> LeadListResponse:
    org_id = claims.org_id if isinstance(claims.org_id, uuid.UUID) else uuid.UUID(str(claims.org_id))

    rows, next_cursor = await list_leads(
        session=session,
        org_id=org_id,
        platform=platform,
        crm_status=crm_status,
        date_from=date_from,
        date_to=date_to,
        min_score=min_score,
        before=before,
        limit=limit,
        intent_label=intent_label or None,
    )

    return LeadListResponse(
        leads=[_to_lead_out(lead) for lead in rows],
        next_cursor=next_cursor,
    )


@router.post("/social/leads", response_model=LeadOut, status_code=201)
async def create_lead(
    body: CreateLeadRequest,
    claims: JWTClaims = Depends(require_permission(Permission.VIEW_LEADS)),
    session: AsyncSession = Depends(get_authed_session),
) -> LeadOut:
    """Manually create a lead record."""
    from services.social_api.models.lead_model import Lead  # noqa: PLC0415
    from shared.db.rls import set_rls_context  # noqa: PLC0415

    org_id = claims.org_id if isinstance(claims.org_id, uuid.UUID) else uuid.UUID(str(claims.org_id))

    await set_rls_context(session, str(org_id))

    extra: dict = {}
    if body.note:
        extra["note"] = body.note

    lead = Lead(
        org_id=org_id,
        platform=body.platform,
        sender_platform_id=None,
        name=body.name,
        email=body.email,
        intent_score=50,
        intent_label=IntentLabel.LEAD,
        extra=extra,
    )
    session.add(lead)
    await session.flush()
    await session.refresh(lead)
    await session.commit()

    return LeadOut(
        id=lead.id,
        platform=body.platform,
        sender_platform_id=None,
        name=lead.name,
        email=lead.email,
        intent_score=lead.intent_score,
        intent_label=IntentLabel.LEAD.value,
        crm_id=None,
        crm_synced_at=None,
        crm_status="pending",
        created_at=lead.created_at,
        message_id=None,
        message_preview=body.note[:120] if body.note else None,
        message_body=body.note,
    )
