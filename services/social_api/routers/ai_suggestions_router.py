"""ai_suggestions_router — AI suggestion read and feedback endpoints.

Endpoints
─────────
  GET  /social/inbox/{message_id}/suggestion  Latest suggestion for a message.
  PATCH /social/suggestions/{suggestion_id}   Record accepted/rejected feedback.

Auth
────
Both endpoints require a valid JWT.
GET  requires READ_INBOX  — agents and above.
PATCH requires REPLY       — agents and above; analysts are read-only.

RLS
───
All queries go through get_authed_session which calls set_rls_context, so
ai_suggestions rows from other orgs are invisible at the DB level.
"""

from __future__ import annotations

import logging
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from shared.auth.middleware import JWTClaims, get_authed_session
from shared.auth.rbac import Permission, require_permission

logger = logging.getLogger(__name__)

router = APIRouter(tags=["ai_suggestions"])


# ── Response / request models ─────────────────────────────────────────────────

class SuggestionOut(BaseModel):
    id: UUID
    message_id: UUID
    text: str
    model_version: str
    accepted: bool | None


class AcceptedPatch(BaseModel):
    accepted: bool


# ── GET /social/inbox/{message_id}/suggestion ─────────────────────────────────

@router.get(
    "/social/inbox/{message_id}/suggestion",
    response_model=list[SuggestionOut],
)
async def get_suggestion(
    message_id: UUID,
    claims: JWTClaims = Depends(require_permission(Permission.READ_INBOX)),
    session: AsyncSession = Depends(get_authed_session),
) -> list[SuggestionOut]:
    """Return up to 2 AI suggestions for *message_id* (newest batch first).

    Returns 404 when no suggestions exist (spam, budget exhausted, API down)
    so the frontend can hide the panel cleanly.
    """
    from services.social_api.models.ai_suggestion_model import AiSuggestion  # noqa: PLC0415

    result = await session.execute(
        select(AiSuggestion)
        .where(
            AiSuggestion.message_id == message_id,
            AiSuggestion.org_id == claims.org_id,
        )
        .order_by(AiSuggestion.created_at.desc())
        .limit(2)
    )
    suggestions = list(result.scalars().all())

    if not suggestions:
        raise HTTPException(status_code=404, detail="No suggestion available")

    return [
        SuggestionOut(
            id=s.id,
            message_id=s.message_id,
            text=s.text,
            model_version=s.model_version,
            accepted=s.accepted,
        )
        for s in suggestions
    ]


# ── PATCH /social/suggestions/{suggestion_id} ─────────────────────────────────

@router.patch(
    "/social/suggestions/{suggestion_id}",
    response_model=SuggestionOut,
)
async def update_suggestion_accepted(
    suggestion_id: UUID,
    body: AcceptedPatch,
    claims: JWTClaims = Depends(require_permission(Permission.REPLY)),
    session: AsyncSession = Depends(get_authed_session),
) -> SuggestionOut:
    """Record agent feedback (accepted=True/False) on a suggestion.

    accepted=True  → agent used the suggestion (flywheel data for RAG).
    accepted=False → agent dismissed it.

    Returns 404 if the suggestion does not belong to this org (RLS
    defence-in-depth: the DB would also block the row, but we return
    a clean 404 rather than a silent no-op).
    """
    from services.social_api.models.ai_suggestion_model import AiSuggestion  # noqa: PLC0415

    result = await session.execute(
        select(AiSuggestion).where(
            AiSuggestion.id == suggestion_id,
            AiSuggestion.org_id == claims.org_id,
        )
    )
    suggestion = result.scalar_one_or_none()

    if suggestion is None:
        raise HTTPException(status_code=404, detail="Suggestion not found")

    await session.execute(
        update(AiSuggestion)
        .where(AiSuggestion.id == suggestion_id)
        .values(accepted=body.accepted)
    )
    await session.flush()
    await session.refresh(suggestion)

    logger.info(
        "ai_suggestions: feedback org_id=%s suggestion_id=%s accepted=%s user_id=%s",
        claims.org_id,
        suggestion_id,
        body.accepted,
        claims.user_id,
    )

    return SuggestionOut(
        id=suggestion.id,
        message_id=suggestion.message_id,
        text=suggestion.text,
        model_version=suggestion.model_version,
        accepted=body.accepted,
    )
