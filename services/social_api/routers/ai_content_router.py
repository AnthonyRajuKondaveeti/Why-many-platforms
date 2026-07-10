"""ai_content_router — AI social post content generation.

Endpoints
─────────
  POST /social/ai/content/generate  Generate captions/hashtags/tone variants.

Auth
────
Requires Permission.SCHEDULE_POST — same permission as post creation, since
this generates content destined for a post (OWNER/ADMIN, not AGENT/ANALYST).

Budget
──────
Consumes from the org's monthly AI token budget (shared.ai.token_budget)
before calling OpenAI, same guard used by the DM-suggestion pipeline.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

from shared.auth.middleware import JWTClaims
from shared.auth.rbac import Permission, require_permission

logger = logging.getLogger(__name__)

router = APIRouter(tags=["ai_content"])


# ── Request / response models ──────────────────────────────────────────────────

class GenerateContentRequest(BaseModel):
    prompt: str = Field(min_length=1, max_length=2000)
    platform: str = Field(default="Instagram", max_length=32)


class ContentVariantOut(BaseModel):
    label: str
    text: str


class GenerateContentResponse(BaseModel):
    captions: list[str]
    hashtags: list[str]
    variants: list[ContentVariantOut]


# ── POST /social/ai/content/generate ────────────────────────────────────────────

@router.post(
    "/social/ai/content/generate",
    response_model=GenerateContentResponse,
)
async def generate_content(
    body: GenerateContentRequest,
    request: Request,
    claims: JWTClaims = Depends(require_permission(Permission.SCHEDULE_POST)),
) -> GenerateContentResponse:
    """Generate caption/hashtag/tone-variant suggestions for a social post.

    Returns 429 when the org's monthly AI budget is exhausted, and 502 when
    OpenAI is unavailable or the response fails validation.
    """
    from shared.ai.content_generator import generate_post_content  # noqa: PLC0415
    from shared.ai.token_budget import check_and_consume_budget  # noqa: PLC0415

    estimated_tokens = len(body.prompt) // 4 + 900
    budget_ok = await check_and_consume_budget(
        str(claims.org_id), estimated_tokens, redis_client=request.app.state.redis
    )
    if not budget_ok:
        logger.warning("ai_content: budget_exhausted org_id=%s", claims.org_id)
        raise HTTPException(status_code=429, detail="Monthly AI content budget exhausted")

    result = await generate_post_content(body.prompt, body.platform, claims.org_id)
    if result is None:
        raise HTTPException(status_code=502, detail="Content generation is currently unavailable")

    logger.info(
        "ai_content: generated org_id=%s user_id=%s platform=%s",
        claims.org_id, claims.user_id, body.platform,
    )

    return GenerateContentResponse(
        captions=result.captions,
        hashtags=result.hashtags,
        variants=[ContentVariantOut(label=v.label, text=v.text) for v in result.variants],
    )
