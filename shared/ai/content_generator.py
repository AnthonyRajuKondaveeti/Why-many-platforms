"""OpenAI chat client — generates social post captions, hashtags, and tone variants.

generate_post_content(prompt, platform, org_id) → ContentGenerationResult | None
──────────────────────────────────────────────────────────────────────────────
Returns None when OPENAI_API_KEY is absent, the response fails validation, or on
any APIError, so callers can map that to a clean HTTP error.

PII rules
─────────
• prompt and generated content are NEVER logged at INFO or above.
• org_id is logged as a UUID only — never with prompt or generated text.
"""

from __future__ import annotations

import logging
import os
import uuid

from pydantic import BaseModel, Field, ValidationError

from shared.ai.openai_client import _get_client

logger = logging.getLogger(__name__)

_MODEL: str = os.environ.get("OPENAI_CONTENT_MODEL", "gpt-4o-mini")
_MAX_TOKENS = 900

_SYSTEM_TEMPLATE = (
    "You are an expert social media copywriter writing for {platform}. "
    "Given a content brief, produce:\n"
    "- \"captions\": exactly 3 distinct, ready-to-post caption options tailored to "
    "{platform}'s style and length conventions, each with fitting emoji use.\n"
    "- \"hashtags\": 8 to 12 relevant hashtags (each starting with #, no spaces).\n"
    "- \"variants\": exactly 3 tone variants of the primary caption idea, one each "
    "labeled \"Professional\", \"Casual\", and \"Bold\".\n\n"
    "Respond with a JSON object ONLY, no explanation, in this exact shape:\n"
    '{{"captions": ["...", "...", "..."], "hashtags": ["#...", ...], '
    '"variants": [{{"label": "Professional", "text": "..."}}, '
    '{{"label": "Casual", "text": "..."}}, {{"label": "Bold", "text": "..."}}]}}'
)


class ContentVariant(BaseModel):
    label: str
    text: str


class ContentGenerationResult(BaseModel):
    captions: list[str] = Field(min_length=1)
    hashtags: list[str] = Field(min_length=1)
    variants: list[ContentVariant] = Field(min_length=1)


async def generate_post_content(
    prompt: str,
    platform: str,
    org_id: uuid.UUID,
) -> ContentGenerationResult | None:
    """Return AI-generated captions, hashtags, and tone variants for *prompt*.

    Returns None when OPENAI_API_KEY is not set, the model response fails
    validation, or on any API error.

    Args:
        prompt:   Content brief from the user. Never logged, never interpolated
                  into the system prompt (prevents prompt injection).
        platform: Target platform (e.g. "Instagram", "LinkedIn"), used only to
                  steer tone/length — not trusted for anything else.
        org_id:   Tenant UUID — logged for tracing, never combined with text.
    """
    if not os.environ.get("OPENAI_API_KEY"):
        logger.debug("generate_post_content: OPENAI_API_KEY not set, skipping org_id=%s", org_id)
        return None

    messages: list[dict[str, str]] = [
        {"role": "system", "content": _SYSTEM_TEMPLATE.format(platform=platform or "social media")},
        {"role": "user", "content": prompt},
    ]

    try:
        response = await _get_client().chat.completions.create(
            model=_MODEL,
            messages=messages,  # type: ignore[arg-type]
            max_tokens=_MAX_TOKENS,
            temperature=0.8,
            response_format={"type": "json_object"},
            stream=False,
        )

        raw = response.choices[0].message.content or "{}"
        try:
            return ContentGenerationResult.model_validate_json(raw)
        except ValidationError:
            logger.warning(
                "generate_post_content: response_invalid org_id=%s",
                org_id,
            )
            return None

    except Exception as exc:
        logger.warning(
            "generate_post_content: API error org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        return None
