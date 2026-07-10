"""OpenAI chat client — generates 2 DM reply suggestions.

generate_replies(message, context, org_id) → list[str]
──────────────────────────────────────────────────────
Returns a list of up to 2 suggestion strings.  On any APIError or when
OPENAI_API_KEY is absent returns an empty list so callers can detect failure.

PII rules
─────────
• message content is NEVER logged at INFO or above.
• org_id is logged as a UUID only — never with message text.
• context (which may contain past message bodies) follows the same rule.
"""

from __future__ import annotations

import logging
import os
import uuid

logger = logging.getLogger(__name__)

import os as _os

# Model name configurable via env var so it can be changed without redeployment.
_MODEL: str = _os.environ.get("OPENAI_REPLY_MODEL", "gpt-4o-mini")
_MAX_TOKENS = 500
# Circuit breaker: after this many consecutive failures the client returns []
# for the next _CB_RESET_SECONDS seconds without calling the API.
_CB_FAILURE_THRESHOLD = 5
_CB_RESET_SECONDS = 120

# In-process state (one per worker process — not shared across processes).
_cb_failures = 0
_cb_open_until: float = 0.0

# Module-level singleton — reuses the HTTP connection pool across calls.
_client: "openai.AsyncOpenAI | None" = None  # type: ignore[name-defined]


def _get_client() -> "openai.AsyncOpenAI":  # type: ignore[name-defined]
    global _client
    import openai  # noqa: PLC0415
    if _client is None:
        _client = openai.AsyncOpenAI(timeout=15.0)
    return _client

_SYSTEM_TEMPLATE = (
    "You are a helpful social media agent for {org_name}. "
    "Write exactly 2 different short reply options for the incoming message. "
    "Separate the two replies with the marker ---NEXT--- on its own line. "
    "Each reply must be 1-3 sentences, professional, and concise. "
    "Never make promises or commitments. These are suggestions only."
)


async def generate_replies(
    message: str,
    context: str,
    org_id: uuid.UUID,
    org_name: str = "your brand",
) -> list[str]:
    """Return up to 2 reply suggestion strings for *message*.

    Returns an empty list when OPENAI_API_KEY is not set or on any API error.

    Args:
        message:  Raw DM body. Never logged at INFO or above.
        context:  RAG context string from build_context(). Not logged.
        org_id:   Tenant UUID — logged for tracing, never combined with text.
        org_name: Display name used in the system prompt.
    """
    global _cb_failures, _cb_open_until

    if not os.environ.get("OPENAI_API_KEY"):
        logger.debug("generate_replies: OPENAI_API_KEY not set, skipping org_id=%s", org_id)
        return []

    # Circuit breaker — fast-fail when OpenAI has been consecutively unavailable
    # so Celery worker slots are not all blocked waiting for API timeouts.
    import time  # noqa: PLC0415
    if _cb_open_until and time.monotonic() < _cb_open_until:
        logger.warning(
            "generate_replies: circuit_open org_id=%s resets_in=%.0fs",
            org_id, _cb_open_until - time.monotonic(),
        )
        return []

    # message is passed as a separate user role — never interpolated into the
    # system prompt.  This prevents prompt injection via crafted message content.
    messages: list[dict[str, str]] = [
        {"role": "system", "content": _SYSTEM_TEMPLATE.format(org_name=org_name)},
    ]
    if context:
        messages.append({"role": "system", "content": context})
    messages.append({"role": "user", "content": message})

    try:
        response = await _get_client().chat.completions.create(
            model=_MODEL,
            messages=messages,  # type: ignore[arg-type]
            max_tokens=_MAX_TOKENS,
            stream=False,
        )

        # Successful call — reset the circuit breaker failure count.
        _cb_failures = 0
        _cb_open_until = 0.0

        full_text: str = (response.choices[0].message.content or "").strip()
        if not full_text:
            return []

        parts = full_text.split("---NEXT---")
        replies = [p.strip() for p in parts if p.strip()]
        return replies[:2]

    except Exception as exc:
        _cb_failures += 1
        if _cb_failures >= _CB_FAILURE_THRESHOLD:
            _cb_open_until = time.monotonic() + _CB_RESET_SECONDS
            logger.error(
                "generate_replies: circuit_tripped after %d failures — "
                "fast-failing for %ds org_id=%s error=%s",
                _cb_failures, _CB_RESET_SECONDS, org_id, type(exc).__name__,
            )
        else:
            logger.warning(
                "generate_replies: API error org_id=%s failures=%d error=%s",
                org_id, _cb_failures, type(exc).__name__,
            )
        return []
