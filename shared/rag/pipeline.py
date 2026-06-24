"""RAG context pipeline — retrieves accepted reply examples before generation.

build_context(org_id, message_id, body) -> str
──────────────────────────────────────────────
1. Embed the message body via embed_text() (OpenAI or zero-vector fallback).
2. Upsert the embedding into message_embeddings (idempotent, for future lookups).
3. Query top-5 nearest neighbours by cosine distance within the org,
   excluding the current message.
4. For each neighbour, fetch ai_suggestions WHERE accepted = TRUE.
5. Format as a "past message → accepted reply" string for the LLM prompt.

Steps 2 and 3 run in a single DB session (one asyncpg connection) so the
pipeline uses one connection rather than the previous three.

Body is accepted as a parameter — the caller (ai task) already holds it,
so fetching it again from DB was a redundant round-trip.

RLS guarantee
─────────────
Every query runs inside a session that has SET LOCAL app.current_org_id,
so the database enforces tenant isolation at the row level.

Empty history
─────────────
If no accepted suggestions exist (new tenant, no feedback yet), returns "".
The caller must handle this case — an empty context string is valid input
to the LLM prompt builder.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from sqlalchemy import text

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session
from shared.rag.embeddings import embed_text

logger = logging.getLogger(__name__)

_TOP_K = 5

_UPSERT_SQL = text("""
    INSERT INTO message_embeddings (org_id, message_id, embedding)
    VALUES (
        CAST(:org_id AS UUID),
        CAST(:message_id AS UUID),
        CAST(:embedding AS vector)
    )
    ON CONFLICT (message_id)
    DO UPDATE SET embedding = EXCLUDED.embedding
""")

_NEIGHBOUR_SQL = text("""
    SELECT
        m.body          AS message_body,
        s.text          AS suggestion_text
    FROM message_embeddings e
    JOIN inbox_messages   m ON m.id = e.message_id
    JOIN ai_suggestions   s ON s.message_id = e.message_id
                           AND s.accepted = TRUE
    WHERE e.org_id     = CAST(:org_id AS UUID)
      AND e.message_id != CAST(:exclude_id AS UUID)
    ORDER BY e.embedding <=> CAST(:vec AS vector)
    LIMIT :k
""")


def _format_context(pairs: list[dict[str, Any]]) -> str:
    if not pairs:
        return ""
    lines = ["Relevant past conversations with accepted replies:\n"]
    for i, p in enumerate(pairs, start=1):
        lines.append(f"{i}. Customer: {p['body']}")
        lines.append(f"   Reply: {p['suggestion']}\n")
    return "\n".join(lines)


async def build_context(org_id: str, message_id: str, body: str) -> str:
    """Return a formatted RAG context string for the given inbox message.

    Args:
        org_id:     Tenant UUID string.
        message_id: inbox_messages.id UUID string.
        body:       Message text — passed by caller to avoid a redundant DB fetch.

    Returns "" on any error or when no accepted history exists.
    """
    # ── 1. Embed ──────────────────────────────────────────────────────────────
    vector = await embed_text(body)

    if all(v == 0.0 for v in vector):
        logger.debug("rag: zero vector, skipping similarity search message_id=%s", message_id)
        return ""

    vec_json = json.dumps(vector)

    # ── 2+3. Upsert embedding and fetch neighbours in one session ─────────────
    # ON CONFLICT DO UPDATE means the upsert never raises a constraint error,
    # so both operations are safe within a single transaction.
    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                _UPSERT_SQL,
                {"org_id": org_id, "message_id": message_id, "embedding": vec_json},
            )
            rows = await session.execute(
                _NEIGHBOUR_SQL,
                {"org_id": org_id, "exclude_id": message_id, "vec": vec_json, "k": _TOP_K},
            )
            pairs = [
                {"body": r.message_body, "suggestion": r.suggestion_text}
                for r in rows.fetchall()
            ]
    except Exception as exc:
        logger.error(
            "rag: pipeline failed org_id=%s message_id=%s error=%s",
            org_id, message_id, type(exc).__name__,
        )
        return ""

    context = _format_context(pairs)
    logger.info(
        "rag: built context org_id=%s message_id=%s neighbours=%d",
        org_id, message_id, len(pairs),
    )
    return context
