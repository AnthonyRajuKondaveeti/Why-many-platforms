"""RAG context pipeline — two-layer context for inbox reply suggestions.

build_context(org_id, message_id, body) -> str
──────────────────────────────────────────────
Layer 1 — Tenant knowledge base (brand voice, FAQs, policies):
  Query kb_document_chunks for the top-3 chunks nearest to the incoming
  message.  These give the LLM stable, authoritative facts about the brand.

Layer 2 — Accepted reply history:
  1. Embed the message body via embed_text().
  2. Upsert the embedding into message_embeddings (idempotent).
  3. Query top-5 nearest neighbours by cosine distance within the org,
     excluding the current message.
  4. For each neighbour, fetch ai_suggestions WHERE accepted = TRUE.
  These give the LLM examples of the brand's tone and writing style.

Both layers run concurrently (asyncio.gather).  The final context string
clearly separates them so the LLM understands what is factual reference
material vs stylistic examples.

Graceful degradation
────────────────────
Either layer may return empty content independently:
  - New tenant with no documents → Layer 1 empty, Layer 2 used alone.
  - New tenant with no accepted replies → Layer 2 empty, Layer 1 used alone.
  - Both empty (new tenant, no documents) → returns "" as before.
  - Any DB/API error in a layer → that layer returns "" and is silently
    omitted; suggestions continue with whatever context is available.

RLS guarantee
─────────────
Every query runs inside a session with SET LOCAL app.current_org_id, so
the database enforces tenant isolation at the row level.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from sqlalchemy import text

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session
from shared.rag.embeddings import embed_text

logger = logging.getLogger(__name__)

_TOP_K_HISTORY = 5    # Layer 2: past accepted reply pairs
_TOP_K_KB = 3         # Layer 1: knowledge base chunks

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

_KB_CHUNK_SQL = text("""
    SELECT content
    FROM kb_document_chunks
    WHERE org_id = CAST(:org_id AS UUID)
    ORDER BY embedding <=> CAST(:vec AS vector)
    LIMIT :k
""")


def _format_kb_context(chunks: list[str]) -> str:
    if not chunks:
        return ""
    lines = ["Brand knowledge (facts, policies, and product information):\n"]
    for i, chunk in enumerate(chunks, start=1):
        lines.append(f"{i}. {chunk.strip()}\n")
    return "\n".join(lines)


def _format_history_context(pairs: list[dict[str, Any]]) -> str:
    if not pairs:
        return ""
    lines = ["Past conversations with accepted replies (tone and style reference):\n"]
    for i, p in enumerate(pairs, start=1):
        lines.append(f"{i}. Customer: {p['body']}")
        lines.append(f"   Reply: {p['suggestion']}\n")
    return "\n".join(lines)


async def _fetch_kb_chunks(org_id: str, vec_json: str) -> list[str]:
    """Layer 1 — fetch nearest knowledge base chunks. Returns [] on any error."""
    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            rows = await session.execute(
                _KB_CHUNK_SQL,
                {"org_id": org_id, "vec": vec_json, "k": _TOP_K_KB},
            )
            return [r.content for r in rows.fetchall()]
    except Exception as exc:
        logger.warning(
            "rag: kb_chunk query failed org_id=%s error=%s",
            org_id, type(exc).__name__,
        )
        return []


async def _fetch_history_pairs(
    org_id: str, message_id: str, vec_json: str
) -> list[dict[str, Any]]:
    """Layer 2 — upsert embedding and fetch accepted reply neighbours. Returns [] on any error."""
    try:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                _UPSERT_SQL,
                {"org_id": org_id, "message_id": message_id, "embedding": vec_json},
            )
            rows = await session.execute(
                _NEIGHBOUR_SQL,
                {"org_id": org_id, "exclude_id": message_id, "vec": vec_json, "k": _TOP_K_HISTORY},
            )
            return [
                {"body": r.message_body, "suggestion": r.suggestion_text}
                for r in rows.fetchall()
            ]
    except Exception as exc:
        logger.error(
            "rag: history query failed org_id=%s message_id=%s error=%s",
            org_id, message_id, type(exc).__name__,
        )
        return []


async def build_context(org_id: str, message_id: str, body: str) -> str:
    """Return a two-layer RAG context string for the given inbox message.

    Args:
        org_id:     Tenant UUID string.
        message_id: inbox_messages.id UUID string.
        body:       Message text — passed by caller to avoid a redundant DB fetch.

    Returns "" when both layers are empty (new tenant, no documents, no history).
    Never raises — all errors are caught and logged per layer.
    """
    import time as _time  # noqa: PLC0415

    # ── Embed once, share vector across both layers ───────────────────────────
    t_embed = _time.monotonic()
    vector = await embed_text(body)
    logger.info("rag.timing: embed_text=%.3fs message_id=%s", _time.monotonic() - t_embed, message_id)

    if all(v == 0.0 for v in vector):
        logger.debug("rag: zero vector, skipping similarity search message_id=%s", message_id)
        return ""

    vec_json = json.dumps(vector)

    # ── Both layers run concurrently ──────────────────────────────────────────
    t_vec = _time.monotonic()
    kb_chunks, history_pairs = await asyncio.gather(
        _fetch_kb_chunks(org_id, vec_json),
        _fetch_history_pairs(org_id, message_id, vec_json),
    )
    logger.info(
        "rag.timing: pgvector_queries=%.3fs message_id=%s",
        _time.monotonic() - t_vec, message_id,
    )

    logger.info(
        "rag: built context org_id=%s message_id=%s kb_chunks=%d history=%d",
        org_id, message_id, len(kb_chunks), len(history_pairs),
    )

    # ── Combine into one context string — Layer 1 first (facts before style) ──
    parts = []
    kb_ctx = _format_kb_context(kb_chunks)
    hist_ctx = _format_history_context(history_pairs)
    if kb_ctx:
        parts.append(kb_ctx)
    if hist_ctx:
        parts.append(hist_ctx)

    return "\n\n".join(parts)
