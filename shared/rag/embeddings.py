"""Embedding utilities — wraps OpenAI text-embedding-3-small.

Falls back to a zero vector when OPENAI_API_KEY is absent or the call fails,
so the RAG pipeline degrades gracefully to "no context" rather than crashing.

Dimension: 1536 (text-embedding-3-small default).

Upgrade path for Phase 5:
  Replace embed_text() with a batched version and switch to a locally-hosted
  model (e.g. sentence-transformers/all-MiniLM-L6-v2 via HuggingFace) without
  changing any callers — same function signature, same 1536-dim output.
"""

from __future__ import annotations

import logging
import os

logger = logging.getLogger(__name__)

EMBEDDING_DIM = 1536
_ZERO_VECTOR: list[float] = [0.0] * EMBEDDING_DIM


async def embed_text(text: str) -> list[float]:
    """Return a 1536-dim embedding for *text*.

    Uses OpenAI text-embedding-3-small when OPENAI_API_KEY is set.
    Returns a zero vector on any failure so callers never raise.

    A zero vector produces maximum cosine distance (1.0) from all real
    embeddings — the similarity query will return no neighbours, which
    is correct behaviour when no API is available.
    """
    api_key = os.environ.get("OPENAI_API_KEY", "")
    if not api_key:
        logger.debug("embed_text: OPENAI_API_KEY not set, returning zero vector")
        return _ZERO_VECTOR.copy()

    try:
        import openai  # noqa: PLC0415
        client = openai.AsyncOpenAI(api_key=api_key, timeout=10.0)
        response = await client.embeddings.create(
            model="text-embedding-3-small",
            input=text,
        )
        return response.data[0].embedding
    except Exception as exc:
        logger.warning(
            "embed_text: OpenAI call failed, returning zero vector error=%s",
            type(exc).__name__,
        )
        return _ZERO_VECTOR.copy()
