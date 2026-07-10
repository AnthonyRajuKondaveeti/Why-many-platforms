"""Embedding utilities — wraps OpenAI text-embedding-3-small.

Falls back to a zero vector when OPENAI_API_KEY is absent or the call fails,
so the RAG pipeline degrades gracefully to "no context" rather than crashing.

Dimension: 1536 (text-embedding-3-small default).

Caching
───────
Embeddings are cached in Redis at ``emb:{sha256(text)}`` with a 24-hour TTL.
Identical message bodies (retries, duplicate webhooks) skip the OpenAI call
entirely — the primary source of latency in the AI suggestion pipeline.

Upgrade path for Phase 5:
  Replace embed_text() with a batched version and switch to a locally-hosted
  model (e.g. sentence-transformers/all-MiniLM-L6-v2 via HuggingFace) without
  changing any callers — same function signature, same 1536-dim output.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os

logger = logging.getLogger(__name__)

EMBEDDING_DIM = 1536
_ZERO_VECTOR: list[float] = [0.0] * EMBEDDING_DIM
_CACHE_TTL = 86400  # 24 hours

# Module-level singletons — reuse HTTP connection pool and Redis connection.
_client: "openai.AsyncOpenAI | None" = None  # type: ignore[name-defined]
_redis: "redis.asyncio.Redis | None" = None  # type: ignore[name-defined]


def _get_client() -> "openai.AsyncOpenAI":  # type: ignore[name-defined]
    global _client
    import openai  # noqa: PLC0415
    if _client is None:
        api_key = os.environ.get("OPENAI_API_KEY", "")
        _client = openai.AsyncOpenAI(api_key=api_key, timeout=10.0, max_retries=1)
    return _client


def _get_redis() -> "redis.asyncio.Redis":  # type: ignore[name-defined]
    global _redis
    if _redis is None:
        import redis.asyncio as aioredis  # noqa: PLC0415
        url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
        _redis = aioredis.from_url(url, decode_responses=False)
    return _redis


def _cache_key(text: str) -> str:
    digest = hashlib.sha256(text.encode()).hexdigest()
    return f"emb:{digest}"


async def embed_text(text: str) -> list[float]:
    """Return a 1536-dim embedding for *text*.

    Checks Redis cache first (TTL 24h). On a cache miss, calls OpenAI
    text-embedding-3-small and writes the result back to the cache.
    Returns a zero vector on any failure so callers never raise.
    """
    if not os.environ.get("OPENAI_API_KEY"):
        logger.debug("embed_text: OPENAI_API_KEY not set, returning zero vector")
        return _ZERO_VECTOR.copy()

    cache_key = _cache_key(text)

    # ── Cache read ────────────────────────────────────────────────────────────
    try:
        cached = await _get_redis().get(cache_key)
        if cached:
            logger.debug("embed_text: cache_hit key=%s", cache_key)
            return json.loads(cached)
    except Exception as exc:
        logger.warning("embed_text: cache_read_failed error=%s", type(exc).__name__)

    # ── OpenAI call ───────────────────────────────────────────────────────────
    try:
        response = await _get_client().embeddings.create(
            model="text-embedding-3-small",
            input=text,
        )
        vector = response.data[0].embedding
    except Exception as exc:
        logger.warning(
            "embed_text: OpenAI call failed, returning zero vector error=%s",
            type(exc).__name__,
        )
        return _ZERO_VECTOR.copy()

    # ── Cache write (best-effort) ─────────────────────────────────────────────
    try:
        await _get_redis().set(cache_key, json.dumps(vector), ex=_CACHE_TTL)
    except Exception as exc:
        logger.warning("embed_text: cache_write_failed error=%s", type(exc).__name__)

    return vector
