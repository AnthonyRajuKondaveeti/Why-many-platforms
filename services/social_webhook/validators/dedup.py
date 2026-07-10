"""Redis SETNX dedup check and webhook_buffer fallback writer.

Key pattern: dedup:{platform}:{message_id}
TTL: 86400 seconds (24 hours)

SETNX is atomic — the check and set happen in one command, no race window.
If two workers process the same message_id simultaneously, exactly one wins.

write_to_webhook_buffer
───────────────────────
Called from meta.py when Redis raises ConnectionError or TimeoutError.
Writes the raw webhook payload to the webhook_buffer table so the recovery
worker can re-process it once Redis is restored.  Always returns cleanly —
the webhook route MUST return HTTP 200 regardless.
"""

from __future__ import annotations

import json
import logging

import redis.asyncio as aioredis

from shared.db.rls import set_rls_context
from shared.db.session import get_async_session, init_db

logger = logging.getLogger(__name__)

DEDUP_TTL = 86400  # 24 hours


async def is_duplicate(
    redis_client: aioredis.Redis,
    platform: str,
    message_id: str,
) -> bool:
    """Return True if message_id was already seen (dedup key exists).

    Uses SET NX EX (atomic): sets the key only if it does not exist.
    Returns False (not duplicate) and sets the key if new.
    Returns True (duplicate) if key already exists.
    """
    key = f"dedup:{platform}:{message_id}"
    # SET key 1 NX EX ttl — returns True if key was set (new), None if already existed
    was_set = await redis_client.set(key, b"1", nx=True, ex=DEDUP_TTL)
    return was_set is None  # None means key existed → duplicate


async def write_to_webhook_buffer(
    database_url: str,
    org_id: str,
    platform: str,
    raw_payload: dict,
) -> None:
    """Write raw webhook payload to webhook_buffer when Redis is unavailable.

    Called from meta.py when ConnectionError or TimeoutError is raised by Redis.
    Always returns cleanly — the route must return HTTP 200 regardless.

    Steps:
      1. init_db(database_url) — idempotent, safe to call on every invocation.
      2. Open a session, set RLS context to org_id.
      3. INSERT into webhook_buffer via raw SQL.
      4. Session auto-commits on context manager exit.

    On any DB error the exception is caught and logged as a warning.
    The function never re-raises — the caller's HTTP 200 must not be blocked.
    """
    try:
        init_db(database_url=database_url)

        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            from sqlalchemy import text  # noqa: PLC0415 — local import avoids top-level SA dep

            await session.execute(
                text("""
                    INSERT INTO webhook_buffer (org_id, platform, raw_payload)
                    VALUES (CAST(:org_id AS uuid), :platform, CAST(:raw_payload AS jsonb))
                """),
                {
                    "org_id": org_id,
                    "platform": platform,
                    "raw_payload": json.dumps(raw_payload),
                },
            )
            # get_async_session commits on clean exit; no explicit commit needed.

        logger.info(
            "webhook_buffer.write action=webhook_buffer.write org_id=%s platform=%s",
            org_id,
            platform,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "webhook_buffer.write_failed org_id=%s platform=%s error_type=%s",
            org_id,
            platform,
            type(exc).__name__,
        )
