"""Redis SETNX dedup check.

Key pattern: dedup:{platform}:{message_id}
TTL: 86400 seconds (24 hours)

SETNX is atomic — the check and set happen in one command, no race window.
If two workers process the same message_id simultaneously, exactly one wins.
"""

import redis.asyncio as aioredis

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
