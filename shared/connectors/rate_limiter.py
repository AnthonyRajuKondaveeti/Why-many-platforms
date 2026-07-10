"""Redis-backed per-platform, per-org token-bucket rate limiter.

Token-bucket algorithm
──────────────────────
Each (platform, org_id) pair owns one bucket stored as a Redis Hash:
  Key:    rl:{platform}:{org_id}
  Fields: tokens      — current token count (float, stored as string)
          last_refill — Unix timestamp of the last refill (float, stored as string)

On every acquire() call a single Lua script:
  1. Reads current tokens and last_refill.
  2. Refills the bucket: tokens = min(capacity, tokens + elapsed * refill_rate).
  3. If tokens >= 1: decrements by 1, writes back, returns 0 (success).
  4. If tokens < 1:  computes retry_after = ceil((1 - tokens) / refill_rate),
                     writes back the refilled (but not decremented) value,
                     returns retry_after (positive integer, seconds).

The Lua script executes atomically inside Redis.  No WATCH/MULTI/EXEC is
needed because all four operations (read, refill, check, write) are a
single server-side script.  This eliminates the TOCTOU race where two
workers simultaneously check the counter, both see non-zero, and both
decrement — overdrawing the bucket and exceeding the platform limit.

Platform limits
───────────────
┌─────────────┬──────────┬───────────────────────────────────────────┐
│ Platform    │ Capacity │ Refill rate                               │
├─────────────┼──────────┼───────────────────────────────────────────┤
│ instagram   │ 200      │ 200 / 3600 ≈ 0.0556 tokens/s (200 / hr) │
│ facebook    │ 200      │ 200 / 3600                                │
│ linkedin    │ 100      │ 100 / 3600                                │
│ x           │ 300      │ 300 / 900  (300 per 15 min, v2 standard) │
│ youtube     │ 100      │ 100 / 3600                                │
│ telegram    │ 30       │ 30 / 1     (30 msg / s per bot)           │
│ (default)   │ 200      │ 200 / 3600                                │
└─────────────┴──────────┴───────────────────────────────────────────┘

retry_after accuracy
────────────────────
When the bucket holds t tokens (0 ≤ t < 1), the next token arrives in:
  retry_after = ceil((1 − t) / refill_rate)

For Instagram (refill_rate ≈ 0.0556 tok/s):
  t = 0   → retry_after = ceil(1 / 0.0556) = 18 s
  t = 0.9 → retry_after = ceil(0.1 / 0.0556) = 2 s

Fail-open policy
────────────────
If Redis is unavailable, acquire() logs the error and returns without
raising.  A rate-limiter store outage must not stop publishing — the
platform's own 429 responses and the connector's retry_after propagation
act as the secondary safety net.

Bucket TTL
──────────
The Hash is set to expire 2 hours after the last access (EXPIRE 7200).
This is longer than the longest refill window (Instagram's 1 hour) so
the bucket survives quiet periods without losing its current fill level.
If the key does expire, the Lua script initialises a fresh full bucket —
correct behaviour since an hour of silence means the quota has refilled.
"""

from __future__ import annotations

import logging
import time

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

# ── Platform capacity / refill configurations ─────────────────────────────────
# (capacity_tokens, refill_rate_tokens_per_second)

_LIMITS: dict[str, tuple[int, float]] = {
    "instagram": (200, 200 / 3600),   # Instagram Graph API: 200 calls / hr / token
    "facebook":  (200, 200 / 3600),   # Meta Graph API shares the same envelope
    "linkedin":  (100, 100 / 3600),   # LinkedIn Marketing API: conservative estimate
    "x":         (300, 300 / 900),    # Twitter v2 standard tier: 300 / 15 min
    "youtube":   (100, 100 / 3600),   # YouTube Data API v3: conservative estimate
    "telegram":  (30,  1.0),          # Telegram Bot API: 30 msg / s per bot
}
_DEFAULT_LIMITS: tuple[int, float] = (200, 200 / 3600)


# ── Exception ─────────────────────────────────────────────────────────────────

class RateLimitExceeded(Exception):
    """Raised by RedisRateLimiter.acquire() when the token bucket is empty.

    The caller (publish_post task) catches this, sets the post back to
    status=scheduled with scheduled_for = NOW() + retry_after, and returns
    without incrementing retry_count or triggering Celery retry logic.
    """

    def __init__(self, platform: str, org_id: str, retry_after: int) -> None:
        self.platform = platform
        self.org_id = org_id
        self.retry_after = retry_after
        super().__init__(
            f"rate limit exceeded: {platform}/{org_id} — retry in {retry_after}s"
        )


# ── Lua script ────────────────────────────────────────────────────────────────

# KEYS[1]  bucket key            e.g. "rl:instagram:<org_id>"
# ARGV[1]  capacity              integer, max tokens in the bucket
# ARGV[2]  refill_rate           float, tokens added per second
# ARGV[3]  now                   float, current Unix timestamp
#
# Returns 0           on success (one token consumed).
# Returns retry_after on failure (positive integer, seconds until next token).
_LUA_ACQUIRE = """
local key         = KEYS[1]
local capacity    = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now         = tonumber(ARGV[3])

local data        = redis.call('HMGET', key, 'tokens', 'last_refill')
local tokens      = tonumber(data[1])
local last_refill = tonumber(data[2])

if tokens == nil then
    -- First access: initialise a full bucket.
    tokens     = capacity
    last_refill = now
else
    -- Refill based on elapsed wall-clock time, capped at capacity.
    local elapsed = now - last_refill
    tokens = math.min(capacity, tokens + elapsed * refill_rate)
end

if tokens >= 1 then
    -- Token available: consume one, persist, signal success.
    tokens = tokens - 1
    redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill', tostring(now))
    redis.call('EXPIRE', key, 7200)
    return 0
else
    -- Bucket empty: persist the refilled (but un-decremented) state and
    -- return the number of seconds until the next token arrives.
    local deficit      = 1 - tokens
    local retry_after  = math.ceil(deficit / refill_rate)
    redis.call('HSET', key, 'tokens', tostring(tokens), 'last_refill', tostring(now))
    redis.call('EXPIRE', key, 7200)
    return retry_after
end
"""


# ── Rate limiter ──────────────────────────────────────────────────────────────

class RedisRateLimiter:
    """Token-bucket rate limiter with per-platform, per-org buckets in Redis.

    Args:
        redis: Async Redis client.  ``decode_responses`` may be True or False;
               only HMGET / HSET / EXPIRE / EVAL are used, all of which accept
               both bytes and strings on the wire.
    """

    def __init__(self, redis: aioredis.Redis) -> None:
        self._redis = redis

    async def acquire(self, platform: str, org_id: str) -> None:
        """Atomically consume one token from the bucket.

        Raises:
            RateLimitExceeded: when the bucket is empty, carrying the number
                of seconds the caller should wait before retrying.

        On Redis errors the call is allowed through (fail-open) and the error
        is logged at ERROR level.
        """
        try:
            await self._acquire(platform, org_id)
        except RateLimitExceeded:
            raise
        except Exception as exc:
            logger.error(
                "rate_limiter: Redis error in acquire() — failing open. "
                "platform=%s org_id=%s error=%s",
                platform,
                org_id,
                type(exc).__name__,
            )

    async def _acquire(self, platform: str, org_id: str) -> None:
        capacity, refill_rate = _LIMITS.get(platform, _DEFAULT_LIMITS)
        key = f"rl:{platform}:{org_id}"
        now = time.time()

        result = int(
            await self._redis.eval(  # type: ignore[misc]
                _LUA_ACQUIRE,
                1,           # number of KEYS
                key,         # KEYS[1]
                str(capacity),
                str(refill_rate),
                str(now),
            )
        )

        if result == 0:
            logger.debug(
                "rate_limiter: token consumed. platform=%s org_id=%s",
                platform,
                org_id,
            )
            return

        logger.warning(
            "rate_limiter: bucket empty — retry in %ds. platform=%s org_id=%s",
            result,
            platform,
            org_id,
        )
        raise RateLimitExceeded(platform=platform, org_id=org_id, retry_after=result)
