"""Redis-backed token-bucket rate limiter per org per platform. Phase 0."""

import time

import redis.asyncio as aioredis

from shared.core.logging import get_logger

logger = get_logger(__name__)


class TokenBucketRateLimiter:
    """
    Sliding-window token bucket stored in Redis.
    Key pattern: ratelimit:{platform}:{org_id}
    """

    def __init__(self, redis_client: aioredis.Redis, capacity: int, refill_rate: float):
        self.redis = redis_client
        self.capacity = capacity          # max tokens
        self.refill_rate = refill_rate    # tokens per second

    async def consume(self, platform: str, org_id: str, tokens: int = 1) -> bool:
        """Returns True if tokens were consumed, False if rate limit exceeded."""
        key = f"ratelimit:{platform}:{org_id}"
        now = time.time()
        # Lua script for atomic token-bucket check
        lua = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local refill_rate = tonumber(ARGV[2])
        local tokens_requested = tonumber(ARGV[3])
        local now = tonumber(ARGV[4])

        local data = redis.call('HMGET', key, 'tokens', 'last_refill')
        local tokens = tonumber(data[1]) or capacity
        local last_refill = tonumber(data[2]) or now

        local elapsed = now - last_refill
        tokens = math.min(capacity, tokens + elapsed * refill_rate)

        if tokens >= tokens_requested then
            tokens = tokens - tokens_requested
            redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
            redis.call('EXPIRE', key, 3600)
            return 1
        else
            redis.call('HMSET', key, 'tokens', tokens, 'last_refill', now)
            redis.call('EXPIRE', key, 3600)
            return 0
        end
        """
        result = await self.redis.eval(  # type: ignore[misc]
            lua, 1, key,
            str(self.capacity), str(self.refill_rate), str(tokens), str(now),
        )
        return bool(result)
