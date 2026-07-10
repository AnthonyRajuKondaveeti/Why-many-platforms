"""Monthly token budget enforcement via Redis atomic Lua script.

Redis key: token_budget:{org_id}:{YYYY-MM}
TTL:       set to the last second of the current month (UTC) on first write.
           After rollover the key does not exist → new month starts at 0.

check_and_consume_budget(org_id, estimated_tokens, redis_client, monthly_limit)
  → True   budget had room; counter has been incremented by estimated_tokens.
  → False  counter + estimated_tokens would exceed monthly_limit; NOT incremented.

The Lua script runs atomically in a single Redis round-trip so two concurrent
tasks that would together exceed the budget cannot both succeed.

Default monthly limit: 100,000 tokens.  Caller can pass a per-org limit
fetched from org config (Phase 5).
"""

from __future__ import annotations

import calendar
import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

DEFAULT_MONTHLY_LIMIT: int = 100_000

# ── Lua script ────────────────────────────────────────────────────────────────
# KEYS[1] = token_budget:{org_id}:{YYYY-MM}
# ARGV[1] = estimated_tokens  (integer)
# ARGV[2] = monthly_limit     (integer)
# ARGV[3] = expireat_unix_ts  (integer — last second of the current month UTC)
#
# Returns 1 if the increment was applied (within budget).
# Returns 0 if adding estimated_tokens would exceed the limit (no write).

_LUA_SCRIPT = """
local key       = KEYS[1]
local increment = tonumber(ARGV[1])
local limit     = tonumber(ARGV[2])
local expire_at = tonumber(ARGV[3])

local current = tonumber(redis.call('GET', key) or 0)

if current + increment > limit then
    return 0
end

redis.call('INCRBY', key, increment)

if redis.call('TTL', key) == -1 then
    redis.call('EXPIREAT', key, expire_at)
end

return 1
"""


def _budget_key(org_id: str, now: datetime | None = None) -> str:
    dt = now or datetime.now(timezone.utc)
    return f"token_budget:{org_id}:{dt.strftime('%Y-%m')}"


def _end_of_month_ts(now: datetime | None = None) -> int:
    """Return the Unix timestamp of the last second of the current month (UTC)."""
    dt = now or datetime.now(timezone.utc)
    last_day = calendar.monthrange(dt.year, dt.month)[1]
    eom = datetime(dt.year, dt.month, last_day, 23, 59, 59, tzinfo=timezone.utc)
    return int(eom.timestamp())


async def check_and_consume_budget(
    org_id: str,
    estimated_tokens: int,
    redis_client=None,
    monthly_limit: int = DEFAULT_MONTHLY_LIMIT,
) -> bool:
    """Atomically check and consume *estimated_tokens* from the monthly budget.

    Returns True if the tokens were consumed (budget had room).
    Returns False if the budget would be exceeded (counter unchanged).

    Args:
        org_id:           Tenant identifier.
        estimated_tokens: Tokens to consume. Rough estimate is acceptable —
                          (prompt_chars + context_chars) // 4 + max_output_tokens.
        redis_client:     Pass the process-level singleton (recommended) so no
                          extra connection is created.  If None, a short-lived
                          client is opened and closed within this call — safe for
                          tests and beat, but creates one TCP round-trip per call.
        monthly_limit:    Override the default 100,000/month cap. Pass a
                          per-org value from org config when available.
    """
    if redis_client is not None:
        return await _eval_budget_lua(
            redis_client, org_id, estimated_tokens, monthly_limit
        )

    # Fallback: open a dedicated client, use it, close it.
    # Workers always pass redis_client so this path is only hit in tests / beat.
    import redis.asyncio as aioredis  # noqa: PLC0415
    async with aioredis.from_url(
        os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
        decode_responses=False,
    ) as _rc:
        return await _eval_budget_lua(_rc, org_id, estimated_tokens, monthly_limit)


async def _eval_budget_lua(
    redis_client,
    org_id: str,
    estimated_tokens: int,
    monthly_limit: int,
) -> bool:
    key = _budget_key(org_id)
    expire_ts = _end_of_month_ts()

    result = await redis_client.eval(
        _LUA_SCRIPT,
        1,                       # number of KEYS
        key,                     # KEYS[1]
        estimated_tokens,        # ARGV[1]
        monthly_limit,           # ARGV[2]
        expire_ts,               # ARGV[3]
    )

    allowed = bool(result)
    if not allowed:
        logger.warning(
            "token_budget: exhausted org_id=%s estimated=%d limit=%d key=%s",
            org_id, estimated_tokens, monthly_limit, key,
        )
    return allowed


async def get_current_usage(org_id: str, redis_client=None) -> int:
    """Return the number of tokens consumed this month (0 if no key)."""
    if redis_client is not None:
        val = await redis_client.get(_budget_key(org_id))
        return int(val) if val else 0

    import redis.asyncio as aioredis  # noqa: PLC0415
    async with aioredis.from_url(
        os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
        decode_responses=True,
    ) as _rc:
        val = await _rc.get(_budget_key(org_id))
        return int(val) if val else 0
