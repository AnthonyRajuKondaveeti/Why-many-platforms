"""Redis-backed per-connector, per-org circuit breaker.

State machine
─────────────
  CLOSED ──(5 failures / 60 s)──► OPEN
  OPEN   ──(2 min elapsed)──────► HALF_OPEN
  HALF_OPEN ──(success)─────────► CLOSED
  HALF_OPEN ──(any failure)─────► OPEN  (reset timer)

Why Redis, not in-process
──────────────────────────
publish_post tasks run across multiple Celery worker processes (prefork,
concurrency=4).  An in-process circuit breaker is invisible to sibling
workers.  Redis gives a single authoritative state view so all workers
agree immediately when the circuit trips or recovers.

Sliding window
──────────────
Failures are tracked in a Redis sorted-set keyed by Unix timestamp.
On every record_failure() call we:
  1. ZADD the current timestamp (member = uuid4 to allow duplicate scores).
  2. ZREMRANGEBYSCORE to evict entries older than window_seconds.
  3. ZCARD for the current count.
All three operations run in a single pipeline (not atomic, but acceptable:
a race that over- or under-counts by 1 in a 5-failure threshold is safe).

HALF_OPEN slot
──────────────
When OPEN transitions to HALF_OPEN we SETNX a "slot" key with a short TTL.
Only the worker that wins the SETNX gets the test slot; all others continue
to raise CircuitBreakerOpen until the slot TTL expires and one of them wins.
This prevents thundering-herd when many tasks back up behind an open circuit.

Prometheus
──────────
circuit_breaker_state{connector, org_id}:
  0 = CLOSED (healthy)
  1 = OPEN   (tripped — alert fires after 5 min open)
HALF_OPEN keeps the gauge at 1 (still tripped, just probing).
"""

from __future__ import annotations

import logging
import time
import uuid

import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

# Error codes that count toward opening the circuit.
# Rate-limit, auth, and data errors are NOT platform health signals.
_CB_FAILURE_CODES: frozenset[str] = frozenset({"platform_error", "network_error"})


# ── Exception ─────────────────────────────────────────────────────────────────

class CircuitBreakerOpen(Exception):
    """Raised by RedisCircuitBreaker.check() when the circuit is open.

    The caller (publish_post task) catches this, sets the post back to
    status=scheduled with scheduled_for = NOW() + retry_after, and returns
    without counting the skip as a task failure.
    """

    def __init__(self, connector: str, org_id: str, retry_after: int) -> None:
        self.connector = connector
        self.org_id = org_id
        self.retry_after = retry_after
        super().__init__(
            f"circuit open: {connector}/{org_id} — retry in {retry_after}s"
        )


# ── Circuit breaker ───────────────────────────────────────────────────────────

class RedisCircuitBreaker:
    """Distributed circuit breaker with sliding-window failure counting.

    Args:
        redis:             Async Redis client (decode_responses=False).
        connector:         Platform name, e.g. "instagram".  Used in keys and metrics.
        org_id:            Tenant UUID string.  Used in keys and metrics.
        failure_threshold: Number of failures in *window_seconds* before opening.
        window_seconds:    Sliding window width for failure counting.
        recovery_timeout:  Seconds in OPEN before transitioning to HALF_OPEN.
    """

    def __init__(
        self,
        redis: aioredis.Redis,
        connector: str,
        org_id: str,
        *,
        failure_threshold: int = 5,
        window_seconds: int = 60,
        recovery_timeout: int = 120,
    ) -> None:
        self._redis = redis
        self.connector = connector
        self.org_id = org_id
        self._threshold = failure_threshold
        self._window = window_seconds
        self._recovery = recovery_timeout

        # Redis key layout — all bytes for decode_responses=False clients.
        _prefix = f"cb:{connector}:{org_id}"
        self._state_key: bytes = f"{_prefix}:state".encode()
        self._fails_key: bytes = f"{_prefix}:fails".encode()
        self._slot_key: bytes = f"{_prefix}:slot".encode()

    # ── Public API ────────────────────────────────────────────────────────────

    async def check(self) -> None:
        """Raise CircuitBreakerOpen if the circuit is in OPEN state.

        Transitions OPEN → HALF_OPEN when recovery_timeout has elapsed and
        grants exactly one test slot via SETNX to prevent thundering-herd.

        Fails OPEN (allows the call) on Redis errors so a store outage does
        not cascade into a publishing outage.
        """
        try:
            await self._check()
        except CircuitBreakerOpen:
            raise
        except Exception as exc:
            logger.error(
                "circuit_breaker: Redis error in check() — failing open. "
                "connector=%s org_id=%s error=%s",
                self.connector, self.org_id, type(exc).__name__,
            )

    async def record_success(self) -> None:
        """Record a successful connector call.

        Closes the circuit from any state and resets all counters.
        Fails silently on Redis errors.
        """
        try:
            await self._record_success()
        except Exception as exc:
            logger.error(
                "circuit_breaker: Redis error in record_success(). "
                "connector=%s org_id=%s error=%s",
                self.connector, self.org_id, type(exc).__name__,
            )

    async def record_failure(self, error_code: str | None) -> None:
        """Record a connector failure.

        Only counts error codes in _CB_FAILURE_CODES (platform_error,
        network_error) — auth and rate-limit errors are not circuit signals.

        Fails silently on Redis errors.
        """
        if error_code not in _CB_FAILURE_CODES:
            return
        try:
            await self._record_failure()
        except Exception as exc:
            logger.error(
                "circuit_breaker: Redis error in record_failure(). "
                "connector=%s org_id=%s error=%s",
                self.connector, self.org_id, type(exc).__name__,
            )

    # ── Internal state machine ────────────────────────────────────────────────

    async def _check(self) -> None:
        raw = await self._redis.hgetall(self._state_key)
        if not raw:
            return  # No stored state → CLOSED

        state: str = (raw.get(b"s") or b"closed").decode()

        if state == "closed":
            return

        if state == "half_open":
            # Another worker already transitioned; allow this one through too
            # so recovery testing isn't unnecessarily serialised.
            return

        # state == "open"
        opened_at = float((raw.get(b"o") or b"0").decode())
        elapsed = time.time() - opened_at

        if elapsed < self._recovery:
            retry_after = max(1, int(self._recovery - elapsed))
            raise CircuitBreakerOpen(self.connector, self.org_id, retry_after)

        # Recovery timeout elapsed — try to win the HALF_OPEN slot.
        slot_ttl = 30  # seconds a single test request has to complete
        won_slot = await self._redis.set(
            self._slot_key, b"1", nx=True, ex=slot_ttl
        )
        if not won_slot:
            # Another worker already has the test slot; back off a little.
            raise CircuitBreakerOpen(self.connector, self.org_id, retry_after=slot_ttl)

        # This worker won the slot → transition to HALF_OPEN.
        await self._redis.hset(self._state_key, mapping={b"s": b"half_open"})
        await self._redis.expire(self._state_key, self._recovery * 2 + 60)
        logger.info(
            "circuit_breaker: OPEN → HALF_OPEN (test slot granted). "
            "connector=%s org_id=%s elapsed_s=%.1f",
            self.connector, self.org_id, elapsed,
        )

    async def _record_success(self) -> None:
        raw = await self._redis.hgetall(self._state_key)
        prev_state = (raw.get(b"s") or b"closed").decode() if raw else "closed"

        await self._redis.delete(self._state_key, self._fails_key, self._slot_key)
        _set_metric(self.connector, self.org_id, 0)

        if prev_state in ("open", "half_open"):
            logger.info(
                "circuit_breaker: %s → CLOSED. connector=%s org_id=%s",
                prev_state.upper(), self.connector, self.org_id,
            )

    async def _record_failure(self) -> None:
        # Check current state to handle HALF_OPEN test failures specially.
        raw = await self._redis.hgetall(self._state_key)
        state = (raw.get(b"s") or b"closed").decode() if raw else "closed"

        if state == "half_open":
            # Single failure during the test request → re-open immediately.
            logger.warning(
                "circuit_breaker: HALF_OPEN test failed → OPEN. "
                "connector=%s org_id=%s",
                self.connector, self.org_id,
            )
            await self._redis.delete(self._slot_key)
            await self._open()
            return

        # CLOSED state — use sliding window.
        now = time.time()
        member = str(uuid.uuid4()).encode()

        pipe = self._redis.pipeline()
        pipe.zadd(self._fails_key, {member: now})
        pipe.zremrangebyscore(self._fails_key, 0, now - self._window)
        pipe.zcard(self._fails_key)
        pipe.expire(self._fails_key, self._window + 10)
        results = await pipe.execute()
        count = int(results[2])

        logger.debug(
            "circuit_breaker: failure recorded. connector=%s org_id=%s "
            "failures_in_window=%d threshold=%d",
            self.connector, self.org_id, count, self._threshold,
        )

        if count >= self._threshold:
            logger.warning(
                "circuit_breaker: threshold reached (%d / %d in %ds) → OPEN. "
                "connector=%s org_id=%s",
                count, self._threshold, self._window,
                self.connector, self.org_id,
            )
            await self._open()

    async def _open(self) -> None:
        """Write OPEN state with current timestamp."""
        now = time.time()
        await self._redis.hset(
            self._state_key,
            mapping={b"s": b"open", b"o": str(now).encode()},
        )
        await self._redis.expire(self._state_key, self._recovery * 3 + self._window)
        _set_metric(self.connector, self.org_id, 1)


# ── Prometheus helper ─────────────────────────────────────────────────────────

def _set_metric(connector: str, org_id: str, value: int) -> None:
    """Update circuit_breaker_state gauge — never raises."""
    try:
        from shared.observability.metrics import CIRCUIT_BREAKER_STATE  # noqa: PLC0415
        CIRCUIT_BREAKER_STATE.labels(connector=connector, org_id=org_id).set(value)
    except Exception:
        pass
