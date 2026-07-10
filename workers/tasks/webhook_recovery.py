"""webhook_recovery — processes buffered webhooks when Redis is restored.

Beat schedule: every 60 seconds, routed to webhook_recovery_queue.

Algorithm
─────────
1. Check Redis health — bail early if still down.  No point touching the DB
   when we can't publish to the EventBus anyway.
2. SELECT * FROM webhook_buffer WHERE processed = FALSE
   ORDER BY received_at ASC LIMIT 100 FOR UPDATE SKIP LOCKED
   (SKIP LOCKED ensures concurrent recovery workers don't double-process rows).
3. For each row:
   a. Redis SETNX dedup check — if key already exists the message was already
      processed via the normal path; mark row processed=TRUE and skip publish.
   b. Build a PycoreEvent and publish to TOPIC_INBOX_MESSAGE_RECEIVED.
   c. On success: mark processed=TRUE, processed_at=NOW().
   d. On failure: set error=str(exc), increment retry_count, continue.
      The next beat run will retry rows whose retry_count is still failing.
4. Set EVENT_BUS_CONSUMER_LAG gauge (topic=webhook_buffer) to the remaining
   unprocessed row count so Grafana can alert on a growing backlog.
5. Return a summary dict: {processed, skipped, failed, status}.

Security notes
──────────────
• FOR UPDATE SKIP LOCKED — prevents two concurrent recovery workers from
  processing the same row (Postgres advisory lock at the row level).
• Dedup check uses the same Redis SETNX pattern as the hot path in dedup.py.
• webhook_buffer has FORCE ROW LEVEL SECURITY.  The recovery worker sweeps
  cross-tenant (no app.current_org_id), so the connecting role must have
  BYPASSRLS — granted to pycore_recovery by migration 019.  This task runs on
  its own dedicated queue (webhook_recovery_queue), served by its own worker
  (celery-webhook-recovery in docker-compose.yml) that connects as
  pycore_recovery specifically — NOT pycore_app, which has zero grants on
  webhook_buffer at all (migration 022 deliberately excludes it from
  pycore_app's table list). This task previously shared inbox_queue with
  process_inbox_message, whose worker connects as pycore_app; that meant this
  task's cross-tenant query failed outright under that role (see
  docs/audit/2026-Q3-audit.md, Flow 6 + issue #1 — now resolved by the
  dedicated queue/worker/role split). The startup assertion in
  workers/celery/async_setup.py refuses to start in production if BYPASSRLS
  is absent, so a misconfigured deployment fails loudly rather than silently
  processing zero rows.

Direct Redis import justification
──────────────────────────────────
This file is listed in ALLOWED_DIRECT_REDIS_FILES in scripts/check_eventbus_imports.py.
Reason: Recovery worker — pings Redis directly to check health before processing
webhook_buffer rows.  Not event streaming; health-check semantics require direct
Redis access.  EventBus is used for the actual event publish.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import UTC, datetime

import redis.asyncio as aioredis
from sqlalchemy import text

from shared.core.eventbus.factory import get_event_bus
from shared.core.eventbus.schemas import TOPIC_INBOX_MESSAGE_RECEIVED, PycoreEvent
from shared.db.session import get_async_session, init_db, is_db_initialized
from workers.celery.async_setup import run_async
from shared.observability.metrics import EVENT_BUS_CONSUMER_LAG, WEBHOOK_RECOVERY_FAILED_TOTAL
from workers.celery.app import celery_app
from workers.celery.base import CeleryBaseTask

logger = logging.getLogger(__name__)

# ── SQL statements ────────────────────────────────────────────────────────────

SELECT_SQL = text("""
    SELECT id, org_id, platform, raw_payload, retry_count, received_at
    FROM webhook_buffer
    WHERE processed = FALSE AND retry_count < :max_retries
    ORDER BY received_at ASC
    LIMIT 100
    FOR UPDATE SKIP LOCKED
""")

UPDATE_PROCESSED_SQL = text("""
    UPDATE webhook_buffer
    SET processed = TRUE, processed_at = NOW()
    WHERE id = :id
""")

UPDATE_ERROR_SQL = text("""
    UPDATE webhook_buffer
    SET error = :error, retry_count = retry_count + 1
    WHERE id = :id
""")

COUNT_UNPROCESSED_SQL = text("""
    SELECT COUNT(*) FROM webhook_buffer WHERE processed = FALSE AND retry_count < :max_retries
""")

COUNT_DEAD_SQL = text("""
    SELECT COUNT(*) FROM webhook_buffer WHERE processed = FALSE AND retry_count >= :max_retries
""")

# Dedup TTL — 24 hours (matches dedup.py DEDUP_TTL).
_DEDUP_TTL = 86_400

# Rows that have failed this many times are treated as dead letters and excluded
# from recovery sweeps. A Prometheus gauge tracks the dead count for alerting.
_MAX_RETRY_COUNT = 10


# ── Celery task ───────────────────────────────────────────────────────────────


@celery_app.task(
    bind=True,
    base=CeleryBaseTask,
    name="workers.tasks.webhook_recovery.process_webhook_buffer",
    queue="webhook_recovery_queue",
    max_retries=0,        # not retried — beat fires again in 60 s
    acks_late=True,
)
def process_webhook_buffer(self: CeleryBaseTask) -> dict:  # type: ignore[override]
    """Beat task: drain the webhook_buffer table when Redis is available.

    Runs every 60 seconds.  Returns a summary dict for observability.
    Never retried — the next beat invocation handles any remaining rows.
    """
    logger.info("webhook_recovery: starting sweep")
    summary = run_async(_async_recover())
    logger.info(
        "webhook_recovery: sweep complete processed=%s skipped=%s failed=%s",
        summary.get("processed", 0),
        summary.get("skipped", 0),
        summary.get("failed", 0),
    )
    return summary


# ── Async implementation ──────────────────────────────────────────────────────


async def _async_recover() -> dict:
    """Async core: health-check → SELECT → process rows → update gauge."""
    database_url = os.environ.get("DATABASE_URL", "")
    redis_url = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

    # ── Step 1: Redis health check ────────────────────────────────────────────
    # Bail early if Redis is still unavailable — no point fetching rows when
    # we can't publish to the EventBus anyway.
    redis_client = aioredis.from_url(redis_url)
    try:
        await redis_client.ping()
    except (ConnectionError, TimeoutError, OSError):
        logger.warning("webhook_recovery.redis_still_down")
        return {"status": "skipped", "reason": "redis_unavailable"}
    finally:
        await redis_client.aclose()

    # ── Step 2–4: Process buffered rows ───────────────────────────────────────
    if not is_db_initialized():
        init_db(database_url=database_url, use_null_pool=True)

    # Re-open the redis client for dedup checks and EventBus publish.
    redis_client = aioredis.from_url(redis_url)
    try:
        summary = await _process_rows(redis_client=redis_client)
    finally:
        await redis_client.aclose()

    return summary


async def _process_rows(*, redis_client: aioredis.Redis) -> dict:
    """Fetch up to 100 unprocessed rows and process each one."""
    event_bus = get_event_bus(redis_client=redis_client)

    processed = 0
    skipped = 0
    failed = 0

    async with get_async_session() as session:
        rows_result = await session.execute(SELECT_SQL, {"max_retries": _MAX_RETRY_COUNT})
        rows = rows_result.fetchall()

        for row in rows:
            row_id = row[0]
            org_id = str(row[1])
            platform = str(row[2])
            raw_payload: dict = row[3] if isinstance(row[3], dict) else json.loads(row[3])
            # retry_count = row[4]
            received_at_dt = row[5]
            received_at = (
                received_at_dt.isoformat() if received_at_dt else datetime.now(UTC).isoformat()
            )

            # ── a. Dedup check ────────────────────────────────────────────────
            # Use message_id from payload if available; fall back to row_id so
            # we never skip rows that lack a parseable message_id.
            message_id: str = (
                raw_payload.get("message_id")
                or raw_payload.get("mid")
                or str(row_id)
            )
            dedup_key = f"dedup:{platform}:{message_id}"

            # Read-only EXISTS check — do NOT set the key here.
            # Setting before publish caused permanent loss: a failed publish left
            # the key set, so the next sweep treated the row as a duplicate and
            # marked it processed without ever delivering the event.
            already_processed = await redis_client.exists(dedup_key)
            if already_processed:
                # Already delivered on the live path — just mark buffer row done.
                await session.execute(UPDATE_PROCESSED_SQL, {"id": row_id})
                skipped += 1
                logger.info(
                    "webhook_recovery.duplicate_skipped row_id=%s platform=%s",
                    row_id,
                    platform,
                )
                continue

            # ── Validate row carries normalized fields ────────────────────────
            # Rows written before the payload-normalization fix contain the full
            # Meta webhook body JSON rather than the pre-extracted message fields.
            # Delivering such a row would reach process_inbox_message missing the
            # required positional kwargs (thread_id, sender_platform_id, content)
            # and raise TypeError, silently discarding the event.  Dead-letter
            # pre-fix rows immediately instead of retrying them indefinitely.
            _REQUIRED_KEYS = ("message_id", "sender_platform_id", "thread_id", "content")
            _missing = [k for k in _REQUIRED_KEYS if not raw_payload.get(k)]
            if _missing:
                logger.warning(
                    "webhook_recovery.legacy_buffer_row row_id=%s platform=%s missing=%s "
                    "— predates payload normalization; skipping without delivery",
                    row_id, platform, _missing,
                )
                await session.execute(UPDATE_PROCESSED_SQL, {"id": row_id})
                skipped += 1
                continue

            # ── b. Publish to EventBus ────────────────────────────────────────
            # Payload mirrors what meta.py:_handle_message publishes on the live
            # path so inbox_consumer can call process_inbox_message without error.
            event = PycoreEvent(
                event_type=TOPIC_INBOX_MESSAGE_RECEIVED,
                org_id=org_id,
                payload={
                    "org_id": org_id,
                    "platform": platform,
                    "message_id": message_id,
                    "sender_platform_id": str(raw_payload["sender_platform_id"]),
                    "sender_name": raw_payload.get("sender_name"),
                    "thread_id": str(raw_payload["thread_id"]),
                    "content": str(raw_payload["content"]),
                    "message_type": raw_payload.get("message_type", "dm"),
                    "received_at": raw_payload.get("received_at") or received_at,
                    "source": "webhook_buffer_recovery",
                },
            )

            try:
                await event_bus.publish(
                    TOPIC_INBOX_MESSAGE_RECEIVED,
                    event,
                    partition_key=org_id,
                )
            except Exception as exc:  # noqa: BLE001
                # ── d. Publish failed — do NOT set dedup key ──────────────────
                # Leaving the key unset allows the next sweep to retry delivery.
                logger.warning(
                    "webhook_recovery.publish_failed row_id=%s platform=%s error_type=%s",
                    row_id,
                    platform,
                    type(exc).__name__,
                )
                await session.execute(
                    UPDATE_ERROR_SQL,
                    {"id": row_id, "error": str(exc)},
                )
                failed += 1
                continue

            # ── c. Set dedup key AFTER successful publish ─────────────────────
            await redis_client.set(dedup_key, b"1", nx=True, ex=_DEDUP_TTL)

            await session.execute(UPDATE_PROCESSED_SQL, {"id": row_id})
            processed += 1
            logger.info(
                "webhook_recovery.row_processed row_id=%s platform=%s org_id=%s",
                row_id,
                platform,
                org_id,
            )

        # ── Step 4: Update consumer lag gauges ────────────────────────────────
        remaining_result = await session.scalar(
            COUNT_UNPROCESSED_SQL, {"max_retries": _MAX_RETRY_COUNT}
        )
        remaining = int(remaining_result or 0)
        EVENT_BUS_CONSUMER_LAG.labels(topic="webhook_buffer", group="recovery").set(remaining)

        dead_result = await session.scalar(COUNT_DEAD_SQL, {"max_retries": _MAX_RETRY_COUNT})
        dead_count = int(dead_result or 0)
        if dead_count > 0:
            logger.error(
                "webhook_recovery.dead_letter_rows count=%d max_retries=%d — manual intervention required",
                dead_count,
                _MAX_RETRY_COUNT,
            )
        EVENT_BUS_CONSUMER_LAG.labels(topic="webhook_buffer_dead", group="recovery").set(dead_count)

        logger.info(
            "webhook_recovery.gauge_set topic=webhook_buffer remaining=%d dead=%d",
            remaining,
            dead_count,
        )

    if failed > 0:
        WEBHOOK_RECOVERY_FAILED_TOTAL.labels(reason="publish_failed").inc(failed)

    return {
        "status": "ok",
        "processed": processed,
        "skipped": skipped,
        "failed": failed,
    }
