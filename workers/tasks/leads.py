"""workers.tasks.leads — CRM lead sync tasks.

Queue: leads_queue  (concurrency=2, prefetch=1)

Tasks
─────
sync_lead_to_crm  (event-driven + sweep fallback)
    Triggered by social.lead.created dispatched from score_and_suggest_task
    when intent_label=lead.

    Algorithm:
      1. Fetch leads row + LEFT JOIN inbox_messages (for note context).
      2. Idempotency guard — return early if crm_synced_at IS NOT NULL.
      3. find_contact(lead.name or lead.email) against HubSpot.
         Found  → update_contact + add_note (no duplicate created).
         Not found → create_contact + add_note.
      4. Write crm_id + crm_synced_at back to the leads row.
      5. Publish social.lead.crm_synced event (best-effort).

    Failure: CeleryBaseTask retries up to 3× with jitter.
    After 3 failures: crm_synced_at stays NULL ("sync pending" in UI).
    On partial-run (create succeeded, add_note failed): next retry hits
    find_contact dedup → falls into update path, so no duplicate contact
    is created.

sweep_unsynced_leads  (beat, every 15 min)
    Catches leads that failed event-driven sync or whose initial dispatch
    was lost (broker hiccup, worker restart). Queries:
        crm_synced_at IS NULL AND created_at < NOW() - INTERVAL '1 hour'
    Dispatches sync_lead_to_crm for each matching lead (max 500 per org per run).

    Cross-tenant enumeration via `tenants` (no RLS; pycore_app has a SELECT
    grant on it per migration 022), then a per-org query with RLS context
    explicitly set — the same pattern as publishing.schedule_due_posts. This
    task previously used `SET LOCAL row_security = OFF` to read across all
    orgs in one query, which only works for a role with BYPASSRLS or table
    ownership; the pycore_app role this worker connects as has neither, so
    that statement raised "query would be affected by row-level security
    policy for table leads" on every run (confirmed against the live
    database). Per-lead sync_lead_to_crm tasks still set their own RLS
    context independently.
"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx

import redis.asyncio as _aioredis

from shared.eventbus.factory import get_event_bus as _get_event_bus_impl
from shared.eventbus.schemas import TOPIC_LEAD_CRM_SYNCED, PycoreEvent
from workers.celery.app import celery_app
from workers.celery.async_setup import run_async
from workers.celery.base import CeleryBaseTask

logger = logging.getLogger(__name__)

# Cap on unsynced leads dispatched per org per sweep run.
_LIMIT_PER_ORG = 500

# Module-level singleton — one Redis connection per worker process.
_worker_eb_redis: _aioredis.Redis | None = None


def _worker_event_bus():
    """Return (or lazily create) the process-level EventBus singleton."""
    global _worker_eb_redis
    if _worker_eb_redis is None:
        url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
        _worker_eb_redis = _aioredis.from_url(url, decode_responses=False)
    return _get_event_bus_impl(redis_client=_worker_eb_redis)


# ── Celery tasks ───────────────────────────────────────────────────────────────

@celery_app.task(
    name="workers.tasks.leads.sync_lead_to_crm",
    queue="leads_queue",
    bind=True,
    base=CeleryBaseTask,
    max_retries=3,
    acks_late=True,
    reject_on_worker_lost=True,
)
def sync_lead_to_crm(
    self: CeleryBaseTask,
    org_id: str,
    lead_id: str,
) -> dict[str, Any]:
    """Sync a single lead to HubSpot.

    Idempotent: checks crm_synced_at before making any HubSpot API calls.
    Retries up to 3× with CeleryBaseTask jitter backoff on any exception.
    """
    try:
        return run_async(_async_sync_lead_to_crm(org_id=org_id, lead_id=lead_id))
    except Exception as exc:
        raise self.retry(exc=exc)


@celery_app.task(
    name="workers.tasks.leads.sweep_unsynced_leads",
    queue="leads_queue",
    bind=True,
    base=CeleryBaseTask,
    max_retries=0,   # beat-driven: no retry, next run in 15 min
    acks_late=True,
    reject_on_worker_lost=True,
)
def sweep_unsynced_leads(self: CeleryBaseTask) -> dict[str, Any]:  # type: ignore[override]
    """Dispatch sync_lead_to_crm for all leads older than 1 h with no CRM sync."""
    return run_async(_async_sweep_unsynced_leads())


# ── Async implementations ──────────────────────────────────────────────────────

async def _async_sync_lead_to_crm(org_id: str, lead_id: str) -> dict[str, Any]:
    from sqlalchemy import select, update  # noqa: PLC0415

    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415
    from services.social_api.models.lead_model import Lead  # noqa: PLC0415
    from shared.config.secrets import get_secret_provider  # noqa: PLC0415
    from shared.crm.hubspot import HubSpotConnector  # noqa: PLC0415
    from shared.db.rls import set_rls_context  # noqa: PLC0415
    from shared.db.session import get_async_session, init_db, is_db_initialized  # noqa: PLC0415
    database_url = os.environ.get("DATABASE_URL", "")
    if database_url and not is_db_initialized():
        init_db(database_url=database_url, use_null_pool=True)

    org_uuid = uuid.UUID(org_id)
    lead_uuid = uuid.UUID(lead_id)

    # ── 1. Fetch lead + source message ────────────────────────────────────────
    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        result = await session.execute(
            select(Lead, InboxMessage)
            .outerjoin(InboxMessage, Lead.source_message_id == InboxMessage.id)
            .where(Lead.id == lead_uuid, Lead.org_id == org_uuid)
        )
        row = result.first()

    if row is None:
        logger.warning(
            "leads.sync: lead not found org_id=%s lead_id=%s", org_id, lead_id
        )
        return {"status": "skipped", "reason": "lead_not_found"}

    lead, message = row

    # ── 2. Idempotency — already synced ───────────────────────────────────────
    if lead.crm_synced_at is not None:
        logger.info(
            "leads.sync: already synced lead_id=%s crm_id=%s", lead_id, lead.crm_id
        )
        return {"status": "already_synced", "lead_id": lead_id, "crm_id": lead.crm_id}

    # ── 3. Resolve search key ─────────────────────────────────────────────────
    # Prefer name (what the sales rep recognises); fall back to email.
    search_key = lead.name or lead.email
    if not search_key:
        logger.warning(
            "leads.sync: no name/email on lead_id=%s — cannot search CRM", lead_id
        )
        return {"status": "skipped", "reason": "no_identifier"}

    # ── 4. HubSpot sync ───────────────────────────────────────────────────────
    secret_provider = get_secret_provider()
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(connect=5.0, read=30.0, write=10.0, pool=5.0),
        headers={"User-Agent": "PyCore-SocialHub/1.0"},
    ) as http_client:
        crm = HubSpotConnector(secret_provider=secret_provider, client=http_client)

        find_result = await crm.find_contact(search_key)
        if not find_result.success:
            raise RuntimeError(
                f"HubSpot find_contact failed [{find_result.error_code}]: "
                f"{find_result.error_message}"
            )

        note_text = _build_note(lead, message)

        if find_result.data is not None:
            # ── Contact already exists → update + add note ────────────────────
            crm_record_id = find_result.data.crm_record_id

            update_data: dict[str, str] = {}
            if lead.email:
                update_data["email"] = lead.email

            update_result = await crm.update_contact(crm_record_id, update_data)
            if not update_result.success:
                raise RuntimeError(
                    f"HubSpot update_contact failed [{update_result.error_code}]"
                )

            note_result = await crm.add_note(crm_record_id, note_text)
            if not note_result.success:
                raise RuntimeError(
                    f"HubSpot add_note (update path) failed [{note_result.error_code}]"
                )

            logger.info(
                "leads.sync: existing contact updated lead_id=%s crm_id=%s",
                lead_id, crm_record_id,
            )
        else:
            # ── New contact → create + add note ──────────────────────────────
            create_result = await crm.create_contact(lead)
            if not create_result.success:
                raise RuntimeError(
                    f"HubSpot create_contact failed [{create_result.error_code}]"
                )

            crm_record_id = create_result.data.crm_record_id  # type: ignore[union-attr]

            # If add_note fails, raise so Celery retries. The next attempt will
            # find the already-created contact via find_contact (dedup guard)
            # and fall into the update path — no duplicate contact is created.
            note_result = await crm.add_note(crm_record_id, note_text)
            if not note_result.success:
                raise RuntimeError(
                    f"HubSpot add_note (create path) failed [{note_result.error_code}]"
                )

            logger.info(
                "leads.sync: new contact created lead_id=%s crm_id=%s",
                lead_id, crm_record_id,
            )

    # ── 5. Write crm_id + crm_synced_at back to the leads row ────────────────
    now = datetime.now(UTC)
    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        await session.execute(
            update(Lead)
            .where(Lead.id == lead_uuid)
            .values(crm_id=crm_record_id, crm_synced_at=now)
        )

    logger.info(
        "leads.sync: crm_id written back lead_id=%s crm_id=%s", lead_id, crm_record_id
    )

    # ── 6. Publish social.lead.crm_synced ─────────────────────────────────────
    try:
        event_bus = _worker_event_bus()
        await event_bus.publish(
            TOPIC_LEAD_CRM_SYNCED,
            PycoreEvent(
                event_type=TOPIC_LEAD_CRM_SYNCED,
                org_id=org_id,
                payload={"lead_id": lead_id, "crm_id": crm_record_id},
            ),
            partition_key=org_id,
        )
    except Exception as exc:
        logger.error(
            "leads.sync: crm_synced event publish failed lead_id=%s error=%s",
            lead_id, type(exc).__name__,
        )

    return {"status": "synced", "lead_id": lead_id, "crm_id": crm_record_id}


async def _async_sweep_unsynced_leads() -> dict[str, Any]:
    """Sweep leads with no CRM sync older than 1 hour and re-dispatch each one.

    Cross-tenant enumeration via `tenants` (no RLS; pycore_app has a SELECT
    grant on it per migration 022), then a per-org query with RLS context
    explicitly set — the same pattern as publishing.schedule_due_posts. The
    previous approach (`SET LOCAL row_security = OFF`) requires the connecting
    role to have BYPASSRLS or own the table; pycore_app has neither, so that
    statement raised a hard Postgres error on `leads` (a FORCE ROW LEVEL
    SECURITY table) on every run instead of bypassing RLS. Per-lead
    sync_lead_to_crm tasks still apply their own RLS context independently.
    """
    from sqlalchemy import text  # noqa: PLC0415

    from shared.db.rls import set_rls_context  # noqa: PLC0415
    from shared.db.session import get_async_session, init_db, is_db_initialized  # noqa: PLC0415

    database_url = os.environ.get("DATABASE_URL", "")
    if database_url and not is_db_initialized():
        init_db(database_url=database_url, use_null_pool=True)

    async with get_async_session() as session:
        org_result = await session.execute(
            text("SELECT id FROM tenants WHERE is_active = TRUE")
        )
        org_ids = [row[0] for row in org_result.fetchall()]

    rows: list = []
    for org_id in org_ids:
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            result = await session.execute(
                text("""
                    SELECT id, org_id
                    FROM leads
                    WHERE org_id = :org_id
                      AND crm_synced_at IS NULL
                      AND intent_label = 'lead'
                      AND created_at < NOW() - INTERVAL '1 hour'
                    ORDER BY created_at
                    LIMIT :limit
                """),
                {"org_id": str(org_id), "limit": _LIMIT_PER_ORG},
            )
            rows.extend(result.fetchall())

    dispatched = 0
    for row in rows:
        lead_id, org_id = str(row.id), str(row.org_id)
        try:
            celery_app.send_task(
                "workers.tasks.leads.sync_lead_to_crm",
                kwargs={"org_id": org_id, "lead_id": lead_id},
                queue="leads_queue",
            )
            dispatched += 1
        except Exception as exc:
            logger.error(
                "leads.sweep: dispatch failed lead_id=%s error=%s",
                lead_id, type(exc).__name__,
            )

    logger.info(
        "leads.sweep: dispatched=%d total_found=%d", dispatched, len(rows)
    )
    return {"dispatched": dispatched, "total_found": len(rows)}


# ── Note builder ───────────────────────────────────────────────────────────────

def _build_note(lead: Any, message: Any | None) -> str:
    """Build the CRM note body from a Lead and its optional source InboxMessage."""
    platform = (
        lead.platform.value
        if hasattr(lead.platform, "value")
        else (lead.platform or "unknown")
    )
    score: int = lead.intent_score if lead.intent_score is not None else 0
    label = (
        lead.intent_label.value
        if hasattr(lead.intent_label, "value")
        else (lead.intent_label or "unknown")
    )
    parts = [
        f"Lead captured via {platform}.",
        f"Intent: {label} (score {score}/100).",
    ]
    if message is not None and getattr(message, "body", None):
        snippet = message.body[:200]
        parts.append(f'Message: "{snippet}"')
    return " ".join(parts)
