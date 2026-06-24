"""AI scoring and suggestion tasks.

score_and_suggest_task
──────────────────────
1. Fetch inbox_messages row by message_id (org-scoped via RLS).
2. Classify intent + build RAG context concurrently.
3. If label=spam  → mark message read, return early (no suggestion).
4. If label=lead  → INSERT into leads, continue to suggestion.
5. Generate reply suggestions via LLM (generate_replies).
6. Persist ai_suggestions, publish suggestion_ready events.

Performance notes
─────────────────
- build_context() now accepts the message body as a parameter to avoid
  a redundant DB fetch (the body is already fetched in step 1).
- check_and_consume_budget() receives the process-level Redis singleton
  instead of creating a new connection pool per call.
- asyncio.run() is replaced by run_async() which reuses the persistent
  worker-process event loop when available.
- Model version is read from OPENAI_REPLY_MODEL env var so it can be
  changed without redeployment.
"""

from __future__ import annotations

import logging
import os
import random
import uuid
from typing import Any

import redis.asyncio as _aioredis

from shared.eventbus.factory import get_event_bus as _get_event_bus_impl
from shared.eventbus.schemas import (
    TOPIC_AI_BUDGET_EXHAUSTED,
    TOPIC_AI_SUGGESTION_READY,
    TOPIC_LEAD_CREATED,
    PycoreEvent,
)
from workers.celery.app import celery_app
from workers.celery.async_setup import run_async
from workers.celery.base import CeleryBaseTask

logger = logging.getLogger(__name__)

_worker_eb_redis: _aioredis.Redis | None = None


def _worker_event_bus():
    global _worker_eb_redis
    if _worker_eb_redis is None:
        url = os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0")
        _worker_eb_redis = _aioredis.from_url(url, decode_responses=False)
    return _get_event_bus_impl(redis_client=_worker_eb_redis)


RETRY_COUNTDOWNS = [2, 15, 90]

# Model version stored in ai_suggestions rows.  Env-configurable so a model
# change does not require a code deploy.
_REPLY_MODEL_VERSION: str = os.environ.get("OPENAI_REPLY_MODEL", "gpt-4o-mini")

# ── Intent classifier ─────────────────────────────────────────────────────────

_LEAD_KEYWORDS: frozenset[str] = frozenset([
    "price", "pricing", "cost", "costs", "how much", "quote", "quotation",
    "buy", "purchase", "order", "ordering",
    "plan", "plans", "package", "packages", "tier", "tiers",
    "demo", "trial", "free trial", "pilot",
    "enterprise", "business plan", "team plan",
    "interested", "interested in", "want to know more", "tell me more",
    "upgrade", "subscription", "subscribe",
    "discount", "offer", "deal", "promo", "promotion",
    "sign up", "sign me up", "get started", "onboard",
    "contract", "proposal", "invoice",
    "invest", "investment", "roi",
    "features", "capabilities", "what can you do",
])

_SPAM_KEYWORDS: frozenset[str] = frozenset([
    "click here", "click link", "click now",
    "free money", "make money fast", "earn money online",
    "you won", "you've won", "you have won", "winner", "congratulations",
    "prize", "lottery", "jackpot", "claim your",
    "bitcoin", "crypto investment", "forex", "binary options",
    "adult", "18+", "xxx",
    "buy followers", "buy likes", "increase followers",
    "work from home", "guaranteed income",
    "limited time offer act now",
])

_SUPPORT_KEYWORDS: frozenset[str] = frozenset([
    "help", "issue", "problem", "trouble", "error",
    "not working", "doesn't work", "does not work", "broken", "bug",
    "can't access", "unable to", "failed to", "login issue",
    "support", "assistance", "help desk", "ticket",
    "refund", "cancel", "cancellation", "chargeback",
    "complaint", "disappointed", "frustrated",
    "wrong", "incorrect", "missing",
])


def classify_intent(text: str) -> tuple[int, str]:
    """Keyword fallback classifier. Used when LLM is unavailable."""
    t = text.lower()

    spam_hits = sum(1 for kw in _SPAM_KEYWORDS if kw in t)
    if spam_hits >= 2 or (spam_hits >= 1 and len(text.split()) <= 8):
        return 5, "spam"

    lead_hits = sum(1 for kw in _LEAD_KEYWORDS if kw in t)
    lead_score = min(100, lead_hits * 20)

    support_hits = sum(1 for kw in _SUPPORT_KEYWORDS if kw in t)

    if lead_score >= 70:
        return lead_score, "lead"
    if support_hits >= 1 and lead_score < 40:
        return 50, "support"
    if lead_score >= 20:
        return lead_score, "lead"
    return max(lead_score, 10), "other"


_INTENT_SYSTEM_PROMPT = (
    "You are a lead-scoring engine for a social media SaaS platform.\n\n"
    "Classify the customer message into exactly one label:\n"
    '- "lead"    : person is considering buying, wants pricing/demo/trial/features, '
    "or expresses purchase intent\n"
    '- "support" : existing customer reporting a problem, bug, or complaint\n'
    '- "spam"    : promotional, scam, or irrelevant content\n'
    '- "other"   : greetings, small talk, vague questions with no purchase signal\n\n'
    "Respond with a JSON object ONLY — no explanation:\n"
    '{"label": "<label>", "score": <0-100>}\n\n'
    "score = purchase intent (100 = ready to buy, 0 = none)."
)

_VALID_INTENT_LABELS: frozenset[str] = frozenset({"lead", "support", "spam", "other"})
_LLM_INTENT_MODEL: str = os.environ.get("OPENAI_INTENT_MODEL", "gpt-4o-mini")


async def classify_intent_llm(text: str) -> tuple[int, str]:
    """Classify intent using an LLM. Falls back to keyword classifier on any error."""
    import json  # noqa: PLC0415

    if not os.environ.get("OPENAI_API_KEY"):
        return classify_intent(text)

    try:
        import openai  # noqa: PLC0415
        from pydantic import BaseModel, Field, ValidationError  # noqa: PLC0415

        class _IntentResult(BaseModel):
            label: str = Field(pattern=r"^(lead|support|spam|other)$")
            score: int = Field(ge=0, le=100)

        client = openai.AsyncOpenAI(timeout=10.0)
        response = await client.chat.completions.create(
            model=_LLM_INTENT_MODEL,
            messages=[
                {"role": "system", "content": _INTENT_SYSTEM_PROMPT},
                {"role": "user", "content": text},
            ],
            temperature=0,
            max_tokens=60,
            response_format={"type": "json_object"},
        )
        raw = response.choices[0].message.content or "{}"
        try:
            parsed = _IntentResult.model_validate_json(raw)
        except (ValidationError, ValueError):
            logger.warning("ai: llm_intent_response_invalid, using keyword fallback raw=%r", raw[:120])
            return classify_intent(text)

        return parsed.score, parsed.label

    except Exception as exc:
        logger.warning("ai: llm_classify_failed, using keyword fallback error=%s", type(exc).__name__)
        return classify_intent(text)


# ── Async implementation ──────────────────────────────────────────────────────

async def _async_score_and_suggest(org_id: str, message_id: str) -> dict[str, Any]:
    import asyncio  # noqa: PLC0415
    import time  # noqa: PLC0415
    from sqlalchemy import select, update  # noqa: PLC0415
    from sqlalchemy import text as _sql_text  # noqa: PLC0415
    from sqlalchemy.dialects.postgresql import insert as pg_insert  # noqa: PLC0415

    from services.social_api.models.inbox_model import InboxMessage  # noqa: PLC0415
    from services.social_api.models.lead_model import Lead  # noqa: PLC0415
    from shared.ai.openai_client import generate_replies  # noqa: PLC0415
    from shared.ai.token_budget import check_and_consume_budget  # noqa: PLC0415
    from shared.db.rls import set_rls_context  # noqa: PLC0415
    from shared.db.session import get_async_session, init_db, is_db_initialized  # noqa: PLC0415
    from shared.observability.metrics import (  # noqa: PLC0415
        AI_BUDGET_EXHAUSTED_TOTAL,
        AI_SUGGESTION_LATENCY,
    )
    from shared.rag.pipeline import build_context  # noqa: PLC0415

    database_url = os.environ.get("DATABASE_URL", "")
    if database_url and not is_db_initialized():
        init_db(database_url=database_url, use_null_pool=True)

    org_uuid = uuid.UUID(org_id)
    msg_uuid = uuid.UUID(message_id)

    # ── 1. Fetch message ──────────────────────────────────────────────────────
    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        result = await session.execute(
            select(InboxMessage).where(
                InboxMessage.id == msg_uuid,
                InboxMessage.org_id == org_uuid,
            )
        )
        message = result.scalar_one_or_none()

    if message is None:
        logger.warning("ai: message not found org_id=%s message_id=%s", org_id, message_id)
        return {"status": "skipped", "reason": "message_not_found"}

    body: str = message.body or ""

    # ── 2. Intent classification + RAG context building in parallel ───────────
    # build_context receives the body already held in memory — no extra DB fetch.
    (score, label), context = await asyncio.gather(
        classify_intent_llm(body),
        build_context(org_id, message_id, body),
    )
    logger.info(
        "ai: classified org_id=%s message_id=%s label=%s score=%d",
        org_id, message_id, label, score,
    )

    # ── 3. Spam → mark read and exit ─────────────────────────────────────────
    if label == "spam":
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                update(InboxMessage)
                .where(InboxMessage.id == msg_uuid)
                .values(status="read")
            )
        logger.info("ai: spam suppressed message_id=%s", message_id)
        return {"status": "spam_suppressed", "message_id": message_id}

    # ── 4. Lead → insert leads row ────────────────────────────────────────────
    if label == "lead":
        new_lead_id: str | None = None
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            stmt = (
                pg_insert(Lead)
                .values(
                    org_id=org_uuid,
                    source_message_id=msg_uuid,
                    platform=message.platform,
                    sender_platform_id=message.sender_platform_id,
                    name=message.sender_name,
                    intent_score=score,
                    intent_label=label,
                )
                .on_conflict_do_update(
                    index_elements=["org_id", "platform", "sender_platform_id"],
                    set_={
                        "intent_score": pg_insert(Lead).excluded.intent_score,
                        "intent_label": pg_insert(Lead).excluded.intent_label,
                        "source_message_id": pg_insert(Lead).excluded.source_message_id,
                        "name": pg_insert(Lead).excluded.name,
                    },
                    where=pg_insert(Lead).excluded.intent_score > Lead.intent_score,
                )
                .returning(Lead.id)
            )
            result = await session.execute(stmt)
            row = result.fetchone()
            if row is not None:
                new_lead_id = str(row[0])
        logger.info(
            "ai: lead created org_id=%s message_id=%s score=%d",
            org_id, message_id, score,
        )

        if new_lead_id is not None:
            try:
                event_bus = _worker_event_bus()
                await event_bus.publish(
                    TOPIC_LEAD_CREATED,
                    PycoreEvent(
                        event_type=TOPIC_LEAD_CREATED,
                        org_id=org_id,
                        payload={
                            "lead_id": new_lead_id,
                            "message_id": message_id,
                            "intent_score": score,
                            "intent_label": label,
                        },
                    ),
                    partition_key=org_id,
                )
            except Exception as exc:
                logger.error(
                    "ai: lead.created event publish failed org_id=%s error=%s",
                    org_id, type(exc).__name__,
                )
            try:
                celery_app.send_task(
                    "workers.tasks.leads.sync_lead_to_crm",
                    kwargs={"org_id": org_id, "lead_id": new_lead_id},
                    queue="leads_queue",
                )
                logger.info("ai: leads_sync dispatched lead_id=%s", new_lead_id)
            except Exception as exc:
                logger.warning(
                    "ai: leads_sync dispatch failed lead_id=%s error=%s",
                    new_lead_id, type(exc).__name__,
                )

    # ── 5. Generate reply suggestions ─────────────────────────────────────────
    start = time.monotonic()

    estimated_tokens = (len(body) + len(context)) // 4 + 300
    # _worker_event_bus() lazily initialises _worker_eb_redis on first call.
    # Call it here so _worker_eb_redis is guaranteed non-None for the budget
    # check regardless of whether step 4 (lead path) ran.
    event_bus = _worker_event_bus()
    budget_ok = await check_and_consume_budget(
        org_id, estimated_tokens, redis_client=_worker_eb_redis
    )
    if not budget_ok:
        AI_BUDGET_EXHAUSTED_TOTAL.inc()
        try:
            await event_bus.publish(
                TOPIC_AI_BUDGET_EXHAUSTED,
                PycoreEvent(
                    event_type=TOPIC_AI_BUDGET_EXHAUSTED,
                    org_id=org_id,
                    payload={
                        "org_id": org_id,
                        "message_id": message_id,
                        "estimated_tokens": estimated_tokens,
                    },
                ),
                partition_key=org_id,
            )
        except Exception as exc:
            logger.error(
                "ai: budget_exhausted event publish failed org_id=%s error=%s",
                org_id, type(exc).__name__,
            )
        logger.warning(
            "ai: budget exhausted org_id=%s message_id=%s estimated=%d",
            org_id, message_id, estimated_tokens,
        )
        return {"status": "budget_exhausted", "message_id": message_id}

    suggestion_texts = await generate_replies(body, context, org_uuid)

    if not suggestion_texts:
        logger.warning(
            "ai: empty suggestions (API unavailable) org_id=%s message_id=%s",
            org_id, message_id,
        )
        return {"status": "api_unavailable", "message_id": message_id, "label": label, "score": score}

    # ── 6. Persist suggestions ────────────────────────────────────────────────
    _insert_sql = _sql_text("""
        INSERT INTO ai_suggestions
            (id, org_id, message_id, text, model_version, accepted)
        VALUES (
            CAST(:id AS UUID),
            CAST(:org_id AS UUID),
            CAST(:message_id AS UUID),
            :suggestion_text,
            :model_version,
            NULL
        )
        ON CONFLICT (id) DO NOTHING
    """)
    suggestion_ids: list[str] = []
    async with get_async_session() as session:
        await set_rls_context(session, org_id)
        for i, suggestion_text in enumerate(suggestion_texts):
            sid = uuid.uuid5(uuid.NAMESPACE_URL, f"{message_id}:suggestion:{i}")
            await session.execute(
                _insert_sql,
                {
                    "id": str(sid),
                    "org_id": org_id,
                    "message_id": message_id,
                    "suggestion_text": suggestion_text,
                    "model_version": _REPLY_MODEL_VERSION,
                },
            )
            suggestion_ids.append(str(sid))

    logger.info(
        "ai: suggestions stored count=%d org_id=%s message_id=%s",
        len(suggestion_ids), org_id, message_id,
    )

    # ── 7. Publish suggestion ready events ────────────────────────────────────
    try:
        for sid in suggestion_ids:
            await event_bus.publish(
                TOPIC_AI_SUGGESTION_READY,
                PycoreEvent(
                    event_type=TOPIC_AI_SUGGESTION_READY,
                    org_id=org_id,
                    payload={
                        "org_id": org_id,
                        "message_id": message_id,
                        "suggestion_id": sid,
                    },
                ),
                partition_key=org_id,
            )
    except Exception as exc:
        logger.error(
            "ai: event publish failed org_id=%s message_id=%s error=%s",
            org_id, message_id, type(exc).__name__,
        )

    AI_SUGGESTION_LATENCY.observe(time.monotonic() - start)

    return {
        "status": "processed",
        "message_id": message_id,
        "label": label,
        "score": score,
        "suggestion_ids": suggestion_ids,
        "count": len(suggestion_ids),
    }


# ── Celery task ───────────────────────────────────────────────────────────────

@celery_app.task(
    name="workers.tasks.ai.score_and_suggest_task",
    queue="ai_queue",
    bind=True,
    base=CeleryBaseTask,
    max_retries=3,
    default_retry_delay=2,
)
def score_and_suggest_task(self, org_id: str, message_id: str) -> dict[str, Any]:
    """Score an inbox message for intent and generate reply suggestions."""
    try:
        return run_async(_async_score_and_suggest(org_id, message_id))
    except Exception as exc:
        attempt = self.request.retries
        if attempt < len(RETRY_COUNTDOWNS):
            countdown = RETRY_COUNTDOWNS[attempt] * random.uniform(0.8, 1.2)
            raise self.retry(exc=exc, countdown=countdown)
        raise
