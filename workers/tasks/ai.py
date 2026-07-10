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
# Shared with the budget estimate below so the two can never drift apart —
# this is the actual max_tokens= passed to the intent classification call.
_INTENT_MAX_TOKENS = 60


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

        # Reuse the module-level singleton from openai_client to share connection pool.
        from shared.ai.openai_client import _get_client as _get_openai_client  # noqa: PLC0415
        response = await _get_openai_client().chat.completions.create(
            model=_LLM_INTENT_MODEL,
            messages=[
                {"role": "system", "content": _INTENT_SYSTEM_PROMPT},
                {"role": "user", "content": text},
            ],
            temperature=0,
            max_tokens=_INTENT_MAX_TOKENS,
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

    t0 = time.monotonic()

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

    logger.info("ai.timing: db_fetch=%.3fs message_id=%s", time.monotonic() - t0, message_id)

    if message is None:
        logger.warning("ai: message not found org_id=%s message_id=%s", org_id, message_id)
        return {"status": "skipped", "reason": "message_not_found"}

    body: str = message.body or ""

    # ── 2. Fast keyword spam check — eliminates obvious spam with no LLM cost ─
    quick_score, quick_label = classify_intent(body)
    if quick_label == "spam":
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                update(InboxMessage)
                .where(InboxMessage.id == msg_uuid)
                .values(status="read")
            )
        logger.info("ai: spam suppressed (keyword) message_id=%s", message_id)
        return {"status": "spam_suppressed", "message_id": message_id}

    # ── 3. Fire intent LLM in background — decoupled from reply generation ────
    # build_context (embed + pgvector) and classify_intent_llm run concurrently.
    # generate_replies starts as soon as context is ready, without waiting for
    # the intent result. A slow or timing-out intent call no longer delays
    # suggestions. Intent is awaited after suggestions are persisted.
    t_context_start = time.monotonic()
    intent_task: asyncio.Task = asyncio.create_task(classify_intent_llm(body))
    try:
        context = await asyncio.wait_for(build_context(org_id, message_id, body), timeout=12.0)
    except asyncio.TimeoutError:
        context = ""
        logger.warning("ai: build_context timed out, proceeding without RAG context message_id=%s", message_id)
    logger.info("ai.timing: build_context=%.3fs message_id=%s", time.monotonic() - t_context_start, message_id)

    # ── 4. Budget check ───────────────────────────────────────────────────────
    start = time.monotonic()

    # Estimate must cover every OpenAI call this task makes, not just reply
    # generation — it previously only estimated call 3 below, undercounting
    # real spend by omitting calls 1 and 2 entirely (they still happen, and
    # still cost money, regardless of what the budget tracker believes it's
    # tracking). See docs/architecture/ai-suggestion-audit.md, concern (c).
    #
    #   1. Intent classification (classify_intent_llm): system prompt + body
    #      in, up to _INTENT_MAX_TOKENS out. Dispatched just above, in
    #      parallel with build_context — by the time this estimate runs, the
    #      call may already be in flight, but it still needs to be counted.
    #   2. Embedding (embed_text, inside build_context): body in, no output
    #      tokens (embeddings have no completion). Skipped on a cache hit,
    #      but the estimate can't know that in advance, so it's counted
    #      every time — safer to over-estimate here than under-estimate.
    #   3. Reply generation (generate_replies): body + RAG context in; 300
    #      is a typical (not max=500) output estimate, unchanged from before.
    _intent_tokens = (len(_INTENT_SYSTEM_PROMPT) + len(body)) // 4 + _INTENT_MAX_TOKENS
    _embedding_tokens = len(body) // 4
    _reply_tokens = (len(body) + len(context)) // 4 + 300
    estimated_tokens = _intent_tokens + _embedding_tokens + _reply_tokens
    event_bus = _worker_event_bus()
    budget_ok = await check_and_consume_budget(
        org_id, estimated_tokens, redis_client=_worker_eb_redis
    )
    if not budget_ok:
        intent_task.cancel()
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

    # ── 5. Generate reply suggestions (not blocked by intent LLM) ────────────
    t_llm_start = time.monotonic()
    suggestion_texts = await generate_replies(body, context, org_uuid)
    logger.info("ai.timing: generate_replies=%.3fs message_id=%s", time.monotonic() - t_llm_start, message_id)

    if not suggestion_texts:
        intent_task.cancel()
        logger.warning(
            "ai: empty suggestions (API unavailable) org_id=%s message_id=%s",
            org_id, message_id,
        )
        return {"status": "api_unavailable", "message_id": message_id}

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
        ON CONFLICT (message_id, model_version, text) DO NOTHING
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
        "ai.timing: db_insert_suggestions=%.3fs count=%d message_id=%s",
        time.monotonic() - start, len(suggestion_ids), message_id,
    )

    # ── 7. Collect intent result — should already be done by now ─────────────
    # By the time embed + pgvector + generate_replies finishes (~2-4s), the
    # intent LLM (~0.5-1s) has almost certainly resolved. A short timeout
    # prevents a hung intent call from delaying event publishing.
    try:
        score, label = await asyncio.wait_for(intent_task, timeout=0.5)
    except (asyncio.TimeoutError, asyncio.CancelledError):
        score, label = quick_score, quick_label
        logger.warning(
            "ai: intent_task timed out after suggestions, using keyword fallback "
            "label=%s org_id=%s",
            label, org_id,
        )
    except Exception as exc:
        score, label = quick_score, quick_label
        logger.warning(
            "ai: intent_task failed, using keyword fallback error=%s org_id=%s",
            type(exc).__name__, org_id,
        )

    logger.info(
        "ai: classified org_id=%s message_id=%s label=%s score=%d",
        org_id, message_id, label, score,
    )

    # ── 8. LLM spam check — catches nuanced spam the keyword filter missed ────
    # Suggestions are already persisted but not yet published, so suppressing
    # here simply means the frontend never receives suggestion_ready events.
    if label == "spam":
        async with get_async_session() as session:
            await set_rls_context(session, org_id)
            await session.execute(
                update(InboxMessage)
                .where(InboxMessage.id == msg_uuid)
                .values(status="read")
            )
        logger.info("ai: spam suppressed (llm) message_id=%s", message_id)
        return {"status": "spam_suppressed", "message_id": message_id}

    # ── 9. Lead → insert leads row ────────────────────────────────────────────
    if label == "lead":
        new_lead_id: str | None = None
        async with get_async_session() as session:
            await set_rls_context(session, org_id)

            # message.sender_name was captured back in step 1, before the
            # embed/RAG/LLM latency above elapsed. Instagram/Facebook DMs carry
            # no name at webhook time — workers/tasks/inbox.py dispatches a
            # concurrent enrich_sender_name task (Graph API lookup) that writes
            # the real name to inbox_messages.sender_name shortly after. By now
            # enough time has usually passed for that to have landed, so
            # re-read it fresh rather than insert with the stale None from
            # step 1. leads is append-only (no UPDATE policy — see
            # lead_model.py), so this is the only chance to get it right;
            # unlike inbox_messages/conversations, a lead row can't be patched
            # after the fact.
            fresh_sender_name = (
                await session.execute(
                    select(InboxMessage.sender_name).where(InboxMessage.id == msg_uuid)
                )
            ).scalar_one_or_none()

            stmt = (
                pg_insert(Lead)
                .values(
                    org_id=org_uuid,
                    source_message_id=msg_uuid,
                    platform=message.platform,
                    sender_platform_id=message.sender_platform_id,
                    name=fresh_sender_name or message.sender_name,
                    intent_score=score,
                    intent_label=label,
                )
                .on_conflict_do_nothing(
                    index_elements=["source_message_id"],
                    index_where=Lead.source_message_id.isnot(None),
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

    # ── 10. Publish suggestion ready events ───────────────────────────────────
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
    logger.info(
        "ai.timing: total=%.3fs message_id=%s",
        time.monotonic() - t0, message_id,
    )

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
