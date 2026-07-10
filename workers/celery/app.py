"""Celery application — queue definitions, routing, and worker config.

Queue layout
────────────
┌───────────────────────┬─────────────┬──────────┬──────────────────────────────────────┐
│ Queue                 │ Concurrency │ Prefetch │ Workload                             │
├───────────────────────┼─────────────┼──────────┼──────────────────────────────────────┤
│ publishing_queue      │ 4           │ 1        │ OAuth-signed platform posts,         │
│                       │             │          │ publishing recovery beat sweep       │
│ ai_queue              │ 2           │ 1        │ LLM inference, embeddings            │
│ inbox_queue           │ 8           │ 4        │ Incoming message processing          │
│ analytics_queue       │ 2           │ 1        │ Metrics pull & aggregation           │
│ token_refresh_queue   │ 2           │ 1        │ OAuth token refresh sweeps           │
│                       │             │          │ (celery-token-refresh, dedicated)    │
│ leads_queue           │ 2           │ 1        │ CRM lead sync (HubSpot)              │
│ webhook_recovery_queue│ 2           │ 1        │ Drain webhook_buffer fallback table  │
│                       │             │          │ (celery-webhook-recovery, dedicated) │
└───────────────────────┴─────────────┴──────────┴──────────────────────────────────────┘

token_refresh_queue runs on a DEDICATED worker (celery-token-refresh) so that a
long analytics_queue pull cannot starve the 30-minute OAuth token refresh sweep.
analytics_queue and leads_queue share celery-background (both are non-latency-sensitive).

webhook_recovery_queue also runs on a DEDICATED worker (celery-webhook-recovery),
connecting as the pycore_recovery role instead of pycore_app. process_webhook_buffer
needs pycore_recovery's cross-tenant BYPASSRLS grant on webhook_buffer; it used to
share inbox_queue (and therefore pycore_app) with process_inbox_message, which has
no grants on webhook_buffer at all — see docs/audit/2026-Q3-audit.md, Flow 6 +
issue #1, now resolved by this dedicated queue/worker/role split.

Routing
───────
Tasks declare their queue with @celery_app.task(queue="…").
apply_async(queue=…) is the call site — never .delay().

Serialisation
─────────────
json only — pickle is disabled globally. Task args/kwargs must be
JSON-serialisable. For large binary payloads (images, audio), store
the data in object storage and pass the URL.

Startup
───────
Each queue should be started in a separate worker process to enforce
concurrency limits independently:

  celery -A workers.celery.app worker \
    --queues publishing_queue -c 4 --prefetch-multiplier 1

  celery -A workers.celery.app worker \
    --queues ai_queue -c 2 --prefetch-multiplier 1

  celery -A workers.celery.app worker \
    --queues inbox_queue -c 8 --prefetch-multiplier 4

  celery -A workers.celery.app worker \
    --queues analytics_queue,leads_queue -c 2 --prefetch-multiplier 1

  celery -A workers.celery.app worker \
    --queues token_refresh_queue -c 2 --prefetch-multiplier 1

  celery -A workers.celery.app worker \
    --queues webhook_recovery_queue -c 2 --prefetch-multiplier 1

In development a single worker with --queues=* is fine.
In production use separate Deployments (K8s) or supervisord programs.

Broker / backend URLs
─────────────────────
Read from environment:
  CELERY_BROKER_URL          Redis DB 1  (default: redis://localhost:6379/1)
  CELERY_RESULT_BACKEND      Redis DB 2  (default: redis://localhost:6379/2)

Set these via your secret manager or .env — never hardcode credentials.
"""

from __future__ import annotations

import logging
import os

from celery import Celery
from kombu import Exchange, Queue

logger = logging.getLogger(__name__)

# ── Broker / backend ──────────────────────────────────────────────────────────

_BROKER_URL: str = os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/1")
_RESULT_BACKEND: str = os.environ.get("CELERY_RESULT_BACKEND", "redis://localhost:6379/2")

# ── Celery app ─────────────────────────────────────────────────────────────────

celery_app = Celery(
    "pycore",
    broker=_BROKER_URL,
    backend=_RESULT_BACKEND,
)

# ── Queue definitions ─────────────────────────────────────────────────────────

_default_exchange = Exchange("pycore", type="direct")

QUEUES: tuple[Queue, ...] = (
    Queue(
        "publishing_queue",
        exchange=_default_exchange,
        routing_key="publishing_queue",
    ),
    Queue(
        "ai_queue",
        exchange=_default_exchange,
        routing_key="ai_queue",
    ),
    Queue(
        "inbox_queue",
        exchange=_default_exchange,
        routing_key="inbox_queue",
    ),
    Queue(
        "analytics_queue",
        exchange=_default_exchange,
        routing_key="analytics_queue",
    ),
    Queue(
        "token_refresh_queue",
        exchange=_default_exchange,
        routing_key="token_refresh_queue",
    ),
    Queue(
        "leads_queue",
        exchange=_default_exchange,
        routing_key="leads_queue",
    ),
    Queue(
        "webhook_recovery_queue",
        exchange=_default_exchange,
        routing_key="webhook_recovery_queue",
    ),
)

# ── Task routing — explicit queue per task module prefix ──────────────────────
#
# Pattern: tasks in workers.tasks.<module> are routed by module suffix.
# Individual tasks can override with @celery_app.task(queue="…") or
# by passing queue= to apply_async().

TASK_ROUTES: dict[str, dict[str, str]] = {
    "workers.tasks.publishing.*":        {"queue": "publishing_queue"},
    "workers.tasks.ai.*":                {"queue": "ai_queue"},
    "workers.tasks.inbox.*":             {"queue": "inbox_queue"},
    "workers.tasks.analytics.*":         {"queue": "analytics_queue"},
    "workers.tasks.token.*":             {"queue": "token_refresh_queue"},
    "workers.tasks.leads.*":             {"queue": "leads_queue"},
    "workers.tasks.webhook_recovery.*":  {"queue": "webhook_recovery_queue"},
}

# ── Celery configuration ───────────────────────────────────────────────────────

celery_app.conf.update(
    # ── Serialisation ────────────────────────────────────────────────────
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],         # reject everything else — no pickle
    event_serializer="json",

    # ── Reliability ──────────────────────────────────────────────────────
    # Ack AFTER the task function returns (or raises). If the worker
    # crashes mid-task the message is re-delivered, not silently dropped.
    task_acks_late=True,
    # If the worker process is killed (OOM, SIGKILL, node eviction) while
    # a task is running, REJECT the message so the broker re-queues it
    # instead of silently acknowledging it. Without this, a mid-task
    # process death causes permanent message loss even with task_acks_late.
    task_reject_on_worker_lost=True,
    # One message per prefetch slot — prevents a slow task from blocking
    # fast ones when they share a worker (publish_queue: 1 is safest).
    worker_prefetch_multiplier=1,
    # Visibility timeout must exceed the longest expected task runtime.
    # 4 hours covers the analytics pull (worst-case large org).
    broker_transport_options={"visibility_timeout": 14400},  # 4 h

    # ── Queue / routing ──────────────────────────────────────────────────
    task_queues=QUEUES,
    task_routes=TASK_ROUTES,
    task_default_queue="publishing_queue",
    task_default_exchange="pycore",
    task_default_routing_key="publishing_queue",

    # ── Result backend ───────────────────────────────────────────────────
    result_expires=3600,             # 1 hour — results are polled, not stored
    task_ignore_result=False,        # flip to True per-task if result unused

    # ── Timezone ─────────────────────────────────────────────────────────
    timezone="UTC",
    enable_utc=True,

    # ── Beat ─────────────────────────────────────────────────────────────
    # Schedule is defined in workers.celery.beat and imported by the
    # beat process. Do not define it here to keep app.py import-clean.

    # ── Logging ──────────────────────────────────────────────────────────
    # Celery hijacks the root logger by default — disable that so our
    # structlog / JSON logging config takes precedence.
    worker_hijack_root_logger=False,
    worker_log_color=False,

    # ── Misc ─────────────────────────────────────────────────────────────
    task_track_started=True,         # allows monitoring STARTED state
    task_send_sent_event=True,       # emits task-sent event for Flower
)

# ── Auto-discover tasks ───────────────────────────────────────────────────────
# Scans workers/tasks/<module>.py for @celery_app.task decorated functions.
# Add new task modules to this list as they are created.

celery_app.autodiscover_tasks(
    packages=[
        "workers.tasks.publishing",
        "workers.tasks.ai",
        "workers.tasks.inbox",
        "workers.tasks.analytics",
        "workers.tasks.token",
        "workers.tasks.leads",
        "workers.tasks.linkedin_poll",
        "workers.tasks.youtube_poll",
        "workers.tasks.webhook_recovery",
    ],
    force=True,
)

# Register worker_process_init / worker_process_shutdown signals so every
# Celery worker process gets a persistent asyncio event loop and DB pool.
# Must be imported after celery_app is defined (signal registration is eager).
import workers.celery.async_setup  # noqa: E402, F401

logger.info(
    "Celery app initialised: broker=%s queues=%s",
    _BROKER_URL.split("@")[-1],  # strip credentials from log
    [q.name for q in QUEUES],
)
