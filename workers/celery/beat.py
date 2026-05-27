"""Celery Beat schedule — periodic task definitions.

Run the beat scheduler with:

    celery -A workers.celery.app beat --loglevel=info

In production, run beat as a SINGLE instance (not per-replica) to avoid
double-firing. Use a Kubernetes CronJob or a dedicated beat Deployment with
replicas=1 and a Lease-based leader-election sidecar if you need HA.

Schedule
────────
┌───────────────────────────────┬──────────────┬──────────────────────────────┐
│ Task                          │ Interval     │ Purpose                      │
├───────────────────────────────┼──────────────┼──────────────────────────────┤
│ token_refresh_task            │ every 30 min │ Proactively refresh expiring │
│                               │              │ OAuth tokens before they are  │
│                               │              │ used by publishing tasks.     │
├───────────────────────────────┼──────────────┼──────────────────────────────┤
│ analytics_pull_task           │ every 4 h    │ Pull platform analytics       │
│                               │              │ (impressions, reach, etc.)    │
│                               │              │ for all connected accounts.   │
└───────────────────────────────┴──────────────┴──────────────────────────────┘

Adding new schedules
────────────────────
1. Define the task in workers/tasks/<module>.py.
2. Add an entry to BEAT_SCHEDULE below.
3. The key is an arbitrary human-readable name — it appears in beat logs
   and the Flower UI. Use snake_case and make it descriptive.
"""

from __future__ import annotations

from celery.schedules import crontab

from workers.celery.app import celery_app

# ── Beat schedule ─────────────────────────────────────────────────────────────

BEAT_SCHEDULE: dict[str, dict] = {
    # Refresh expiring OAuth tokens for all connected accounts.
    # Runs every 30 minutes so tokens with < 30-min TTL are caught.
    # Dispatched to token_refresh_queue with concurrency=2.
    "token-refresh-every-30-minutes": {
        "task": "workers.tasks.token.refresh_expiring_tokens",
        "schedule": crontab(minute="*/30"),
        "options": {
            "queue": "token_refresh_queue",
            "expires": 25 * 60,  # 25 min — drop if not started before next run
        },
    },
    # Pull analytics (impressions, reach, engagement) from all platforms.
    # Runs at :00 every 4 hours so data lag ≤ 4 hours.
    "analytics-pull-every-4-hours": {
        "task": "workers.tasks.analytics.pull_platform_analytics",
        "schedule": crontab(minute="0", hour="*/4"),
        "options": {
            "queue": "analytics_queue",
            "expires": 3.5 * 60 * 60,  # 3.5 h — drop if still queued at next run
        },
    },
    # Drain the webhook_buffer table when Redis is available.
    # Fired every 60 s; the recovery worker bails early if Redis is still down.
    # expires=55 discards the task if it is not consumed before the next beat
    # tick fires, preventing a queue build-up when the inbox worker is slow.
    "process-webhook-buffer": {
        "task": "workers.tasks.webhook_recovery.process_webhook_buffer",
        "schedule": 60.0,  # every 60 seconds
        "options": {
            "queue": "inbox_queue",
            "expires": 55,  # discard if not consumed before next beat fires
        },
    },
}

# Register the beat schedule on the Celery app instance.
# This must happen at module import time so `celery beat` picks it up.
celery_app.conf.beat_schedule = BEAT_SCHEDULE
celery_app.conf.beat_schedule_filename = "celerybeat-schedule"  # SQLite shelf file
