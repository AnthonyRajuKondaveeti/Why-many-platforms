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
│ schedule_due_posts            │ every 30 s   │ Dispatch publish_post for    │
│                               │              │ posts where scheduled_for ≤  │
│                               │              │ NOW() and status=scheduled.  │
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
    # Scan for posts due to publish and dispatch one publish_post task per post.
    # Runs every 30 s; expires=25 ensures we drop a tick rather than queue up
    # stale dispatch runs if the publishing_queue workers are slow.
    "publish-scheduler-every-30-seconds": {
        "task": "workers.tasks.publishing.schedule_due_posts",
        "schedule": 30.0,
        "options": {
            "queue": "publishing_queue",
            "expires": 25,
        },
    },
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
    # Sweep leads older than 1 hour with no CRM sync.
    # Catches leads missed by the event-driven dispatch (HubSpot down, broker hiccup).
    # expires=14 min discards the beat tick if the leads_queue is backed up.
    "crm-sync-sweep-every-15-minutes": {
        "task": "workers.tasks.leads.sweep_unsynced_leads",
        "schedule": crontab(minute="*/15"),
        "options": {
            "queue": "leads_queue",
            "expires": 14 * 60,  # 14 min
        },
    },
    # Poll LinkedIn org page posts for new comments.
    # LinkedIn does not send webhooks to non-partner apps, so we poll every 10
    # minutes. The task fetches the 20 most recent posts per org page account and
    # ingests any new comments from the last 15 minutes. ON CONFLICT DO NOTHING
    # makes repeated runs idempotent.
    "linkedin-comment-poll-every-10-minutes": {
        "task": "workers.tasks.linkedin_poll.poll_linkedin_comments",
        "schedule": crontab(minute="*/10"),
        "options": {
            "queue": "inbox_queue",
            "expires": 9 * 60,  # drop if not consumed before next 10-min tick
        },
    },
    # Poll YouTube channels for new comments.
    # YouTube Data API v3 quota: 10,000 units/day; commentThreads.list = 1 unit.
    # Polling every 10 minutes with a 15-minute lookback window keeps comment
    # latency under 10 minutes without exhausting the daily quota.
    "youtube-comment-poll-every-10-minutes": {
        "task": "workers.tasks.youtube_poll.poll_youtube_comments",
        "schedule": crontab(minute="*/10"),
        "options": {
            "queue": "inbox_queue",
            "expires": 9 * 60,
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
