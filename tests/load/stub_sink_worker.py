"""Stub delivery sink for the inbox-consumer load test.

Celery's app.task(name=...) decorator does NOT rebind an already-registered
name to a new function — Celery's _task_from_fun short-circuits and returns
the existing Task instance if the name is already in the registry (confirmed
empirically: re-decorating with the same explicit name is a no-op). So this
module instead monkeypatches the `run` attribute on the dynamically-generated
Task subclass for workers.tasks.inbox.process_inbox_message, in place, after
the real task has been registered by celery_app's autodiscover_tasks(). The
task name, queue routing, and Task instance identity are all unchanged, so
inbox_consumer.py's process_inbox_message.apply_async(...) call requires zero
modification — only the *execution* differs: instead of writing to Postgres,
the stub records (org_id, message_id) into a Redis set so a published-set can
be diffed against a delivered-set.

Run in place of the real celery-inbox worker (stop that container first, or
messages race between the two):

    celery -A tests.load.stub_sink_worker worker \
        --loglevel=info --queues=inbox_queue --concurrency=8 --prefetch-multiplier=4
"""

from __future__ import annotations

import os
import time

import redis

from workers.celery.app import celery_app


def _with_db(url: str, db: int) -> str:
    return f"{url.rstrip('/').rsplit('/', 1)[0]}/{db}"


_BOOKKEEPING_DB = int(os.environ.get("LOADTEST_BOOKKEEPING_DB", "3"))
_bookkeeping_url = _with_db(
    os.environ.get("EVENT_BUS_URL", "redis://localhost:6379/0"), _BOOKKEEPING_DB
)
_redis = redis.from_url(_bookkeeping_url, decode_responses=True)

RUN_ID = os.environ.get("LOADTEST_RUN_ID", "default")

_TASK_NAME = "workers.tasks.inbox.process_inbox_message"
_real_task = celery_app.tasks[_TASK_NAME]


def _stub_run(
    self,
    org_id: str,
    platform: str,
    message_id: str,
    thread_id: str,
    sender_name: str,
    sender_platform_id: str,
    content: str,
    received_at: str,
    message_type: str = "dm",
    published_at: float | None = None,
    **_extra,
) -> dict:
    now = time.time()
    _redis.sadd(f"lt:{RUN_ID}:delivered", f"{org_id}:{message_id}")
    if published_at is not None:
        latency_ms = (now - float(published_at)) * 1000
        _redis.rpush(f"lt:{RUN_ID}:latency_ms", f"{latency_ms:.3f}")
    return {"stub": True, "org_id": org_id, "message_id": message_id}


# Reassign on the Task *class* (not the instance) so self.run(...) still goes
# through the normal method-descriptor binding.
type(_real_task).run = _stub_run
