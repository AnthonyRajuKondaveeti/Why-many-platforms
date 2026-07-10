# PyCore Celery Workers

This directory contains the canonical Celery application for all PyCore async tasks.

**Entrypoint:** `workers.celery.app:celery_app`  
**Task modules:** `workers/tasks/*.py`  
**Beat schedule:** `workers/celery/beat.py`

---

## Queue architecture

| Queue               | Concurrency | Prefetch | Workload                        |
|---------------------|-------------|----------|---------------------------------|
| `publishing_queue`  | 4           | 1        | OAuth-signed platform posts     |
| `ai_queue`          | 2           | 1        | LLM inference, embeddings       |
| `inbox_queue`       | 8           | 4        | Incoming message processing     |
| `analytics_queue`   | 2           | 1        | Metrics pull & aggregation      |
| `token_refresh_queue` | 2         | 1        | OAuth token refresh sweeps      |
| `webhook_recovery_queue` | 2      | 1        | Drain webhook_buffer fallback table (connects as `pycore_recovery`, not `pycore_app`) |

`inbox_queue` uses prefetch=4 because messages are short-lived and I/O bound.  
All other queues use prefetch=1 to prevent a slow task blocking fast ones.

---

## Starting workers

In **development**, a single worker consuming all queues is fine:

```bash
make worker-all
```

In **production**, start one worker process per queue (enforces concurrency limits):

```bash
# Run each in a separate terminal / container / supervisord program

make worker-publishing   # -c 4  --prefetch-multiplier 1
make worker-ai           # -c 2  --prefetch-multiplier 1
make worker-inbox        # -c 8  --prefetch-multiplier 4
make worker-analytics    # -c 2  --prefetch-multiplier 1
make worker-token        # -c 2  --prefetch-multiplier 1
```

Or directly:

```bash
# publishing_queue
celery -A workers.celery.app worker \
  --queues publishing_queue -c 4 --prefetch-multiplier 1 --loglevel=info

# ai_queue
celery -A workers.celery.app worker \
  --queues ai_queue -c 2 --prefetch-multiplier 1 --loglevel=info

# inbox_queue  (prefetch=4 — messages are short I/O-bound bursts)
celery -A workers.celery.app worker \
  --queues inbox_queue -c 8 --prefetch-multiplier 4 --loglevel=info

# analytics_queue
celery -A workers.celery.app worker \
  --queues analytics_queue -c 2 --prefetch-multiplier 1 --loglevel=info

# token_refresh_queue
celery -A workers.celery.app worker \
  --queues token_refresh_queue -c 2 --prefetch-multiplier 1 --loglevel=info

# webhook_recovery_queue (connects as pycore_recovery — see docker-compose.yml)
celery -A workers.celery.app worker \
  --queues webhook_recovery_queue -c 2 --prefetch-multiplier 1 --loglevel=info
```

## Starting beat (scheduled tasks)

```bash
make worker-beat
# or:
celery -A workers.celery.app beat --loglevel=info --schedule=/tmp/celerybeat-schedule
```

Beat must run as a **single process** — never run multiple beat processes for the same broker.

---

## Required environment variables

| Variable               | Example                          | Purpose                        |
|------------------------|----------------------------------|--------------------------------|
| `CELERY_BROKER_URL`    | `redis://redis:6379/1`           | Redis DB 1 for task queue      |
| `CELERY_RESULT_BACKEND`| `redis://redis:6379/2`           | Redis DB 2 for task results    |
| `DATABASE_URL`         | `postgresql+asyncpg://…`         | PostgreSQL for task side effects |
| `REDIS_URL`            | `redis://redis:6379/0`           | Redis DB 0 for EventBus        |
| `JAEGER_ENDPOINT`      | `jaeger:4317`                    | OTel trace exporter (optional) |
| `LOG_LEVEL`            | `INFO`                           | Structlog level                |

---

## Task authoring rules

1. Always inherit from `CeleryBaseTask`, never `celery.Task` directly.
2. Always use `apply_async(queue="queue_name")` — never `.delay()`.
3. Task args and kwargs must be JSON-serialisable (no Python objects).
4. For binary payloads (images, audio), store in object storage and pass the URL.
5. Never log `args` or `kwargs` — they may contain OAuth tokens or PII.
6. Declare `bind=True` so `self` is the task instance for retry/DLQ access.

Example:

```python
from workers.celery.app import celery_app
from workers.celery.base import CeleryBaseTask

@celery_app.task(
    base=CeleryBaseTask,
    bind=True,
    queue="publishing_queue",
    name="workers.tasks.publishing.publish_post",
)
def publish_post(self: CeleryBaseTask, *, post_id: str, org_id: str) -> dict:
    ...
    try:
        result = platform_api.post(post_id)
    except RateLimitError as exc:
        raise self.retry(exc=exc)   # countdown auto-computed with jitter
    return {"status": "published", "post_id": post_id}
```

---

## Building the Docker image

```bash
# From project root (build context must be .)
docker build -f workers/Dockerfile -t pycore-celery-workers .
```

See `workers/Dockerfile` for layer details.
