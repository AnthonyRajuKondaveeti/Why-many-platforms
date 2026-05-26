"""workers.tasks.publishing — Post publishing tasks.

Business logic added in Phase 6 (Social Connector layer).
Queue: publishing_queue (concurrency=4, prefetch=1)
"""

from __future__ import annotations

# Tasks registered here are discovered by:
#   celery_app.autodiscover_tasks(packages=["workers.tasks.publishing"])
#
# Stub — no tasks registered yet.
