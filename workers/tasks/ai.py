"""AI scoring and suggestion task — Phase 3 implementation.

Placeholder: registered so inbox_queue can dispatch without NotRegistered error.
"""
from __future__ import annotations

from workers.celery.app import celery_app


@celery_app.task(
    name="workers.tasks.ai.score_and_suggest_task",
    queue="ai_queue",
)
def score_and_suggest_task(org_id: str, message_id: str) -> None:
    """Score an inbox message and generate AI reply suggestions. Phase 3."""
    pass
