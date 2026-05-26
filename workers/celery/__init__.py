"""workers.celery — Celery application package.

Import the Celery app instance from here for worker startup:

    celery -A workers.celery worker --queues publishing_queue -c 4

Or use the convenience entry-point in app.py which registers all tasks.
"""
