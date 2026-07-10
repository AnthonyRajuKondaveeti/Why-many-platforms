.PHONY: install lint test migrate \
        docker-up docker-down docker-test docker-obs \
        worker-all worker-publishing worker-ai worker-inbox \
        worker-analytics worker-token worker-webhook-recovery worker-beat \
        lock check-imports

# ── Development setup ─────────────────────────────────────────────────────────

install:
	pip install -e ".[dev]"
	cd frontend && npm install

lint:
	ruff check .
	mypy services/ shared/ workers/
	python scripts/check_eventbus_imports.py

test:
	pytest tests/ -v --cov=services --cov=shared --cov-report=term-missing -x

migrate:
	alembic -c migrations/alembic.ini upgrade head

# ── Docker ────────────────────────────────────────────────────────────────────
# docker-compose.yml is at project root (NCF-01 fix).

docker-up:
	docker compose up -d

docker-down:
	docker compose down

docker-test:
	docker compose -f docker/docker-compose.test.yml up --abort-on-container-exit

# Observability stack (Prometheus, Loki, Grafana, Jaeger, Alertmanager)
docker-obs:
	docker compose -f docker-compose.yml -f infra/docker-compose.observability.yml up -d

# ── Celery workers ────────────────────────────────────────────────────────────
# See workers/README.md for concurrency and prefetch rationale.

# All queues in one process — development only
worker-all:
	celery -A workers.celery.app worker \
		--queues=publishing_queue,ai_queue,inbox_queue,analytics_queue,token_refresh_queue \
		--concurrency=4 --prefetch-multiplier=1 --loglevel=info

# Per-queue workers — use in production (one Deployment per queue in K8s)
worker-publishing:
	celery -A workers.celery.app worker \
		--queues=publishing_queue -c 4 --prefetch-multiplier=1 --loglevel=info

worker-ai:
	celery -A workers.celery.app worker \
		--queues=ai_queue -c 2 --prefetch-multiplier=1 --loglevel=info

worker-inbox:
	celery -A workers.celery.app worker \
		--queues=inbox_queue -c 8 --prefetch-multiplier=4 --loglevel=info

worker-analytics:
	celery -A workers.celery.app worker \
		--queues=analytics_queue -c 2 --prefetch-multiplier=1 --loglevel=info

worker-token:
	celery -A workers.celery.app worker \
		--queues=token_refresh_queue -c 2 --prefetch-multiplier=1 --loglevel=info

# Connects as pycore_recovery, not pycore_app — see docker-compose.yml
worker-webhook-recovery:
	celery -A workers.celery.app worker \
		--queues=webhook_recovery_queue -c 2 --prefetch-multiplier=1 --loglevel=info

# Beat scheduler — run EXACTLY ONE process; never scale horizontally
worker-beat:
	celery -A workers.celery.app beat \
		--loglevel=info --schedule=/tmp/celerybeat-schedule

# ── Dependency lockfile ───────────────────────────────────────────────────────
# Generates requirements.txt from pyproject.toml for reproducible CI installs.
# Requires pip-tools: pip install pip-tools
lock:
	pip-compile pyproject.toml \
		--output-file=requirements.txt \
		--no-emit-index-url \
		--strip-extras \
		--resolver=backtracking
	@echo "requirements.txt updated. Commit it."

# ── Import hygiene ────────────────────────────────────────────────────────────
check-imports:
	python scripts/check_eventbus_imports.py
