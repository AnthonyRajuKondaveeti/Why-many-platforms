# syntax=docker/dockerfile:1
# workers/Dockerfile — Two-stage build for Celery workers.
#
# Build context: project root (so shared/ and workers/ are both accessible).
#
# Usage (from project root):
#   docker build -f workers/Dockerfile -t pycore-celery-workers .
#
# Layers ordered: system deps → python deps → app code (least → most changed).

# ── Stage 1: builder ─────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder
WORKDIR /build

# gcc + libpq-dev required to build asyncpg and cryptography wheels.
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
  && rm -rf /var/lib/apt/lists/*

# Single lockfile for the whole monorepo — cache busts only when deps change.
COPY pyproject.toml requirements.txt ./
RUN pip install --upgrade pip \
  && pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

# ── Stage 2: production ───────────────────────────────────────────────────────
FROM python:3.12-slim AS production
WORKDIR /app

# Runtime-only system lib: libpq5 for asyncpg.
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
  && rm -rf /var/lib/apt/lists/*

# Non-root user — worker processes must not run as root.
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

COPY --from=builder /wheels /wheels
COPY requirements.txt ./
RUN pip install --no-cache-dir --no-index --find-links=/wheels --require-hashes -r requirements.txt \
  && rm -rf /wheels requirements.txt

# Copy application source.
# IMPORTANT: shared/ must come before workers/ so the PYTHONPATH includes
# both packages. Build context is the project root.
COPY shared/ ./shared/
COPY services/__init__.py ./services/__init__.py
COPY services/social_api/ ./services/social_api/
COPY workers/ ./workers/

# No credentials in any layer — all secrets are injected at runtime via env.
USER appuser

# Default command: start a worker that pulls from ALL queues.
# In production, override with per-queue commands via K8s Deployment commands
# or docker-compose service definitions. See workers/README.md for per-queue
# concurrency and prefetch flags.
#
# NOTE: webhook_recovery_queue's task (process_webhook_buffer) needs the
# pycore_recovery DB role, not the pycore_app role this default command's
# DATABASE_URL typically points at (see docker-compose.yml's celery-webhook-
# recovery service). Running this default multi-queue command as-is will
# still fail that task's cross-tenant query unless DATABASE_URL is overridden
# to connect as pycore_recovery — this CMD is a dev-only convenience, not a
# substitute for the per-queue, per-role service definitions.
CMD ["celery", "-A", "workers.celery.app", "worker", \
     "--loglevel=info", \
     "--queues=publishing_queue,ai_queue,inbox_queue,leads_queue,analytics_queue,token_refresh_queue,webhook_recovery_queue"]
