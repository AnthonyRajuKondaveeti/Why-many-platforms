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

# gcc + libpq-dev required to build asyncpg and psycopg2 wheels.
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
  && rm -rf /var/lib/apt/lists/*

# Copy only pyproject.toml first so pip install is cached until deps change.
COPY pyproject.toml .

# Build wheels for all project dependencies (no dev extras — workers are prod).
RUN pip install --upgrade pip \
  && pip wheel --no-cache-dir --wheel-dir /wheels \
       "celery[redis]>=5.4" \
       "kombu>=5.3" \
       "redis[hiredis]>=5.2" \
       "pydantic>=2.9" \
       "pydantic-settings>=2.5" \
       "sqlalchemy[asyncio]>=2.0" \
       "asyncpg>=0.29" \
       "httpx>=0.27" \
       "opentelemetry-api>=1.25" \
       "opentelemetry-sdk>=1.25" \
       "opentelemetry-exporter-otlp-proto-grpc>=1.25" \
       "opentelemetry-instrumentation-celery>=0.46b0" \
       "structlog>=24.1" \
       "prometheus-client>=0.20" \
       "cryptography>=43.0" \
       "PyJWT>=2.9" \
       "openai>=1.40.0"

# ── Stage 2: production ───────────────────────────────────────────────────────
FROM python:3.12-slim AS production
WORKDIR /app

# Runtime-only system lib: libpq5 for asyncpg.
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
  && rm -rf /var/lib/apt/lists/*

# Non-root user — worker processes must not run as root.
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

# Install pre-built wheels without touching PyPI (air-gap-safe).
COPY --from=builder /wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links=/wheels /wheels/* \
  && rm -rf /wheels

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
CMD ["celery", "-A", "workers.celery.app", "worker", \
     "--loglevel=info", \
     "--queues=publishing_queue,ai_queue,inbox_queue,analytics_queue,token_refresh_queue"]
