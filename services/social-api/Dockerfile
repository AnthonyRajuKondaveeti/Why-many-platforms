# syntax=docker/dockerfile:1
# Layers ordered: system deps → python deps → app code (least → most changed)

# ── Stage 1: builder ─────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder
WORKDIR /build

# Install build tools only in this stage — never carried into production
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
  && rm -rf /var/lib/apt/lists/*

# Copy only the requirements first — pip layer is cached until requirements change
COPY services/social-api/requirements.txt .

# Build wheels into /wheels — no network access needed in production stage
RUN pip install --upgrade pip \
  && pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

# ── Stage 2: production ───────────────────────────────────────────────────────
FROM python:3.12-slim AS production
WORKDIR /app

# Install only runtime system libs (no gcc, no build tools)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
  && rm -rf /var/lib/apt/lists/*

# Create non-root user before copying anything
RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

# Install pre-built wheels — no compiler needed, no internet access needed
COPY --from=builder /wheels /wheels
RUN pip install --no-cache-dir --no-index --find-links=/wheels /wheels/* \
  && rm -rf /wheels

# Copy application code last (changes most frequently)
COPY shared/ ./shared/
COPY services/__init__.py ./services/__init__.py
COPY services/social_api/ ./services/social_api/
COPY migrations/ ./migrations/

# Drop to non-root for all subsequent commands
USER appuser

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health/live')"

CMD ["uvicorn", "services.social_api.main:app", \
     "--host", "0.0.0.0", "--port", "8000", \
     "--workers", "2", "--no-access-log"]
