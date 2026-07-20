# syntax=docker/dockerfile:1
# Layers ordered: system deps → python deps → app code (least → most changed)

# ── Stage 1: builder ─────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder
WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    git \
    openssh-client \
  && rm -rf /var/lib/apt/lists/*

# requirements.txt now includes a private-repo VCS dependency
# (pycore-commons, subdirectory=commons) — pip needs SSH access to clone
# it. --mount=type=ssh forwards the host's ssh-agent into this RUN step
# only (never baked into the image); requires `ssh: [default]` on this
# service's build: block in docker-compose and a loaded host ssh-agent.
RUN mkdir -p -m 0700 /root/.ssh && ssh-keyscan github.com >> /root/.ssh/known_hosts

COPY pyproject.toml requirements.txt ./
RUN pip install --upgrade pip
RUN --mount=type=ssh pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

# ── Stage 2: production ───────────────────────────────────────────────────────
FROM python:3.12-slim AS production
WORKDIR /app

RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

# See services/social_api/Dockerfile for why this is split: pip's
# hash-checking mode can't hash a VCS requirement (pycore-commons) at all,
# and --require-hashes is all-or-nothing per invocation.
COPY --from=builder /wheels /wheels
COPY requirements.txt ./
RUN grep -v '^pycore-commons ' requirements.txt > requirements.hashed.txt \
  && pip install --no-cache-dir --no-index --find-links=/wheels --require-hashes -r requirements.hashed.txt \
  && pip install --no-cache-dir --no-index --find-links=/wheels pycore-commons \
  && rm -rf /wheels requirements.txt requirements.hashed.txt

COPY shared/ ./shared/
COPY services/__init__.py ./services/__init__.py
COPY services/ws_server/ ./services/ws_server/

USER appuser

EXPOSE 8002
# Socket.IO uses long-lived connections — health check via a lightweight HTTP path
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8002/health')"

CMD ["uvicorn", "services.ws_server.main:app", \
     "--host", "0.0.0.0", "--port", "8002", \
     "--workers", "1"]
