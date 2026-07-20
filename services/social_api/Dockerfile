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

# Single lockfile for the whole monorepo — cache busts only when deps change
COPY pyproject.toml requirements.txt ./
RUN pip install --upgrade pip
RUN --mount=type=ssh pip wheel --no-cache-dir --wheel-dir /wheels -r requirements.txt

# ── Stage 2: production ───────────────────────────────────────────────────────
FROM python:3.12-slim AS production
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
  && rm -rf /var/lib/apt/lists/*

RUN addgroup --system appgroup && adduser --system --ingroup appgroup appuser

# pip's hash-checking mode does not support VCS requirements at all (a
# pip/pip-tools limitation, not a bug here) — pycore-commons is a git
# dependency and pip-compile could not generate a hash for it, so it's the
# one line in requirements.txt with none. --require-hashes is all-or-
# nothing per invocation, so it's split: hash-verify every third-party
# PyPI dependency (the thing that actually protects against index
# tampering/typosquatting), then install pycore-commons separately from
# the same offline wheelhouse /wheels already built in stage 1 over an
# authenticated SSH connection to a repo we control — not an unverified
# network fetch.
COPY --from=builder /wheels /wheels
COPY requirements.txt ./
RUN grep -v '^pycore-commons ' requirements.txt > requirements.hashed.txt \
  && pip install --no-cache-dir --no-index --find-links=/wheels --require-hashes -r requirements.hashed.txt \
  && pip install --no-cache-dir --no-index --find-links=/wheels pycore-commons \
  && rm -rf /wheels requirements.txt requirements.hashed.txt

COPY shared/ ./shared/
COPY services/__init__.py ./services/__init__.py
COPY services/social_api/ ./services/social_api/
COPY migrations/ ./migrations/

USER appuser

EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health/live')"

CMD ["uvicorn", "services.social_api.main:app", \
     "--host", "0.0.0.0", "--port", "8000", \
     "--workers", "2", "--no-access-log"]
