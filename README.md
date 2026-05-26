# PyCore Social Media Hub

Multi-tenant SaaS platform consolidating social media management, customer engagement,
AI-powered reply generation, content scheduling, and lead capture.

## Services

| Service | Description |
|---|---|
| `services/social-api` | FastAPI — OAuth, posts, inbox, leads, analytics, AI proxy |
| `services/social-webhook` | FastAPI — inbound webhooks, HMAC validation, event bus publisher |
| `services/ws-server` | Socket.IO — real-time push to browser sessions |
| `services/celery-workers` | Celery — inbox, ai, publishing, analytics, token_refresh queues |

## Shared Packages

| Package | Description |
|---|---|
| `shared/core` | EventBus, logging, tracing, secrets, rate limiter, circuit breaker |
| `shared/db` | SQLAlchemy base, session factory, RLS helpers |
| `shared/connectors` | BaseSocialConnector + Instagram, Facebook, LinkedIn, X, YouTube, Telegram |

## Quick Start

```bash
make install       # install all dependencies
make docker-up     # start local infrastructure (Postgres, Redis)
make migrate       # run Alembic migrations
make test          # run full test suite
make lint          # ruff + mypy
```

## Platform Coverage

Instagram · Facebook · LinkedIn · X · YouTube · Telegram

## Build Phases

- **Phase 0** — Foundation (infra, DB, EventBus, observability)
- **Phase 1** — OAuth + Instagram (Weeks 3–5)
- **Phase 2** — Webhook + Inbox (Weeks 6–8)
- **Phase 3** — Post Scheduling + AI (Weeks 9–15) ← MVP
- **Phase 4** — All Platforms (Weeks 16–19)
- **Phase 5** — Leads + Analytics (Weeks 16–19)
- **Phase 6** — Hardening + DR (Weeks 20–24)
