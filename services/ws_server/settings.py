from __future__ import annotations

import uuid

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    redis_url: str = "redis://localhost:6379/0"
    database_url: str = "postgresql+asyncpg://pycore:pycore@localhost:5432/pycore"
    event_bus_url: str = "redis://localhost:6379/1"
    jwt_public_key_path: str = ""
    log_level: str = "INFO"
    environment: str = "development"
    node_id: str = str(uuid.uuid4())[:8]
    # Explicit allowlist of origins permitted to open WebSocket connections.
    # Empty list blocks all cross-origin upgrades (fail-closed).
    cors_allowed_origins: str | list[str] = "*"

    model_config = {"env_file": ".env", "extra": "ignore"}
