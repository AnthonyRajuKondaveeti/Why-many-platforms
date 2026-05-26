"""social-api configuration — all settings via Pydantic BaseSettings."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Database
    database_url: str
    database_pool_size: int = 20

    # Redis
    redis_url: str

    # JWT
    jwt_secret_key: str
    jwt_algorithm: str = "RS256"
    jwt_access_token_expire_hours: int = 8
    jwt_refresh_token_expire_days: int = 30

    # Encryption (OAuth tokens at rest)
    token_encryption_key_id: str  # AWS KMS key ID — never the key itself

    # Event bus
    event_bus_url: str

    # Instagram OAuth (Phase 1)
    instagram_client_id: str = ""
    instagram_client_secret: str = ""

    # Service URLs (Phase 1 — OAuth callback construction and frontend redirect)
    base_url: str = "http://localhost:8000"
    frontend_url: str = "http://localhost:3000"

    # CORS
    cors_origins: list[str] = []

    # Observability
    otel_endpoint: str = ""
    log_level: str = "INFO"
