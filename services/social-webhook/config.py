"""social-webhook configuration — all settings via Pydantic BaseSettings."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: str
    event_bus_url: str

    # HMAC secrets per platform (loaded from AWS Secrets Manager at runtime)
    meta_webhook_secret: str
    linkedin_webhook_secret: str
    x_webhook_secret: str
    youtube_webhook_secret: str

    dedup_ttl_seconds: int = 86400  # 24 hours

    log_level: str = "INFO"
    otel_endpoint: str = ""
