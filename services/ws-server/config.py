"""ws-server configuration — all settings via Pydantic BaseSettings."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    redis_url: str
    event_bus_url: str
    jwt_secret_key: str
    jwt_algorithm: str = "RS256"
    cors_origins: list[str] = []
    log_level: str = "INFO"
    otel_endpoint: str = ""
