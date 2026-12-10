from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application configuration loaded from environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://teton:teton_password@localhost:5432/notifications"
    redis_url: str = "redis://localhost:6379/0"
    gateway_url: str = "http://localhost:8080"
    service_port: int = 9090
    log_level: str = "INFO"

    # Worker & retry tuning
    gateway_timeout_seconds: float = 5.0
    max_retries: int = 5
    base_backoff_seconds: float = 0.5


settings = Settings()
