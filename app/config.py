from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application configuration loaded from environment variables."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    database_url: str = "postgresql+asyncpg://teton:teton_password@localhost:5433/notifications"
    redis_url: str = "redis://localhost:6379/0"
    gateway_url: str = "http://localhost:9000"
    gateway_push_path: str = "/push"
    service_port: int = 9090
    log_level: str = "INFO"

    # Worker & retry tuning
    worker_concurrency: int = 100
    gateway_timeout_seconds: float = 4.2
    max_retries: int = 8
    base_backoff_seconds: float = 0.1


settings = Settings()
