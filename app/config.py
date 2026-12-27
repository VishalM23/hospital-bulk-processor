from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_name: str = "Hospital Bulk Processing System"
    app_version: str = "1.0.0"

    # Upstream Hospital Directory API
    upstream_base_url: str = "https://hospital-directory.onrender.com"

    # Concurrency & HTTP client tuning
    upstream_max_concurrency: int = Field(default=10, ge=1, le=20)
    global_max_concurrency: int = Field(default=20, ge=1, le=100)
    upstream_connect_timeout_seconds: float = Field(default=10.0, gt=0)
    upstream_read_timeout_seconds: float = Field(default=30.0, gt=0)
    upstream_write_timeout_seconds: float = Field(default=10.0, gt=0)
    upstream_pool_timeout_seconds: float = Field(default=10.0, gt=0)

    # Retry policy
    upstream_max_retries: int = Field(default=3, ge=1, le=10)
    upstream_retry_base_delay_seconds: float = Field(default=0.5, ge=0.0)

    # CSV validation limits
    max_hospitals_per_batch: int = Field(default=20, ge=1, le=100)
    max_csv_size_bytes: int = Field(default=1_048_576, ge=1024)

    # In-memory state store limits
    max_stored_batches: int = Field(default=500, ge=10)
    batch_ttl_seconds: int = Field(default=86400, ge=60)

    # CORS & Logging
    cors_allow_origins: list[str] = Field(default_factory=lambda: ["*"])
    log_level: str = "INFO"


@lru_cache
def get_settings() -> Settings:
    return Settings()
