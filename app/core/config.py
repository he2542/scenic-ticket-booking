from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "scenic-ticket-booking"
    app_env: str = "dev"
    app_host: str = "127.0.0.1"
    app_port: int = 8000
    log_level: str = "INFO"
    order_expire_seconds: int = Field(default=300, ge=1)
    order_sweep_enabled: bool = False
    order_sweep_interval_seconds: float = Field(default=5.0, gt=0, allow_inf_nan=False)
    order_sweep_batch_size: int = Field(default=100, ge=1)
    database_url: str | None = Field(default=None, repr=False)
    db_pool_size: int = Field(default=20, ge=1)
    db_max_overflow: int = Field(default=20, ge=0)
    db_echo: bool = False
    redis_url: str | None = Field(default=None, repr=False)
    booking_idem_ttl_seconds: int = Field(default=86400, ge=60)
    booking_stream_key: str = "stream:booking:orders"
    booking_dlq_stream_key: str = "stream:booking:dlq"
    booking_stream_group: str = "booking-workers"
    booking_stream_claim_idle_ms: int = Field(default=30000, ge=0)
    booking_stream_max_retries: int = Field(default=3, ge=1)
    booking_consumer_batch_size: int = Field(default=50, ge=1)
    session_cache_mode: Literal["cache_aside", "null_cache", "singleflight", "local_hot"] = (
        "local_hot"
    )
    session_cache_ttl_seconds: int = Field(default=60, ge=1)
    session_cache_jitter_seconds: int = Field(default=10, ge=0)
    session_null_cache_ttl_seconds: int = Field(default=15, ge=1)
    session_local_cache_ttl_seconds: float = Field(default=1.0, gt=0, allow_inf_nan=False)
    session_local_cache_max_size: int = Field(default=256, ge=1)


@lru_cache
def get_settings() -> Settings:
    return Settings()
