from functools import lru_cache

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


@lru_cache
def get_settings() -> Settings:
    return Settings()
