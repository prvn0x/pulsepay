from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PULSEPAY_", extra="ignore")

    database_url: str = "postgresql://pulsepay:pulsepay@localhost:55432/pulsepay"
    redis_url: str = "redis://localhost:56379/0"
    log_level: str = "INFO"
    metrics_port: int = 9100

    # PostgreSQL allows 25 connections in total, 3 of them reserved for superusers.
    # Defaults add up to 17 with one replica of each service.
    api_pool_size: int = 8
    worker_pool_size: int = 3
    dispatcher_pool_size: int = 5
    pool_acquire_timeout_s: float = 10.0

    upload_dir: Path = Path("/var/lib/pulsepay/uploads")
    max_upload_bytes: int = 100 * 1024 * 1024
    max_batch_rows: int = 500_000

    ingest_chunk_rows: int = 5_000
    settle_chunk_rows: int = 2_000
    worker_concurrency: int = 2
    worker_poll_interval_s: float = 0.5
    batch_max_failures: int = 5

    webhook_timeout_s: float = 5.0
    # About two hours of retries. docker-compose.yml shortens this for demos.
    webhook_max_attempts: int = 12
    webhook_backoff_base_s: float = 5.0
    webhook_backoff_max_s: float = 3_600.0
    webhook_tenant_concurrency: int = 20
    webhook_slice_size: int = 200
    webhook_poll_interval_s: float = 0.25

    analytics_fresh_s: float = 2.0
    analytics_stale_s: float = 60.0

    mock_receiver_base_url: str = "http://mock-receiver:8000"
    enable_simulations: bool = True


@lru_cache
def get_settings() -> Settings:
    return Settings()
