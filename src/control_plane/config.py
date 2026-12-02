"""Runtime settings loaded from environment variables."""

from __future__ import annotations

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql://controlplane:controlplane_dev_only@postgres:5432/controlplane"
    rabbitmq_url: str = "amqp://controlplane:controlplane_dev_only@rabbitmq:5672/"
    migrations_dir: Path = Path(__file__).resolve().parents[2] / "migrations"

    db_pool_min_size: int = 2
    db_pool_max_size: int = 20

    outbox_poll_interval_ms: int = 250
    outbox_batch_size: int = 50
    outbox_retry_base_delay_ms: int = 100
    outbox_retry_max_delay_ms: int = 5000

    consumer_max_retries: int = 3
    consumer_retry_base_delay_ms: int = 200
    consumer_retry_max_delay_ms: int = 5000
