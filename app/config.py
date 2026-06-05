"""Centralised, env-driven configuration.

Mirrors the 12-factor style of the Java service: every value has a sensible
default for local development and can be overridden by an environment variable
(prefixed ``QFW_``) or a ``.env`` file.
"""
from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="QFW_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # ---- HTTP server (this service) ----
    host: str = "0.0.0.0"
    port: int = 9000

    # ---- QueueForge Java REST API ----
    api_base_url: str = "http://localhost:8080"
    api_timeout_seconds: float = 10.0

    # ---- Redis ----
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    queue_key: str = "queueforge:jobs"

    # ---- Kafka ----
    kafka_bootstrap_servers: str = "localhost:9094"
    kafka_topic: str = "queueforge.jobs.events"
    kafka_group_id: str = "queueforge-pyworker-analytics"

    # ---- Worker ----
    worker_enabled: bool = True
    worker_concurrency: int = Field(default=4, ge=1, le=64)
    worker_base_processing_seconds: float = Field(default=0.75, ge=0.0)
    worker_failure_rate: float = Field(default=0.15, ge=0.0, le=1.0)
    worker_poll_timeout_seconds: int = Field(default=5, ge=1)

    # ---- Analytics ----
    analytics_enabled: bool = True
    analytics_window_seconds: int = Field(default=60, ge=5)
    reconcile_interval_seconds: int = Field(default=15, ge=1)

    # ---- Anomaly thresholds ----
    alert_failure_rate: float = Field(default=0.40, ge=0.0, le=1.0)
    alert_queue_depth: int = Field(default=100, ge=1)

    # ---- Logging ----
    log_level: str = "INFO"

    @property
    def redis_url(self) -> str:
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"


@lru_cache
def get_settings() -> Settings:
    """Process-wide singleton. Cached so every module shares one instance."""
    return Settings()
