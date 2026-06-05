from __future__ import annotations

import pytest

from app.config import Settings


@pytest.fixture
def settings() -> Settings:
    """Deterministic settings for tests (no failures, tiny windows)."""
    return Settings(
        worker_enabled=True,
        worker_concurrency=1,
        worker_base_processing_seconds=0.0,
        worker_failure_rate=0.0,
        worker_poll_timeout_seconds=1,
        analytics_enabled=True,
        analytics_window_seconds=60,
        reconcile_interval_seconds=1,
        alert_failure_rate=0.4,
        alert_queue_depth=100,
    )
