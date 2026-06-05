"""Periodic reconciler.

The Kafka stream gives us *deltas*; this loop periodically polls the Java
``GET /jobs/stats`` endpoint for ground truth (queue depth, totals by status)
and pushes those into the analytics engine + Prometheus gauges. It also feeds
the queue-backlog anomaly detector.
"""
from __future__ import annotations

import asyncio
import contextlib

from app.analytics.engine import AnalyticsEngine
from app.clients.queueforge_api import QueueForgeClient
from app.config import Settings
from app.observability import metrics
from app.observability.logging import get_logger

log = get_logger("qfw.reconciler")


class Reconciler:
    def __init__(self, settings: Settings, api: QueueForgeClient, engine: AnalyticsEngine):
        self._settings = settings
        self._api = api
        self._engine = engine
        self._task: asyncio.Task | None = None
        self._stopping = asyncio.Event()
        self.last_queue_depth = 0
        self.last_total = 0

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())
        log.info("Reconciler started (every %ds).", self._settings.reconcile_interval_seconds)

    async def stop(self) -> None:
        self._stopping.set()
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self) -> None:
        while not self._stopping.is_set():
            await self._tick_safe()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(
                    self._stopping.wait(),
                    timeout=self._settings.reconcile_interval_seconds,
                )

    async def _tick_safe(self) -> None:
        try:
            stats = await self._api.get_stats()
        except Exception as exc:  # noqa: BLE001 - Java API may be momentarily down
            log.debug("reconcile skipped: %s", exc)
            return
        depth = stats.queue_length or 0
        self.last_queue_depth = depth
        self.last_total = stats.total
        self._engine.set_queue_depth(depth)
        for status, count in stats.by_status.items():
            metrics.JOBS_BY_STATUS.labels(status=status).set(count)
