"""Async Redis client for the shared job queue.

The Java ``JobQueueService`` LEFT-pushes job IDs onto the list ``queueforge:jobs``.
To consume them FIFO we RIGHT-pop (BRPOP), so the oldest enqueued job is taken
first. This is the Redis side of the Python -> Java integration: Python drains a
queue that Java fills.
"""
from __future__ import annotations

import redis.asyncio as aioredis

from app.config import Settings
from app.observability.logging import get_logger

log = get_logger("qfw.redis")


class JobQueue:
    """Blocking FIFO consumer over the Redis list the Java app writes to."""

    def __init__(self, settings: Settings, client: aioredis.Redis | None = None):
        self._settings = settings
        self._key = settings.queue_key
        self._redis = client or aioredis.from_url(
            settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
        )

    async def aclose(self) -> None:
        await self._redis.aclose()

    async def ping(self) -> bool:
        try:
            return bool(await self._redis.ping())
        except Exception as exc:  # noqa: BLE001 - surface any connection error as down
            log.warning("Redis ping failed: %s", exc)
            return False

    async def depth(self) -> int:
        return int(await self._redis.llen(self._key))

    async def pop(self, timeout: int) -> str | None:
        """Block up to ``timeout`` seconds for the next job ID. None on timeout.

        Java uses LEFT-push, so we RIGHT-pop to preserve FIFO ordering.
        """
        result = await self._redis.brpop(self._key, timeout=timeout)
        if result is None:
            return None
        # brpop returns (key, value)
        _key, value = result
        return value

    async def requeue(self, job_id: str) -> None:
        """Return a job to the tail of the queue so it is retried last (LEFT-push,
        matching the producer, keeps it behind newer work)."""
        await self._redis.lpush(self._key, job_id)
