"""Kafka consumer for the QueueForge job-events topic.

This is the Java -> Python direction: the Spring ``JobEventPublisher`` produces
JSON ``JobEvent`` messages to ``queueforge.jobs.events`` and this consumer feeds
each one into the :class:`AnalyticsEngine`.

The consumer is deliberately resilient: if Kafka is not reachable at startup it
retries with backoff instead of crashing the whole service, so the worker half
can keep running even when the broker is down.
"""
from __future__ import annotations

import asyncio
import contextlib
import json

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaConnectionError

from app.analytics.engine import AnalyticsEngine
from app.config import Settings
from app.models import JobEvent
from app.observability.logging import get_logger

log = get_logger("qfw.kafka")


class EventConsumer:
    def __init__(self, settings: Settings, engine: AnalyticsEngine):
        self._settings = settings
        self._engine = engine
        self._task: asyncio.Task | None = None
        self._stopping = asyncio.Event()
        self.connected = False
        self.messages_consumed = 0
        self.deserialize_errors = 0

    def start(self) -> None:
        if not self._settings.analytics_enabled:
            log.info("Analytics disabled (QFW_ANALYTICS_ENABLED=false) — Kafka consumer not started.")
            return
        self._task = asyncio.create_task(self._run())
        log.info(
            "Kafka consumer scheduled (topic=%s, bootstrap=%s).",
            self._settings.kafka_topic,
            self._settings.kafka_bootstrap_servers,
        )

    async def stop(self) -> None:
        self._stopping.set()
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None

    async def _run(self) -> None:
        backoff = 1.0
        while not self._stopping.is_set():
            consumer = AIOKafkaConsumer(
                self._settings.kafka_topic,
                bootstrap_servers=self._settings.kafka_bootstrap_servers,
                group_id=self._settings.kafka_group_id,
                enable_auto_commit=True,
                auto_offset_reset="latest",
            )
            try:
                await consumer.start()
            except (KafkaConnectionError, OSError) as exc:
                log.warning("Kafka not reachable (%s) — retrying in %.0fs", exc, backoff)
                with contextlib.suppress(Exception):
                    await consumer.stop()
                await self._sleep(backoff)
                backoff = min(backoff * 2, 30.0)
                continue

            self.connected = True
            backoff = 1.0
            log.info("Kafka consumer connected; streaming events.")
            try:
                async for message in consumer:
                    self._handle(message.value)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconnect on any stream error
                log.warning("Kafka stream error: %s — reconnecting", exc)
            finally:
                self.connected = False
                with contextlib.suppress(Exception):
                    await consumer.stop()

    def _handle(self, raw: bytes | None) -> None:
        if raw is None:
            return
        try:
            data = json.loads(raw.decode("utf-8"))
            event = JobEvent.model_validate(data)
        except Exception as exc:  # noqa: BLE001 - one bad message must not stop the stream
            self.deserialize_errors += 1
            log.warning("Skipping malformed event: %s", exc)
            return
        self.messages_consumed += 1
        self._engine.ingest(event)

    async def _sleep(self, seconds: float) -> None:
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self._stopping.wait(), timeout=seconds)
