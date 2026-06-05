"""Holds the long-lived components wired up at startup.

A single :class:`AppState` instance is attached to ``app.state.qfw`` so FastAPI
route handlers can reach the worker pool, analytics engine, consumer and clients
without module-level globals.
"""
from __future__ import annotations

from dataclasses import dataclass

from app.analytics.engine import AnalyticsEngine
from app.analytics.reconciler import Reconciler
from app.clients.queueforge_api import QueueForgeClient
from app.clients.redis_client import JobQueue
from app.config import Settings
from app.streaming.consumer import EventConsumer
from app.worker.processor import WorkerPool


@dataclass
class AppState:
    settings: Settings
    api: QueueForgeClient
    queue: JobQueue
    engine: AnalyticsEngine
    consumer: EventConsumer
    reconciler: Reconciler
    worker: WorkerPool
