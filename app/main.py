"""Application entrypoint.

Wires every component together inside a FastAPI lifespan:

    startup  -> build clients + engine, start Kafka consumer, reconciler, worker
    shutdown -> stop background loops, close clients

Run with:  uvicorn app.main:app --host 0.0.0.0 --port 9000
or simply:  python -m app.main
"""
from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator

from fastapi import FastAPI

from app.analytics.engine import AnalyticsEngine
from app.analytics.reconciler import Reconciler
from app.api.routes import router
from app.clients.queueforge_api import QueueForgeClient
from app.clients.redis_client import JobQueue
from app.config import get_settings
from app.observability.logging import configure_logging, get_logger
from app.state import AppState
from app.streaming.consumer import EventConsumer
from app.worker.processor import WorkerPool

log = get_logger("qfw.main")


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    log.info("Starting queueforge-worker | API=%s | Redis=%s | Kafka=%s",
             settings.api_base_url, settings.redis_url, settings.kafka_bootstrap_servers)

    api = QueueForgeClient(settings)
    queue = JobQueue(settings)
    engine = AnalyticsEngine(settings)
    consumer = EventConsumer(settings, engine)
    reconciler = Reconciler(settings, api, engine)
    worker = WorkerPool(settings, queue, api)

    app.state.qfw = AppState(
        settings=settings,
        api=api,
        queue=queue,
        engine=engine,
        consumer=consumer,
        reconciler=reconciler,
        worker=worker,
    )

    # Start background loops.
    consumer.start()
    reconciler.start()
    worker.start()
    log.info("queueforge-worker is ready on :%d", settings.port)

    try:
        yield
    finally:
        log.info("Shutting down queueforge-worker...")
        await worker.stop()
        await reconciler.stop()
        await consumer.stop()
        await queue.aclose()
        await api.aclose()
        log.info("Shutdown complete.")


def create_app() -> FastAPI:
    app = FastAPI(
        title="QueueForge Python Worker & Analytics Service",
        version="0.1.0",
        summary="Processes jobs from Redis and computes real-time analytics from the Kafka event stream.",
        lifespan=lifespan,
    )
    app.include_router(router)
    return app


app = create_app()


def main() -> None:
    import uvicorn

    settings = get_settings()
    uvicorn.run(
        "app.main:app",
        host=settings.host,
        port=settings.port,
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    main()
