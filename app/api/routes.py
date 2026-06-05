"""FastAPI routes — this service's own HTTP surface.

Endpoints
---------
GET /                      service banner + links
GET /health               liveness + downstream (Redis/Kafka/Java API) readiness
GET /analytics/summary    full rolling analytics snapshot
GET /analytics/throughput throughput + failure rate only
GET /analytics/latency    latency percentiles only
GET /analytics/alerts     currently-firing anomaly alerts
GET /events/recent        last N raw job events seen on Kafka
GET /worker/status        worker pool counters
POST /worker/seed         convenience: create N demo jobs via the Java API
GET /metrics              Prometheus exposition format
"""
from __future__ import annotations

from fastapi import APIRouter, Query, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.models import AnalyticsSummary, WorkerOutcome, WorkerStatus
from app.state import AppState

router = APIRouter()


def _state(request: Request) -> AppState:
    return request.app.state.qfw


@router.get("/", tags=["meta"])
async def root() -> dict:
    return {
        "service": "queueforge-worker",
        "description": "Python Worker & Analytics Service for QueueForge",
        "endpoints": [
            "/health",
            "/analytics/summary",
            "/analytics/throughput",
            "/analytics/latency",
            "/analytics/alerts",
            "/events/recent",
            "/worker/status",
            "/worker/seed",
            "/metrics",
            "/docs",
        ],
    }


@router.get("/health", tags=["meta"])
async def health(request: Request) -> dict:
    st = _state(request)
    redis_ok = await st.queue.ping()
    java_ok = await st.api.health()
    kafka_ok = st.consumer.connected or not st.settings.analytics_enabled
    overall = redis_ok and java_ok and kafka_ok
    body = {
        "status": "UP" if overall else "DEGRADED",
        "components": {
            "redis": "UP" if redis_ok else "DOWN",
            "kafka_consumer": "UP" if st.consumer.connected else "DOWN",
            "queueforge_api": "UP" if java_ok else "DOWN",
            "worker": "UP" if st.settings.worker_enabled else "DISABLED",
        },
    }
    return body


@router.get("/analytics/summary", response_model=AnalyticsSummary, tags=["analytics"])
async def analytics_summary(request: Request) -> AnalyticsSummary:
    return _state(request).engine.summary()


@router.get("/analytics/throughput", tags=["analytics"])
async def analytics_throughput(request: Request) -> dict:
    engine = _state(request).engine
    completed, failed = engine.window_counts()
    return {
        "window_seconds": engine.window_seconds,
        "throughput_per_min": engine.throughput_per_min(),
        "completed_in_window": completed,
        "failed_in_window": failed,
        "failure_rate": engine.failure_rate(),
    }


@router.get("/analytics/latency", tags=["analytics"])
async def analytics_latency(request: Request) -> dict:
    engine = _state(request).engine
    return {
        "end_to_end": engine.end_to_end.stats(),
        "queue_wait": engine.queue_wait.stats(),
        "processing": engine.processing.stats(),
    }


@router.get("/analytics/alerts", tags=["analytics"])
async def analytics_alerts(request: Request) -> dict:
    alerts = _state(request).engine.active_alerts()
    return {"count": len(alerts), "alerts": alerts}


@router.get("/events/recent", tags=["analytics"])
async def events_recent(
    request: Request,
    limit: int = Query(default=50, ge=1, le=200),
) -> dict:
    events = list(_state(request).engine.recent_events)[:limit]
    return {"count": len(events), "events": events}


@router.get("/worker/status", response_model=WorkerStatus, tags=["worker"])
async def worker_status(request: Request) -> WorkerStatus:
    st = _state(request)
    w = st.worker
    return WorkerStatus(
        enabled=st.settings.worker_enabled,
        concurrency=st.settings.worker_concurrency,
        in_flight=w.in_flight,
        processed_total=w.processed_total,
        succeeded_total=w.succeeded_total,
        failed_total=w.failed_total,
        requeued_total=w.requeued_total,
        last_outcome=w.last_outcome,
    )


@router.post("/worker/seed", tags=["worker"])
async def worker_seed(
    request: Request,
    count: int = Query(default=10, ge=1, le=500),
    type: str = Query(default="EMAIL"),
    fail_ratio: float = Query(default=0.0, ge=0.0, le=1.0),
) -> dict:
    """Create ``count`` demo jobs via the Java API to drive the worker + analytics.

    ``fail_ratio`` of them get a payload containing 'fail' so they deterministically
    end up FAILED (handy for exercising the anomaly detector).
    """
    st = _state(request)
    created: list[int] = []
    n_fail = int(count * fail_ratio)
    for i in range(count):
        payload = '{"demo":true,"fail":true}' if i < n_fail else f'{{"demo":true,"i":{i}}}'
        job = await st.api.create_job(type, payload)
        created.append(job.id)
    return {"created": len(created), "ids": created, "deterministic_failures": n_fail}


@router.get("/metrics", tags=["meta"])
async def metrics_endpoint() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
