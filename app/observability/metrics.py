"""Prometheus metrics.

A single default registry is exposed at ``GET /metrics`` (see app/api/routes.py).
These instruments are updated from the worker, the Kafka consumer, and the
reconciler so a Prometheus/Grafana stack can scrape the whole Python service.
"""
from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

# ---- Worker ----
JOBS_PROCESSED = Counter(
    "queueforge_worker_jobs_processed_total",
    "Jobs processed by the Python worker, partitioned by type and result.",
    labelnames=("type", "result"),
)
JOBS_REQUEUED = Counter(
    "queueforge_worker_jobs_requeued_total",
    "Jobs pushed back onto the Redis queue after a transient failure.",
)
PROCESSING_SECONDS = Histogram(
    "queueforge_worker_processing_seconds",
    "Wall-clock time the worker spent processing a job.",
    labelnames=("type",),
    buckets=(0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0),
)
WORKER_IN_FLIGHT = Gauge(
    "queueforge_worker_in_flight",
    "Number of jobs the worker is currently processing.",
)

# ---- Kafka analytics ----
EVENTS_CONSUMED = Counter(
    "queueforge_events_consumed_total",
    "Job lifecycle events consumed from Kafka, by action and status.",
    labelnames=("action", "status"),
)
END_TO_END_LATENCY = Histogram(
    "queueforge_job_end_to_end_latency_seconds",
    "Time from job creation to a terminal status, observed from the event stream.",
    buckets=(0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0),
)

# ---- Reconciliation (polled from GET /jobs/stats) ----
QUEUE_DEPTH = Gauge(
    "queueforge_queue_depth",
    "Current depth of the Redis job queue (reconciled from the Java API).",
)
JOBS_BY_STATUS = Gauge(
    "queueforge_jobs_by_status",
    "Total jobs grouped by status (reconciled from the Java API).",
    labelnames=("status",),
)

# ---- Anomaly detection ----
ACTIVE_ALERTS = Gauge(
    "queueforge_active_alerts",
    "Number of currently-firing anomaly alerts, by kind.",
    labelnames=("kind",),
)
