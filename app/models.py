"""Pydantic models shared across the service.

The ``JobEvent`` / ``JobResponse`` / ``JobStats`` models mirror the JSON
contracts emitted by the Java service so the two halves stay in lock-step:

  * ``JobEvent``    <- Kafka topic ``queueforge.jobs.events`` (JobEventPublisher)
  * ``JobResponse`` <- GET /jobs/{id}            (JobController#getById)
  * ``JobStats``    <- GET /jobs/stats           (JobController#stats)
"""
from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


class JobStatus(str, Enum):
    """Mirror of com.queueforge.job.JobStatus."""

    QUEUED = "QUEUED"
    PROCESSING = "PROCESSING"
    DONE = "DONE"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


# Actions emitted by the Java JobEventPublisher.publish(job, action)
ACTION_CREATED = "CREATED"
ACTION_STATUS_CHANGED = "STATUS_CHANGED"
ACTION_CANCELLED = "CANCELLED"
ACTION_RETRY = "RETRY"

TERMINAL_STATUSES = {JobStatus.DONE, JobStatus.FAILED, JobStatus.CANCELLED}


class JobEvent(BaseModel):
    """One message from the Kafka job-events topic."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    job_id: int = Field(alias="jobId")
    type: str
    status: JobStatus
    action: str
    timestamp: datetime


class JobResponse(BaseModel):
    """A single job as returned by the Java REST API."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    id: int
    type: str
    status: JobStatus
    payload: str | None = None
    retry_count: int = Field(default=0, alias="retryCount")
    created_at: datetime | None = Field(default=None, alias="createdAt")
    updated_at: datetime | None = Field(default=None, alias="updatedAt")


class JobStats(BaseModel):
    """Aggregate stats from GET /jobs/stats."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore")

    total: int = 0
    by_status: dict[str, int] = Field(default_factory=dict, alias="byStatus")
    by_type: dict[str, int] = Field(default_factory=dict, alias="byType")
    queue_length: int | None = Field(default=None, alias="queueLength")


class WorkerOutcome(BaseModel):
    """Result of processing one job in the worker."""

    job_id: int
    type: str
    final_status: JobStatus
    processing_seconds: float
    error: str | None = None


# ----- API response models (this service's own surface) -----


class LatencyStats(BaseModel):
    count: int = 0
    avg_seconds: float = 0.0
    p50_seconds: float = 0.0
    p95_seconds: float = 0.0
    p99_seconds: float = 0.0
    max_seconds: float = 0.0


class Alert(BaseModel):
    kind: str
    message: str
    value: float
    threshold: float
    since: datetime


class AnalyticsSummary(BaseModel):
    window_seconds: int
    events_total: int
    throughput_per_min: float
    completed_in_window: int
    failed_in_window: int
    failure_rate: float
    end_to_end_latency: LatencyStats
    processing_latency: LatencyStats
    queue_wait_latency: LatencyStats
    by_type: dict[str, int]
    by_status: dict[str, int]
    by_action: dict[str, int]
    active_alerts: list[Alert]


class WorkerStatus(BaseModel):
    enabled: bool
    concurrency: int
    in_flight: int
    processed_total: int
    succeeded_total: int
    failed_total: int
    requeued_total: int
    last_outcome: WorkerOutcome | None = None
