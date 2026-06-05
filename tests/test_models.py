"""The Python models must parse the exact JSON the Java service emits."""
from __future__ import annotations

from app.models import JobEvent, JobResponse, JobStats, JobStatus


def test_job_event_parses_java_kafka_payload():
    # Exactly what com.queueforge.job.event.JobEvent serializes to.
    raw = {
        "jobId": 42,
        "type": "EMAIL",
        "status": "PROCESSING",
        "action": "STATUS_CHANGED",
        "timestamp": "2026-06-05T15:30:00.123456789Z",
    }
    event = JobEvent.model_validate(raw)
    assert event.job_id == 42
    assert event.type == "EMAIL"
    assert event.status is JobStatus.PROCESSING
    assert event.action == "STATUS_CHANGED"


def test_job_response_parses_java_rest_payload():
    raw = {
        "id": 7,
        "type": "REPORT",
        "status": "DONE",
        "payload": '{"k":"v"}',
        "retryCount": 2,
        "createdAt": "2026-06-05T20:02:55.421436",
        "updatedAt": "2026-06-05T20:03:55.421436",
    }
    job = JobResponse.model_validate(raw)
    assert job.id == 7
    assert job.status is JobStatus.DONE
    assert job.retry_count == 2
    assert job.payload == '{"k":"v"}'


def test_job_stats_parses_java_rest_payload():
    raw = {
        "total": 100,
        "byStatus": {"QUEUED": 10, "DONE": 80, "FAILED": 10},
        "byType": {"EMAIL": 60, "REPORT": 40},
        "queueLength": 5,
    }
    stats = JobStats.model_validate(raw)
    assert stats.total == 100
    assert stats.by_status["DONE"] == 80
    assert stats.queue_length == 5
