"""Analytics engine: latency reconstruction, throughput, failure rate, alerts."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.analytics.engine import AnalyticsEngine
from app.models import (
    ACTION_CREATED,
    ACTION_STATUS_CHANGED,
    JobEvent,
    JobStatus,
)


def _evt(job_id, status, action, ts):
    return JobEvent(jobId=job_id, type="EMAIL", status=status, action=action, timestamp=ts)


def _lifecycle(engine, job_id, t0, wait_s, proc_s, final=JobStatus.DONE):
    """Feed a full QUEUED -> PROCESSING -> terminal lifecycle for one job."""
    engine.ingest(_evt(job_id, JobStatus.QUEUED, ACTION_CREATED, t0))
    engine.ingest(_evt(job_id, JobStatus.PROCESSING, ACTION_STATUS_CHANGED, t0 + timedelta(seconds=wait_s)))
    engine.ingest(_evt(job_id, final, ACTION_STATUS_CHANGED, t0 + timedelta(seconds=wait_s + proc_s)))


def test_latency_reconstruction(settings):
    engine = AnalyticsEngine(settings)
    t0 = datetime(2026, 6, 5, 12, 0, 0, tzinfo=timezone.utc)
    _lifecycle(engine, 1, t0, wait_s=2.0, proc_s=3.0)

    e2e = engine.end_to_end.stats()
    qw = engine.queue_wait.stats()
    proc = engine.processing.stats()

    assert e2e.count == 1
    assert e2e.avg_seconds == 5.0
    assert qw.avg_seconds == 2.0
    assert proc.avg_seconds == 3.0


def test_throughput_and_failure_rate(settings):
    engine = AnalyticsEngine(settings)
    now = datetime.now(timezone.utc)
    # 8 done, 2 failed, all within the window.
    for i in range(8):
        _lifecycle(engine, i, now, 0.1, 0.1, final=JobStatus.DONE)
    for i in range(8, 10):
        _lifecycle(engine, i, now, 0.1, 0.1, final=JobStatus.FAILED)

    completed, failed = engine.window_counts()
    assert completed == 10
    assert failed == 2
    assert engine.failure_rate() == 0.2
    assert engine.throughput_per_min() == round(10 * 60 / settings.analytics_window_seconds, 2)


def test_throughput_robust_to_clock_skew(settings):
    """Even if the producer's embedded timestamps are an hour stale, completions
    ingested now must count in the rolling window (we stamp by ingest time)."""
    engine = AnalyticsEngine(settings)
    stale = datetime.now(timezone.utc) - timedelta(hours=1)
    for i in range(5):
        _lifecycle(engine, i, stale, 0.1, 0.1, final=JobStatus.DONE)

    completed, _ = engine.window_counts()
    assert completed == 5  # would be 0 if we used the embedded (stale) timestamps
    assert engine.throughput_per_min() > 0
    # Latency still reconstructed correctly from the embedded deltas.
    assert engine.end_to_end.stats().avg_seconds == 0.2


def test_by_action_and_type_counts(settings):
    engine = AnalyticsEngine(settings)
    now = datetime.now(timezone.utc)
    _lifecycle(engine, 1, now, 0.1, 0.1)
    summary = engine.summary()
    assert summary.events_total == 3
    assert summary.by_status["DONE"] == 1
    assert summary.by_action[ACTION_STATUS_CHANGED] == 2  # PROCESSING + DONE
    assert summary.by_type["EMAIL"] == 3


def test_high_failure_rate_alert(settings):
    engine = AnalyticsEngine(settings)
    now = datetime.now(timezone.utc)
    # 6 jobs, all failed -> failure rate 1.0 > 0.4 threshold, and >= 5 sample.
    for i in range(6):
        _lifecycle(engine, i, now, 0.1, 0.1, final=JobStatus.FAILED)
    alerts = {a.kind for a in engine.active_alerts()}
    assert "high_failure_rate" in alerts


def test_queue_backlog_alert_and_clear(settings):
    engine = AnalyticsEngine(settings)
    engine.set_queue_depth(settings.alert_queue_depth + 1)
    assert any(a.kind == "queue_backlog" for a in engine.active_alerts())
    engine.set_queue_depth(0)
    assert not any(a.kind == "queue_backlog" for a in engine.active_alerts())
