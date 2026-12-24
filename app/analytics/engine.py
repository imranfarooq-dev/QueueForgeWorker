"""Real-time analytics engine.

Consumes the same ``JobEvent`` stream the Java app publishes to Kafka and keeps
rolling, in-memory statistics:

* throughput (completions per minute) over a sliding window
* failure rate over the window
* end-to-end, queue-wait and processing latency percentiles, reconstructed by
  correlating CREATED -> PROCESSING -> terminal events per job id
* counts by type / status / action
* anomaly alerts when failure rate or queue depth cross configured thresholds

It holds no locks because it is only ever mutated from the single Kafka consumer
coroutine and read from FastAPI handlers on the same event loop.
"""
from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timezone

from app.config import Settings
from app.models import (
    ACTION_STATUS_CHANGED,
    TERMINAL_STATUSES,
    Alert,
    AnalyticsSummary,
    JobEvent,
    JobStatus,
    LatencyStats,
)
from app.observability import metrics
from app.observability.logging import get_logger

log = get_logger("qfw.analytics")

# How many recent latency samples to retain for percentile maths.
_LATENCY_SAMPLES = 2000
# How many recent raw events to retain for the /events/recent endpoint.
_RECENT_EVENTS = 200


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    rank = pct / 100.0 * (len(sorted_values) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = rank - lo
    return sorted_values[lo] * (1 - frac) + sorted_values[hi] * frac


class _LatencySeries:
    """A bounded set of latency samples that can report summary percentiles."""

    def __init__(self) -> None:
        self._samples: deque[float] = deque(maxlen=_LATENCY_SAMPLES)

    def add(self, seconds: float) -> None:
        self._samples.append(seconds)

    def stats(self) -> LatencyStats:
        if not self._samples:
            return LatencyStats()
        ordered = sorted(self._samples)
        return LatencyStats(
            count=len(ordered),
            avg_seconds=round(sum(ordered) / len(ordered), 4),
            p50_seconds=round(_percentile(ordered, 50), 4),
            p95_seconds=round(_percentile(ordered, 95), 4),
            p99_seconds=round(_percentile(ordered, 99), 4),
            max_seconds=round(ordered[-1], 4),
        )


class _JobTrace:
    """Tracks the timestamps of one job's lifecycle as events arrive."""

    __slots__ = ("created_at", "processing_at", "terminal_at", "terminal_status", "type")

    def __init__(self) -> None:
        self.created_at: datetime | None = None
        self.processing_at: datetime | None = None
        self.terminal_at: datetime | None = None
        self.type: str | None = None
        self.terminal_status: JobStatus | None = None


class AnalyticsEngine:
    def __init__(self, settings: Settings):
        self._settings = settings
        self._window = settings.analytics_window_seconds

        self.events_total = 0
        self._by_type: Counter[str] = Counter()
        self._by_status: Counter[str] = Counter()
        self._by_action: Counter[str] = Counter()

        # (timestamp, was_failure) for completed jobs — used for throughput + failure rate.
        self._completions: deque[tuple[float, bool]] = deque()

        self._traces: dict[int, _JobTrace] = {}
        self.end_to_end = _LatencySeries()
        self.processing = _LatencySeries()
        self.queue_wait = _LatencySeries()

        self.recent_events: deque[dict] = deque(maxlen=_RECENT_EVENTS)

        # latest reconciled queue depth (set by the reconciler), used for alerts.
        self.queue_depth = 0
        self._alerts: dict[str, Alert] = {}

    # ---- ingestion ----

    def ingest(self, event: JobEvent) -> None:
        self.events_total += 1
        self._by_type[event.type] += 1
        self._by_status[event.status.value] += 1
        self._by_action[event.action] += 1
        metrics.EVENTS_CONSUMED.labels(action=event.action, status=event.status.value).inc()

        self.recent_events.appendleft(
            {
                "jobId": event.job_id,
                "type": event.type,
                "status": event.status.value,
                "action": event.action,
                "timestamp": event.timestamp.isoformat(),
            }
        )

        self._update_trace(event)
        self._evaluate_alerts()

    def _update_trace(self, event: JobEvent) -> None:
        trace = self._traces.get(event.job_id)
        if trace is None:
            trace = _JobTrace()
            self._traces[event.job_id] = trace
        trace.type = event.type

        ts = event.timestamp
        if trace.created_at is None and event.status is JobStatus.QUEUED:
            trace.created_at = ts
        if event.action == ACTION_STATUS_CHANGED and event.status is JobStatus.PROCESSING:
            trace.processing_at = ts
        if event.status in TERMINAL_STATUSES:
            trace.terminal_at = ts
            trace.terminal_status = event.status
            self._finalise(event.job_id, trace)

    def _finalise(self, job_id: int, trace: _JobTrace) -> None:
        ts = trace.terminal_at
        assert ts is not None
        is_failure = trace.terminal_status is JobStatus.FAILED
        # Stamp the completion with OUR ingest time (wall clock), not the event's
        # embedded timestamp. The rolling throughput/failure-rate window is "the
        # last N seconds of real time as this consumer sees it", which must be
        # robust to clock skew between the Java producer and this process and to
        # consumer lag. Latency below still uses the embedded timestamps, where
        # the producer's clock cancels out of the deltas.
        self._completions.append((_now().timestamp(), is_failure))

        if trace.created_at:
            e2e = (ts - trace.created_at).total_seconds()
            if e2e >= 0:
                self.end_to_end.add(e2e)
                metrics.END_TO_END_LATENCY.observe(e2e)
        if trace.created_at and trace.processing_at:
            wait = (trace.processing_at - trace.created_at).total_seconds()
            if wait >= 0:
                self.queue_wait.add(wait)
        if trace.processing_at:
            proc = (ts - trace.processing_at).total_seconds()
            if proc >= 0:
                self.processing.add(proc)

        # Done with this job's trace.
        self._traces.pop(job_id, None)

    # ---- reconciliation hook ----

    def set_queue_depth(self, depth: int) -> None:
        self.queue_depth = depth
        metrics.QUEUE_DEPTH.set(depth)
        self._evaluate_alerts()

    # ---- windowed computations ----

    def _prune_window(self, now_ts: float) -> None:
        cutoff = now_ts - self._window
        while self._completions and self._completions[0][0] < cutoff:
            self._completions.popleft()

    def _window_counts(self) -> tuple[int, int]:
        now_ts = _now().timestamp()
        self._prune_window(now_ts)
        completed = len(self._completions)
        failed = sum(1 for _, is_fail in self._completions if is_fail)
        return completed, failed

    def window_counts(self) -> tuple[int, int]:
        """Public accessor: (completed, failed) within the rolling window."""
        return self._window_counts()

    @property
    def window_seconds(self) -> int:
        return self._window

    def throughput_per_min(self) -> float:
        completed, _ = self._window_counts()
        if self._window == 0:
            return 0.0
        return round(completed * 60.0 / self._window, 2)

    def failure_rate(self) -> float:
        completed, failed = self._window_counts()
        if completed == 0:
            return 0.0
        return round(failed / completed, 4)

    # ---- anomaly detection ----

    def _evaluate_alerts(self) -> None:
        completed, _ = self._window_counts()
        fr = self.failure_rate()
        # Only judge failure rate once we have a meaningful sample.
        if completed >= 5 and fr > self._settings.alert_failure_rate:
            self._raise_alert(
                "high_failure_rate",
                f"Failure rate {fr:.0%} over last {self._window}s exceeds "
                f"{self._settings.alert_failure_rate:.0%}",
                value=fr,
                threshold=self._settings.alert_failure_rate,
            )
        else:
            self._clear_alert("high_failure_rate")

        if self.queue_depth > self._settings.alert_queue_depth:
            self._raise_alert(
                "queue_backlog",
                f"Queue depth {self.queue_depth} exceeds {self._settings.alert_queue_depth}",
                value=float(self.queue_depth),
                threshold=float(self._settings.alert_queue_depth),
            )
        else:
            self._clear_alert("queue_backlog")

    def _raise_alert(self, kind: str, message: str, value: float, threshold: float) -> None:
        existing = self._alerts.get(kind)
        since = existing.since if existing else _now()
        self._alerts[kind] = Alert(
            kind=kind, message=message, value=value, threshold=threshold, since=since
        )
        metrics.ACTIVE_ALERTS.labels(kind=kind).set(1)
        if existing is None:
            log.warning("ALERT raised [%s]: %s", kind, message)

    def _clear_alert(self, kind: str) -> None:
        if kind in self._alerts:
            log.info("ALERT cleared [%s]", kind)
            del self._alerts[kind]
        metrics.ACTIVE_ALERTS.labels(kind=kind).set(0)

    def active_alerts(self) -> list[Alert]:
        return list(self._alerts.values())

    # ---- summary ----

    def summary(self) -> AnalyticsSummary:
        completed, failed = self._window_counts()
        return AnalyticsSummary(
            window_seconds=self._window,
            events_total=self.events_total,
            throughput_per_min=self.throughput_per_min(),
            completed_in_window=completed,
            failed_in_window=failed,
            failure_rate=self.failure_rate(),
            end_to_end_latency=self.end_to_end.stats(),
            processing_latency=self.processing.stats(),
            queue_wait_latency=self.queue_wait.stats(),
            by_type=dict(self._by_type),
            by_status=dict(self._by_status),
            by_action=dict(self._by_action),
            active_alerts=self.active_alerts(),
        )
