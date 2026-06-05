"""The QueueForge Python Worker.

This is the "Worker Service (Step 3)" the Java README promises: it consumes job
IDs from the Redis queue that the Java producer fills, simulates processing, and
flips each job's status through the Java REST API:

    QUEUED  --(claim)-->  PROCESSING  --(work)-->  DONE | FAILED

Because every status change PATCHed into the Java app re-publishes a Kafka event,
the analytics half of this very service then observes the work it just did — a
fully closed loop across both languages.

Design notes
------------
* A small pool of ``concurrency`` coroutines each run an independent BRPOP loop,
  so several jobs process in parallel without threads.
* Processing time and failures are *simulated* (this is a demo worker) but driven
  by real config knobs, so you can dial up load/failures to exercise the
  analytics + anomaly detection.
* Transient infrastructure errors (Java API down) requeue the job instead of
  dropping it; deterministic "business" failures mark the job FAILED.
"""
from __future__ import annotations

import asyncio
import contextlib
import hashlib
import random
import time

from app.clients.queueforge_api import QueueForgeAPIError, QueueForgeClient
from app.clients.redis_client import JobQueue
from app.config import Settings
from app.models import JobStatus, WorkerOutcome
from app.observability import metrics
from app.observability.logging import get_logger

log = get_logger("qfw.worker")


class WorkerPool:
    """Manages ``concurrency`` BRPOP loops draining the shared Redis queue."""

    def __init__(self, settings: Settings, queue: JobQueue, api: QueueForgeClient):
        self._settings = settings
        self._queue = queue
        self._api = api
        self._tasks: list[asyncio.Task] = []
        self._stopping = asyncio.Event()

        # observable counters (also surfaced via /worker/status)
        self.in_flight = 0
        self.processed_total = 0
        self.succeeded_total = 0
        self.failed_total = 0
        self.requeued_total = 0
        self.last_outcome: WorkerOutcome | None = None

    # ---- lifecycle ----

    def start(self) -> None:
        if not self._settings.worker_enabled:
            log.info("Worker disabled (QFW_WORKER_ENABLED=false) — not starting loops.")
            return
        n = self._settings.worker_concurrency
        self._tasks = [asyncio.create_task(self._run_loop(i)) for i in range(n)]
        log.info("Worker started with %d concurrent loop(s) on key '%s'.", n, self._settings.queue_key)

    async def stop(self) -> None:
        self._stopping.set()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await task
        self._tasks.clear()

    # ---- main loop ----

    async def _run_loop(self, loop_id: int) -> None:
        log.debug("worker loop %d up", loop_id)
        while not self._stopping.is_set():
            try:
                job_id = await self._queue.pop(self._settings.worker_poll_timeout_seconds)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - keep the loop alive on Redis blips
                log.warning("loop %d: queue pop failed: %s; backing off", loop_id, exc)
                await asyncio.sleep(1.0)
                continue

            if job_id is None:
                continue  # BRPOP timed out — just loop again
            await self._handle(job_id)

    async def _handle(self, raw_job_id: str) -> None:
        try:
            job_id = int(raw_job_id)
        except ValueError:
            log.warning("Discarding non-numeric queue entry: %r", raw_job_id)
            return

        self.in_flight += 1
        metrics.WORKER_IN_FLIGHT.inc()
        started = time.perf_counter()
        job_type = "unknown"
        try:
            # 1) Look up the job so we know its type/payload.
            job = await self._api.get_job(job_id)
            job_type = job.type

            # Skip jobs that are no longer claimable (already cancelled/done elsewhere).
            if job.status not in (JobStatus.QUEUED, JobStatus.PROCESSING):
                log.info("Job %d is %s — skipping.", job_id, job.status.value)
                return

            # 2) Claim it.
            await self._api.update_status(job_id, JobStatus.PROCESSING)

            # 3) Do the (simulated) work.
            await self._do_work(job.type, job.payload)

            # 4) Decide the outcome and report it.
            final = self._decide_outcome(job_id, job.payload)
            await self._api.update_status(job_id, final)

            elapsed = time.perf_counter() - started
            self._record_success(job_id, job_type, final, elapsed)

        except QueueForgeAPIError as exc:
            # The Java side rejected us (e.g. job vanished). Don't requeue 4xx.
            if 400 <= exc.status_code < 500:
                log.warning("Job %d rejected by API (%s) — dropping.", job_id, exc.status_code)
                self.failed_total += 1
            else:
                await self._requeue(raw_job_id, reason=f"API {exc.status_code}")
        except Exception as exc:  # noqa: BLE001 - infra error -> don't lose the job
            await self._requeue(raw_job_id, reason=str(exc))
        finally:
            self.in_flight -= 1
            metrics.WORKER_IN_FLIGHT.dec()

    # ---- helpers ----

    async def _do_work(self, job_type: str, payload: str | None) -> None:
        """Simulate processing time. Different types take different amounts of time."""
        base = self._settings.worker_base_processing_seconds
        # Vary by type deterministically + a little jitter, so latency stats look real.
        type_factor = 1.0 + (self._stable_unit(job_type) * 1.5)
        jitter = random.uniform(0.7, 1.3)
        await asyncio.sleep(base * type_factor * jitter)

    def _decide_outcome(self, job_id: int, payload: str | None) -> JobStatus:
        """Randomly fail a configurable fraction of jobs to exercise the FAILED path.

        A payload containing the literal token ``"fail"`` always fails — handy for
        deterministic demos/tests.
        """
        if payload and "fail" in payload.lower():
            return JobStatus.FAILED
        if random.random() < self._settings.worker_failure_rate:
            return JobStatus.FAILED
        return JobStatus.DONE

    async def _requeue(self, raw_job_id: str, reason: str) -> None:
        log.warning("Requeueing job %s after transient error: %s", raw_job_id, reason)
        with contextlib.suppress(Exception):
            await self._queue.requeue(raw_job_id)
        self.requeued_total += 1
        metrics.JOBS_REQUEUED.inc()

    def _record_success(self, job_id: int, job_type: str, final: JobStatus, elapsed: float) -> None:
        self.processed_total += 1
        if final is JobStatus.DONE:
            self.succeeded_total += 1
        else:
            self.failed_total += 1
        result_label = final.value.lower()
        metrics.JOBS_PROCESSED.labels(type=job_type, result=result_label).inc()
        metrics.PROCESSING_SECONDS.labels(type=job_type).observe(elapsed)
        self.last_outcome = WorkerOutcome(
            job_id=job_id,
            type=job_type,
            final_status=final,
            processing_seconds=round(elapsed, 4),
        )
        log.info("Job %d (%s) -> %s in %.2fs", job_id, job_type, final.value, elapsed)

    @staticmethod
    def _stable_unit(text: str) -> float:
        """Deterministic value in [0, 1) derived from a string (stable across runs)."""
        digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
        return (int(digest[:8], 16) % 1000) / 1000.0
