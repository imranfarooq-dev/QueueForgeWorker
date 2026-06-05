"""Worker pool: drains the Redis queue and drives the job lifecycle via the API."""
from __future__ import annotations

import asyncio

import fakeredis.aioredis
import pytest

from app.clients.redis_client import JobQueue
from app.models import JobResponse, JobStatus
from app.worker.processor import WorkerPool


class FakeAPI:
    """Stand-in for QueueForgeClient that records the lifecycle transitions."""

    def __init__(self):
        self.jobs: dict[int, JobResponse] = {}
        self.transitions: list[tuple[int, JobStatus]] = []

    def seed(self, job_id: int, type_: str = "EMAIL", payload: str | None = None):
        self.jobs[job_id] = JobResponse(
            id=job_id, type=type_, status=JobStatus.QUEUED, payload=payload, retryCount=0
        )

    async def get_job(self, job_id: int) -> JobResponse:
        return self.jobs[job_id]

    async def update_status(self, job_id: int, status: JobStatus) -> JobResponse:
        self.transitions.append((job_id, status))
        job = self.jobs[job_id]
        updated = job.model_copy(update={"status": status})
        self.jobs[job_id] = updated
        return updated


async def _make_queue(settings, ids):
    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    queue = JobQueue(settings, client=client)
    for job_id in ids:
        # Java LEFT-pushes; mirror that so FIFO ordering is exercised.
        await client.lpush(settings.queue_key, str(job_id))
    return queue


async def _wait_for(predicate, timeout=5.0):
    loop = asyncio.get_event_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return False


async def test_worker_processes_jobs_to_done(settings):
    api = FakeAPI()
    for i in (1, 2, 3):
        api.seed(i)
    queue = await _make_queue(settings, [1, 2, 3])
    worker = WorkerPool(settings, queue, api)

    worker.start()
    ok = await _wait_for(lambda: worker.processed_total == 3)
    await worker.stop()
    await queue.aclose()

    assert ok, f"only processed {worker.processed_total}/3"
    assert worker.succeeded_total == 3
    assert worker.failed_total == 0
    # Each job should have gone PROCESSING then DONE.
    for job_id in (1, 2, 3):
        seq = [s for (j, s) in api.transitions if j == job_id]
        assert seq == [JobStatus.PROCESSING, JobStatus.DONE]


async def test_worker_marks_failure_for_fail_payload(settings):
    api = FakeAPI()
    api.seed(99, payload='{"fail":true}')
    queue = await _make_queue(settings, [99])
    worker = WorkerPool(settings, queue, api)

    worker.start()
    ok = await _wait_for(lambda: worker.processed_total == 1)
    await worker.stop()
    await queue.aclose()

    assert ok
    assert worker.failed_total == 1
    assert api.jobs[99].status is JobStatus.FAILED


async def test_worker_skips_non_numeric_entry(settings):
    api = FakeAPI()
    queue = await _make_queue(settings, ["not-a-number"])
    worker = WorkerPool(settings, queue, api)

    worker.start()
    # Give it a moment; nothing should be processed.
    await asyncio.sleep(0.3)
    await worker.stop()
    await queue.aclose()

    assert worker.processed_total == 0
    assert api.transitions == []
