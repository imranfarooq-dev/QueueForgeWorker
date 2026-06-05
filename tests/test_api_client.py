"""The Java REST client must speak the exact contract JobController exposes."""
from __future__ import annotations

import httpx
import pytest
import respx

from app.clients.queueforge_api import QueueForgeAPIError, QueueForgeClient
from app.config import Settings
from app.models import JobStatus


@pytest.fixture
def settings() -> Settings:
    return Settings(api_base_url="http://java-test:8080")


@respx.mock
async def test_get_job(settings):
    respx.get("http://java-test:8080/jobs/5").mock(
        return_value=httpx.Response(
            200,
            json={"id": 5, "type": "EMAIL", "status": "QUEUED", "retryCount": 0},
        )
    )
    async with QueueForgeClient(settings) as api:
        job = await api.get_job(5)
    assert job.id == 5
    assert job.status is JobStatus.QUEUED


@respx.mock
async def test_update_status_sends_enum_value(settings):
    route = respx.patch("http://java-test:8080/jobs/5/status").mock(
        return_value=httpx.Response(
            200, json={"id": 5, "type": "EMAIL", "status": "DONE", "retryCount": 0}
        )
    )
    async with QueueForgeClient(settings) as api:
        job = await api.update_status(5, JobStatus.DONE)
    assert route.called
    assert route.calls.last.request.content == b'{"status":"DONE"}'
    assert job.status is JobStatus.DONE


@respx.mock
async def test_error_response_raises(settings):
    respx.get("http://java-test:8080/jobs/999").mock(
        return_value=httpx.Response(404, json={"message": "Job not found: 999"})
    )
    async with QueueForgeClient(settings) as api:
        with pytest.raises(QueueForgeAPIError) as exc:
            await api.get_job(999)
    assert exc.value.status_code == 404
    assert "not found" in exc.value.detail.lower()


@respx.mock
async def test_health(settings):
    respx.get("http://java-test:8080/actuator/health").mock(
        return_value=httpx.Response(200, json={"status": "UP"})
    )
    async with QueueForgeClient(settings) as api:
        assert await api.health() is True
