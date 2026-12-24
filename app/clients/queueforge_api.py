"""Async HTTP client for the QueueForge Java REST API.

This is the Python -> Java direction of the integration. Every method maps to
an endpoint exposed by JobController / AdminController in the Spring Boot app.
"""
from __future__ import annotations

import httpx
from typing_extensions import Self

from app.config import Settings
from app.models import JobResponse, JobStats, JobStatus
from app.observability.logging import get_logger

log = get_logger("qfw.api")


class QueueForgeAPIError(RuntimeError):
    """Raised when the Java API returns a non-2xx response."""

    def __init__(self, status_code: int, detail: str):
        self.status_code = status_code
        self.detail = detail
        super().__init__(f"QueueForge API {status_code}: {detail}")


class QueueForgeClient:
    """Thin async wrapper around the Java REST API using a shared httpx client."""

    def __init__(self, settings: Settings, client: httpx.AsyncClient | None = None):
        self._settings = settings
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            base_url=settings.api_base_url,
            timeout=settings.api_timeout_seconds,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *exc) -> None:
        await self.aclose()

    # ---- reads ----

    async def get_job(self, job_id: int) -> JobResponse:
        resp = await self._client.get(f"/jobs/{job_id}")
        self._raise_for_status(resp)
        return JobResponse.model_validate(resp.json())

    async def get_stats(self) -> JobStats:
        resp = await self._client.get("/jobs/stats")
        self._raise_for_status(resp)
        return JobStats.model_validate(resp.json())

    async def health(self) -> bool:
        """True when the Java actuator health endpoint reports UP."""
        try:
            resp = await self._client.get("/actuator/health")
            return resp.status_code == 200 and resp.json().get("status") == "UP"
        except (httpx.HTTPError, ValueError):
            return False

    # ---- writes ----

    async def update_status(self, job_id: int, status: JobStatus) -> JobResponse:
        """PATCH /jobs/{id}/status — drives the job lifecycle from Python."""
        resp = await self._client.patch(
            f"/jobs/{job_id}/status",
            json={"status": status.value},
        )
        self._raise_for_status(resp)
        return JobResponse.model_validate(resp.json())

    async def create_job(self, type_: str, payload: str | None = None) -> JobResponse:
        """POST /jobs — used by the seed script and tests."""
        body: dict[str, str] = {"type": type_}
        if payload is not None:
            body["payload"] = payload
        resp = await self._client.post("/jobs", json=body)
        self._raise_for_status(resp)
        return JobResponse.model_validate(resp.json())

    @staticmethod
    def _raise_for_status(resp: httpx.Response) -> None:
        if resp.is_success:
            return
        detail = resp.text
        try:
            detail = resp.json().get("message", detail)
        except ValueError:
            pass
        raise QueueForgeAPIError(resp.status_code, detail)
