"""Seed demo jobs into QueueForge via the Java REST API.

Usage:
    python -m scripts.seed_jobs --count 50 --types EMAIL,REPORT,IMAGE --fail-ratio 0.2

Each created job is LEFT-pushed onto the Redis queue by the Java app, so the
Python worker will pick them up and the analytics stream will light up.
"""
from __future__ import annotations

import argparse
import asyncio
import random

from app.clients.queueforge_api import QueueForgeClient
from app.config import get_settings


async def seed(count: int, types: list[str], fail_ratio: float) -> None:
    settings = get_settings()
    async with QueueForgeClient(settings) as api:
        if not await api.health():
            print(f"!! Java API at {settings.api_base_url} is not healthy — is it running?")
            return
        created = 0
        for i in range(count):
            job_type = random.choice(types)
            fail = random.random() < fail_ratio
            payload = (
                '{"demo":true,"fail":true}' if fail else f'{{"demo":true,"seq":{i}}}'
            )
            job = await api.create_job(job_type, payload)
            created += 1
            print(f"  + job {job.id:>4}  type={job_type:<8} {'(will fail)' if fail else ''}")
        print(f"\nSeeded {created} jobs into {settings.api_base_url}.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Seed demo jobs into QueueForge.")
    parser.add_argument("--count", type=int, default=25)
    parser.add_argument("--types", type=str, default="EMAIL,REPORT,IMAGE,WEBHOOK")
    parser.add_argument("--fail-ratio", type=float, default=0.15)
    args = parser.parse_args()
    types = [t.strip() for t in args.types.split(",") if t.strip()]
    asyncio.run(seed(args.count, types, args.fail_ratio))


if __name__ == "__main__":
    main()
