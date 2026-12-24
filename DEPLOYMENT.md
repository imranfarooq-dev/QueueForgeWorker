# Deployment

Operational guide for building, shipping and running **QueueForgeWorker** — the
Python worker and analytics service in the QueueForge system.

## Architecture

QueueForgeWorker is one of three services:

| Service | Role |
| --- | --- |
| **QueueForge API** (Java / Spring Boot) | REST API + job producer; owns Postgres |
| **QueueForgeClient** | Front end / API consumer |
| **QueueForgeWorker** (this repo) | Drains the Redis job queue and computes real-time analytics from the Kafka event stream |

The worker both reads from and writes to the system:

- **Redis → Worker** — the Java API left-pushes job IDs onto `queueforge:jobs`; the worker `BRPOP`s them (FIFO) and drives each job's lifecycle.
- **Kafka → Worker** — the Java API publishes `JobEvent` messages to `queueforge.jobs.events`; the worker's analytics engine ingests them for throughput, latency and anomaly detection.
- **Worker → Java API** — the worker `PATCH`es job status back and reconciles against `GET /jobs/stats`.

The worker exposes its own HTTP surface on **port 8000** (FastAPI): `/health`,
`/analytics/*`, `/worker/status`, `/metrics` (Prometheus) and `/docs`.

## Containers and networks

`docker-compose.yml` runs the worker plus the infrastructure it depends on:

```
          backend network                         broker network
  ┌───────────────────────────────┐        ┌────────────────────────┐
  │  worker ──▶ redis:6379         │        │  kafka ──▶ zookeeper    │
  │     │                          │        │     ▲        :2181      │
  │     └──────▶ kafka:9092 ───────┼────────┼─────┘                   │
  └───────────────────────────────┘        └────────────────────────┘
        published: worker :8000 only
```

- Network **`backend`**: `worker`, `redis`, `kafka`.
- Network **`broker`**: `kafka`, `zookeeper`.
- `kafka` is attached to both networks so the worker reaches it by name while it talks to ZooKeeper privately.

### Internal communication

- Services address each other by **service name**, resolved by Docker's embedded DNS: `redis:6379`, `kafka:9092`, `zookeeper:2181`.
- **Only the worker publishes a host port** (`${WORKER_PORT:-8000}:8000`). `redis`, `kafka` and `zookeeper` have **no published ports** — they are reachable only from inside the Compose networks, never from the host or the public internet.
- Kafka advertises `PLAINTEXT://kafka:9092`, so clients inside `backend` connect using the broker's service name.
- Startup order is enforced with `depends_on: condition: service_healthy`: the worker starts only after `redis` and `kafka` report healthy; `kafka` starts only after `zookeeper` is healthy.
- The Java **QueueForge API** is not part of this Compose file; the worker reaches it at `QFW_API_BASE_URL` (defaults to `http://api:8080`). Point it at the real API host in your environment. With the API absent, `/health` reports `DEGRADED` but the container stays healthy (the worker and analytics halves run independently).

## Configuration

All settings are environment-driven (`QFW_*`, see `app/config.py`). Copy the
template and adjust:

```bash
cp .env.example .env
```

`docker-compose.yml` reads `.env` for `${VAR}` interpolation. Service-discovery
values (`QFW_REDIS_HOST`, `QFW_KAFKA_BOOTSTRAP_SERVERS`, `QFW_PORT`) are fixed by
the Compose file; everything else can be overridden in `.env`.

## Local usage

```bash
make build      # build the worker image
make up         # start worker + redis + kafka + zookeeper
make ps         # check health
make logs       # follow worker logs (make logs SERVICE=kafka for others)
make config     # validate / render the compose file
make down       # stop everything
```

Once up, the worker is at `http://localhost:8000` (`/health`, `/docs`,
`/metrics`).

## Image publishing (CI)

`.github/workflows/docker-publish.yml` builds the image on **GitHub's hosted
Docker** and pushes it to GHCR. It is **gated**: it runs only on
`workflow_dispatch` (manual) and on `v*` tag pushes — **not** on every push to
`main`. The image build was authored but could not be exercised on the author's
machine (local Docker Desktop was down with a full disk), so publishing is
deliberately manual: invoke it yourself once, confirm the hosted build is green,
and it is safe to tag releases thereafter. This keeps an unverified image build
off the automatic push path.

- Registry: **GitHub Container Registry** (`ghcr.io`).
- Image: `ghcr.io/imranfarooq-dev/queueforgeworker`.
- Tags: `latest` (when dispatched from the default branch), the commit SHA, and the git tag for `v*` pushes.
- Auth uses the built-in `GITHUB_TOKEN` (`permissions: packages: write`) — no extra secret required.
- Build cache is stored in GitHub Actions cache (`type=gha`).

To publish: **Actions → Docker Publish → Run workflow**, or push a `v*` tag
(`git tag v0.1.0 && git push origin v0.1.0`).

## Deploy

`.github/workflows/deploy.yml` runs on a **self-hosted runner on your own Mac**
(`runs-on: [self-hosted]`). It triggers on every push to `main` and on manual
dispatch, with a `concurrency` group so a newer push cancels an in-flight
deploy. On each run the runner logs in to GHCR with the automatic `GITHUB_TOKEN`
(`packages: read`) and refreshes the local stack:

```bash
docker login ghcr.io -u <actor> --password-stdin
docker compose pull
docker compose up -d
docker image prune -f
```

There is **no SSH and no server** — the runner *is* the deploy target. Until a
runner is registered the deploy job queues and waits (or is cancelled by the
next push), so it never goes red before the runner exists. See
[`RUNNER-SETUP.md`](RUNNER-SETUP.md) to register the macOS runner;
**Docker Desktop must be running** when a deploy job fires. `scripts/deploy.sh`
(via `make deploy`) performs the same pull + up + prune locally.

### Required secrets

The deploy workflow needs **no configured repository secrets** — it uses the
automatic `GITHUB_TOKEN` to read from GHCR. The runner registration token (for
`config.sh`) is generated on demand in **Settings → Actions → Runners** and is
not stored in the repo. The image publish workflow likewise uses only the
automatic `GITHUB_TOKEN` (`packages: write`).
