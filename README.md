# QueueForge — Python Worker & Analytics Service

[![CI](https://github.com/imranfarooq-dev/QueueForgeWorker/actions/workflows/ci.yml/badge.svg)](https://github.com/imranfarooq-dev/QueueForgeWorker/actions/workflows/ci.yml)

A **Python** companion service for the [QueueForge](../queueforge-parent) Spring Boot
backend. It is the **Worker (Step 3)** the Java README promises — and then some.

It does two jobs, in one async process:

1. **Worker** — drains job IDs from the **Redis** queue the Java producer fills,
   processes them, and drives each job's lifecycle through the Java REST API:
   `QUEUED → PROCESSING → DONE | FAILED`.
2. **Analytics & Monitoring** — consumes the **Kafka** `queueforge.jobs.events`
   stream the Java app publishes, reconstructs per-job latency, computes rolling
   throughput / failure-rate, detects anomalies, and exposes a **FastAPI** REST API
   plus a **Prometheus** `/metrics` endpoint.

Because every status change the worker PATCHes into Java re-publishes a Kafka
event, the analytics half observes the work the worker half just did — a fully
**closed loop across both languages**.

---

## Where it sits in the system

```
                                  ┌─────────────────────────────────────────────┐
                                  │            queueforge-parent (Java)          │
   POST /jobs ──────────────────► │  JobController → JobService                  │
                                  │       │                                      │
                                  │       ├─► PostgreSQL  (jobs table)           │
                                  │       ├─► Redis  LPUSH "queueforge:jobs" ◄──┐ │
                                  │       └─► Kafka  "queueforge.jobs.events"   │ │
                                  └───────────────┬──────────────────┬─────────┼─┘
                                                  │ (events)         │ (REST)  │ (queue)
                          ┌───────────────────────▼──────────┐       │         │
                          │     queueforge-worker (Python)    │       │         │
                          │                                   │       │         │
   GET /analytics/* ◄──── │  EventConsumer ─► AnalyticsEngine │       │         │
   GET /metrics     ◄──── │                     ▲             │       │         │
   GET /worker/status ◄── │  Reconciler ────────┘  GET /jobs/stats ───┘         │
                          │                                   │                 │
                          │  WorkerPool ── BRPOP ─────────────┼─────────────────┘
                          │       └── PATCH /jobs/{id}/status ┘  (DONE/FAILED → new Kafka event)
                          └───────────────────────────────────┘
```

- **Java → Python** via Kafka (events) and Redis (the queue Java fills).
- **Python → Java** via REST (`GET /jobs/{id}`, `PATCH /jobs/{id}/status`, `GET /jobs/stats`).

---

## Prerequisites

The Java service and its infra must be running, because this service consumes
the **same** Redis, Kafka and REST API. From `queueforge-parent/`:

```bash
docker compose up -d postgres redis kafka   # infra
./mvnw spring-boot:run                       # Java app on :8080
```

You also need **Python 3.10+**.

---

## Run it (local dev)

```bash
cd queueforge-worker

# 1. create a virtualenv + install deps
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. (optional) copy env defaults — they already point at localhost
cp .env.example .env

# 3. start the service
python -m app.main
#   ... or:  uvicorn app.main:app --host 0.0.0.0 --port 9000
```

The service comes up on **http://localhost:9000**. Open the interactive docs at
**http://localhost:9000/docs**.

### Drive some traffic

Create demo jobs (Java enqueues them → the worker picks them up → analytics light up):

```bash
# via the bundled script
python -m scripts.seed_jobs --count 50 --types EMAIL,REPORT,IMAGE --fail-ratio 0.2

# or via this service's own endpoint
curl -X POST "http://localhost:9000/worker/seed?count=50&type=EMAIL&fail_ratio=0.2"
```

Then watch it work:

```bash
curl -s http://localhost:9000/analytics/summary | jq
curl -s http://localhost:9000/worker/status     | jq
curl -s http://localhost:9000/metrics
```

---

## Configuration

All config is environment-driven (prefix `QFW_`), read by [`app/config.py`](app/config.py).
See [`.env.example`](.env.example) for the full annotated list. The headline knobs:

| Variable | Default | Meaning |
|---|---|---|
| `QFW_PORT` | `9000` | Port this service listens on |
| `QFW_API_BASE_URL` | `http://localhost:8080` | Java REST API base |
| `QFW_REDIS_HOST` / `QFW_REDIS_PORT` | `localhost` / `6379` | Redis (shared with Java) |
| `QFW_QUEUE_KEY` | `queueforge:jobs` | Redis list the Java app fills |
| `QFW_KAFKA_BOOTSTRAP_SERVERS` | `localhost:9094` | Kafka broker (external listener) |
| `QFW_KAFKA_TOPIC` | `queueforge.jobs.events` | Topic the Java app publishes to |
| `QFW_WORKER_ENABLED` | `true` | Turn the worker half on/off |
| `QFW_WORKER_CONCURRENCY` | `4` | Parallel processing loops |
| `QFW_WORKER_FAILURE_RATE` | `0.15` | Fraction of jobs randomly failed (demo) |
| `QFW_ANALYTICS_ENABLED` | `true` | Turn the Kafka analytics half on/off |
| `QFW_ANALYTICS_WINDOW_SECONDS` | `60` | Rolling window for throughput/failure-rate |
| `QFW_ALERT_FAILURE_RATE` | `0.40` | Fire an alert above this failure rate |
| `QFW_ALERT_QUEUE_DEPTH` | `100` | Fire an alert above this queue depth |

You can run it **analytics-only** (`QFW_WORKER_ENABLED=false`) or
**worker-only** (`QFW_ANALYTICS_ENABLED=false`).

---

## HTTP API

| Method & path | Description |
|---|---|
| `GET /` | Service banner + endpoint list |
| `GET /health` | Liveness + downstream readiness (Redis / Kafka / Java API) |
| `GET /analytics/summary` | Full rolling analytics snapshot |
| `GET /analytics/throughput` | Throughput + failure rate only |
| `GET /analytics/latency` | End-to-end / queue-wait / processing latency percentiles |
| `GET /analytics/alerts` | Currently-firing anomaly alerts |
| `GET /events/recent?limit=50` | Last N raw job events seen on Kafka |
| `GET /worker/status` | Worker pool counters + last outcome |
| `POST /worker/seed?count=&type=&fail_ratio=` | Create demo jobs via the Java API |
| `GET /metrics` | Prometheus exposition format |
| `GET /docs` | Swagger UI (auto-generated) |

### Example: `GET /analytics/summary`

```json
{
  "window_seconds": 60,
  "events_total": 150,
  "throughput_per_min": 48.0,
  "completed_in_window": 48,
  "failed_in_window": 7,
  "failure_rate": 0.1458,
  "end_to_end_latency": { "count": 48, "avg_seconds": 1.93, "p50_seconds": 1.7, "p95_seconds": 3.8, "p99_seconds": 4.2, "max_seconds": 4.4 },
  "processing_latency":  { "count": 48, "avg_seconds": 1.10, "p95_seconds": 2.3, "...": "..." },
  "queue_wait_latency":  { "count": 48, "avg_seconds": 0.83, "p95_seconds": 1.9, "...": "..." },
  "by_type":   { "EMAIL": 90, "REPORT": 36, "IMAGE": 24 },
  "by_status": { "QUEUED": 50, "PROCESSING": 2, "DONE": 41, "FAILED": 7 },
  "by_action": { "CREATED": 50, "STATUS_CHANGED": 100 },
  "active_alerts": []
}
```

---

## Prometheus metrics

`GET /metrics` exposes, among others:

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `queueforge_worker_jobs_processed_total` | counter | `type`, `result` | Jobs processed by the worker |
| `queueforge_worker_processing_seconds` | histogram | `type` | Per-job processing time |
| `queueforge_worker_in_flight` | gauge | – | Jobs being processed right now |
| `queueforge_events_consumed_total` | counter | `action`, `status` | Kafka events consumed |
| `queueforge_job_end_to_end_latency_seconds` | histogram | – | Create→terminal latency from the stream |
| `queueforge_queue_depth` | gauge | – | Redis queue depth (reconciled) |
| `queueforge_jobs_by_status` | gauge | `status` | Totals per status (reconciled) |
| `queueforge_active_alerts` | gauge | `kind` | 1 while an anomaly alert is firing |

Point a Prometheus scrape job at `:9000/metrics` and you have a full Grafana board.

---

## Anomaly detection

The analytics engine continuously evaluates two simple detectors and exposes the
result on `GET /analytics/alerts` and the `queueforge_active_alerts` gauge:

- **`high_failure_rate`** — rolling failure rate over the window exceeds
  `QFW_ALERT_FAILURE_RATE` (needs ≥5 completions before it judges).
- **`queue_backlog`** — reconciled Redis queue depth exceeds `QFW_ALERT_QUEUE_DEPTH`.

Alerts are sticky (they remember when they started firing) and auto-clear when
the condition recovers.

---

## How it works internally

| Concern | Module |
|---|---|
| Env-driven settings | [`app/config.py`](app/config.py) |
| Shared models mirroring Java DTOs/events | [`app/models.py`](app/models.py) |
| Java REST client (httpx, async) | [`app/clients/queueforge_api.py`](app/clients/queueforge_api.py) |
| Redis FIFO queue consumer | [`app/clients/redis_client.py`](app/clients/redis_client.py) |
| Worker pool (BRPOP → process → PATCH) | [`app/worker/processor.py`](app/worker/processor.py) |
| Kafka consumer (resilient reconnect) | [`app/streaming/consumer.py`](app/streaming/consumer.py) |
| Rolling analytics + anomaly detection | [`app/analytics/engine.py`](app/analytics/engine.py) |
| Periodic reconciliation vs `/jobs/stats` | [`app/analytics/reconciler.py`](app/analytics/reconciler.py) |
| Prometheus instruments | [`app/observability/metrics.py`](app/observability/metrics.py) |
| FastAPI routes | [`app/api/routes.py`](app/api/routes.py) |
| Lifespan wiring / entrypoint | [`app/main.py`](app/main.py) |

**Resilience:** the Kafka consumer retries with exponential backoff if the broker
is down (it never crashes the service); the worker **requeues** a job on transient
infra errors (e.g. Java API briefly unavailable) instead of losing it, and only
drops jobs the API rejects with a 4xx.

---

## Tests

Fully offline — Redis is faked with `fakeredis`, the Java API with `respx`.

```bash
pip install -r requirements-dev.txt
pytest
```

Coverage:

- `test_models.py` — Python models parse the exact JSON the Java service emits.
- `test_api_client.py` — REST client speaks the JobController contract (incl. error mapping).
- `test_analytics.py` — latency reconstruction, throughput, failure rate, alerts.
- `test_worker.py` — full `QUEUED → PROCESSING → DONE/FAILED` lifecycle, requeue, bad input.

---

## Run in Docker (compose network)

A `Dockerfile` is included. To run it alongside the Java stack, add this to the
`services:` block of [`queueforge-parent/docker-compose.yml`](../queueforge-parent/docker-compose.yml):

```yaml
  worker:
    build:
      context: ../queueforge-worker
      dockerfile: Dockerfile
    container_name: queueforge-worker
    depends_on:
      redis:
        condition: service_healthy
      kafka:
        condition: service_healthy
    environment:
      QFW_API_BASE_URL: http://app:8080
      QFW_REDIS_HOST: redis
      QFW_KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    ports:
      - "9000:9000"
    profiles: ["app"]
```

Then: `docker compose --profile app up -d --build`.

---

## Roadmap ideas

- Persist analytics to TimescaleDB / Redis Streams for historical dashboards.
- Real work instead of simulated sleeps (send the email, render the report, …).
- Dead-letter queue for jobs that exhaust retries.
- WebSocket push of live analytics to the Angular frontend (the Java app already
  has a STOMP broker — this service could publish to it too).
