# syntax=docker/dockerfile:1

# ---- builder: resolve dependencies into an isolated virtualenv ----
FROM python:3.12-slim AS builder

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH"

WORKDIR /build

RUN python -m venv "$VIRTUAL_ENV"

COPY requirements.txt .
RUN pip install -r requirements.txt

# ---- runtime: slim image, non-root, carrying only the venv + app ----
FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    VIRTUAL_ENV=/opt/venv \
    PATH="/opt/venv/bin:$PATH" \
    QFW_HOST=0.0.0.0 \
    QFW_PORT=8000 \
    QFW_API_BASE_URL=http://api:8080 \
    QFW_REDIS_HOST=redis \
    QFW_KAFKA_BOOTSTRAP_SERVERS=kafka:9092

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 1001 queueforge \
    && useradd --system --uid 1001 --gid queueforge --home-dir /app --no-create-home queueforge

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv
COPY --chown=queueforge:queueforge app ./app
COPY --chown=queueforge:queueforge scripts ./scripts

USER queueforge

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD curl -fsS http://localhost:8000/health || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
