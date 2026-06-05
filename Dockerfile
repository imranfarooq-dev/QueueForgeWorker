# QueueForge Python Worker & Analytics Service
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install deps first for better layer caching.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

EXPOSE 9000

# In the docker-compose network, point at internal service names.
ENV QFW_API_BASE_URL=http://app:8080 \
    QFW_REDIS_HOST=redis \
    QFW_KAFKA_BOOTSTRAP_SERVERS=kafka:9092

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "9000"]
