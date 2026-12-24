#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE="${COMPOSE:-docker compose}"

echo "==> Pulling latest images"
${COMPOSE} pull

echo "==> Starting the stack"
${COMPOSE} up -d

echo "==> Pruning dangling images"
docker image prune -f

echo "==> Status"
${COMPOSE} ps
