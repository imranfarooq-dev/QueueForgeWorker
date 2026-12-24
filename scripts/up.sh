#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE="${COMPOSE:-docker compose}"

echo "==> Starting stack (worker + redis + kafka + zookeeper)"
${COMPOSE} up -d "$@"

echo "==> Current status"
${COMPOSE} ps
