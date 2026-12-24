#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE="${COMPOSE:-docker compose}"

echo "==> Stopping stack"
${COMPOSE} down "$@"
echo "==> Stopped"
