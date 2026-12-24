#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE="${COMPOSE:-docker compose}"
SERVICE="${1:-worker}"

echo "==> Following logs for ${SERVICE} (Ctrl-C to stop)"
${COMPOSE} logs -f "${SERVICE}"
