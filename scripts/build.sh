#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE="${COMPOSE:-docker compose}"

echo "==> Building worker image"
${COMPOSE} build "$@"
echo "==> Build complete"
