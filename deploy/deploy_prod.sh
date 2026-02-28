#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

docker compose -f docker-compose.prod.yml up -d --build bridge-ops-postgres bridge-ops-nodered
docker compose -f docker-compose.prod.yml run --rm bridge-ops-app
