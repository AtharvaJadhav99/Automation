#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

docker compose -f docker-compose.prod.yml up -d --build property-ops-postgres property-ops-nodered
docker compose -f docker-compose.prod.yml run --rm property-ops-app
