#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
docker compose -f docker-compose.connectors.yml up -d

echo
echo "Connectors started."
echo "Redmine:     http://localhost:8082"
echo "SuiteCRM:    http://localhost:8081"
echo
echo "To inspect status:"
echo "docker compose -f deploy/docker-compose.connectors.yml ps"
