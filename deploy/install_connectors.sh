#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
docker compose -f docker-compose.connectors.yml up -d

echo
echo "Connectors started."
echo "Redmine:     configured in .env"
echo "SuiteCRM:    configured in .env"
echo
echo "To inspect status:"
echo "docker compose -f deploy/docker-compose.connectors.yml ps"
