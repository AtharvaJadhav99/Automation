#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if [ ! -d ".venv" ]; then
  python3 -m venv .venv
fi

# shellcheck disable=SC1091
source .venv/bin/activate
pip install -r requirements.txt >/dev/null

export PYTHONPATH=src

DOCKER_API_VERSION=1.52 docker compose -f deploy/docker-compose.connectors.yml up -d redmine-db redmine suitecrm-db suitecrm
DOCKER_API_VERSION=1.52 docker compose up -d nodered

# Ensure SuiteCRM OAuth keys/client and Redmine API key/project are always valid.
./deploy/bootstrap_local_live_env.sh >/dev/null
./deploy/bootstrap_redmine_local_env.sh >/dev/null

set +e
python -m bridge_ops_automation_demo.run_pipeline \
  --source local \
  --stack free \
  --local-max-files "${1:-100}" \
  --dq-strict true \
  --require-live-connectors true \
  --crm-action-limit 1
rc=$?
set -e

if [ "$rc" -ne 0 ]; then
  echo
  echo "Live strict (Redmine) run failed. Last dead-letter rows:"
  tail -n 20 outputs/dead_letter_actions.csv || true
  exit "$rc"
fi

echo
echo "Live strict (Redmine) run complete."
echo "Dashboard: outputs/dashboard/index.html"
echo "Redmine: http://localhost:8082"
echo "SuiteCRM: http://localhost:8081"
echo "Node-RED: http://localhost:1880"
