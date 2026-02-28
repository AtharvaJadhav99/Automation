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

python -m bridge_ops_automation_demo.run_pipeline \
  --source local \
  --stack free \
  --local-max-files "${1:-100}" \
  --dq-strict true \
  --skip-crm-sync \
  --crm-action-limit 1

echo
echo "Stable interview run complete."
echo "Dashboard: outputs/dashboard/index.html"
