#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

mkdir -p .runtime logs
LOCK_DIR=".runtime/pipeline.lock"
if ! mkdir "$LOCK_DIR" 2>/dev/null; then
  echo "Another pipeline run is in progress. Exiting."
  exit 1
fi
trap 'rmdir "$LOCK_DIR"' EXIT

if [ ! -d ".venv" ]; then
  python3 -m venv .venv
fi

# shellcheck disable=SC1091
source .venv/bin/activate
pip install -r requirements.txt >/dev/null

export DATABASE_URL="${DATABASE_URL:-sqlite:///property_ops_demo.db}"
export PYTHONPATH=src

SOURCE_MODE="${DATA_SOURCE:-local}"
STACK_MODE="${INTEGRATION_STACK:-free}"
LOCAL_MAX="${LOCAL_MAX_FILES:-0}"

TS="$(date +%Y%m%d_%H%M%S)"
LOG_FILE="logs/pipeline_${TS}.log"

python -m property_automation_demo.run_pipeline \
  --source "$SOURCE_MODE" \
  --stack "$STACK_MODE" \
  --local-max-files "$LOCAL_MAX" \
  "$@" | tee "$LOG_FILE"

echo "Run complete. Log: $LOG_FILE"
echo "Health report: outputs/monitoring/pipeline_health.json"
