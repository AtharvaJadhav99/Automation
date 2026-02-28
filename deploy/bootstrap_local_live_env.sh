#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$ROOT_DIR/.env"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "Missing $ENV_FILE"
  echo "Create it from .env.example first."
  exit 1
fi

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required."
  exit 1
fi

SUITECRM_ADMIN_USER="${SUITECRM_ADMIN_USER:-admin}"
SUITECRM_ADMIN_PASSWORD="${SUITECRM_ADMIN_PASSWORD:-Admin123!}"
SUITECRM_CLIENT_SECRET="${SUITECRM_CLIENT_SECRET:-$(openssl rand -hex 16)}"
SUITECRM_API_URL_VALUE="${SUITECRM_API_URL_VALUE:-${SUITECRM_API_URL:-REPLACE_WITH_SUITECRM_API_URL}}"
SUITECRM_TOKEN_URL_VALUE="${SUITECRM_TOKEN_URL_VALUE:-${SUITECRM_TOKEN_URL:-REPLACE_WITH_SUITECRM_TOKEN_URL}}"
NODERED_EVENT_ENDPOINT_VALUE="${NODERED_EVENT_ENDPOINT_VALUE:-${NODERED_EVENT_ENDPOINT:-REPLACE_WITH_NODERED_EVENT_ENDPOINT}}"
SUITECRM_SETUP_WAIT_ATTEMPTS="${SUITECRM_SETUP_WAIT_ATTEMPTS:-360}"
SUITECRM_SETUP_WAIT_SLEEP_SECONDS="${SUITECRM_SETUP_WAIT_SLEEP_SECONDS:-2}"
SUITECRM_OAUTH_CLIENT_ATTEMPTS="${SUITECRM_OAUTH_CLIENT_ATTEMPTS:-120}"
SUITECRM_OAUTH_CLIENT_SLEEP_SECONDS="${SUITECRM_OAUTH_CLIENT_SLEEP_SECONDS:-2}"

upsert_env() {
  local key="$1"
  local value="$2"
  local tmp
  tmp="$(mktemp)"
  awk -v k="$key" -v v="$value" '
    BEGIN { found=0 }
    {
      if ($0 ~ ("^" k "=")) {
        print k "=" v
        found=1
      } else {
        print $0
      }
    }
    END {
      if (found==0) {
        print k "=" v
      }
    }
  ' "$ENV_FILE" > "$tmp"
  mv "$tmp" "$ENV_FILE"
}

echo "Ensuring SuiteCRM OAuth keys exist..."
docker exec property_ops_suitecrm sh -lc '
set -e
OAUTH_DIR=""
for d in \
  /opt/bitnami/suitecrm/public/legacy/Api/V8/OAuth2 \
  /bitnami/suitecrm/public/legacy/Api/V8/OAuth2
do
  if [ -d "$d" ]; then
    OAUTH_DIR="$d"
    break
  fi
done

if [ -z "$OAUTH_DIR" ]; then
  echo "SuiteCRM OAuth2 directory not found."
  exit 1
fi

cd "$OAUTH_DIR"
if [ ! -f private.key ] || [ ! -f public.key ]; then
  openssl genrsa -out private.key 2048 >/dev/null 2>&1
  openssl rsa -in private.key -pubout -out public.key >/dev/null 2>&1
fi
chown daemon:root private.key public.key
chmod 600 private.key
chmod 644 public.key
'

echo "Creating SuiteCRM OAuth client..."
echo "Waiting for SuiteCRM setup to finish..."
for attempt in $(seq 1 "$SUITECRM_SETUP_WAIT_ATTEMPTS"); do
  if ! docker exec property_ops_suitecrm sh -lc 'ps -ef | grep -q "[s]etup.sh"'; then
    break
  fi

  if [[ "$attempt" -eq "$SUITECRM_SETUP_WAIT_ATTEMPTS" ]]; then
    echo "SuiteCRM setup did not finish in time."
    exit 1
  fi

  sleep "$SUITECRM_SETUP_WAIT_SLEEP_SECONDS"
done

echo "Waiting for SuiteCRM DB readiness..."
DB_READY=false
for attempt in $(seq 1 30); do
  if docker exec property_ops_suitecrm_db mariadb -N -B -uroot -prootpass -e "SELECT 1;" >/dev/null 2>&1; then
    DB_READY=true
    break
  fi
  sleep 2
done

if [[ "$DB_READY" != "true" ]]; then
  echo "SuiteCRM DB did not become ready in time."
  exit 1
fi

SUITECRM_CLIENT_ID=""
for attempt in $(seq 1 "$SUITECRM_OAUTH_CLIENT_ATTEMPTS"); do
  SUITECRM_CLIENT_ID="$({
    docker exec property_ops_suitecrm_db mariadb -N -B -uroot -prootpass -e \
    "USE suitecrm; SET SESSION lock_wait_timeout=5; SET @cid=UUID(); INSERT INTO oauth2clients (id,name,date_entered,date_modified,modified_user_id,created_by,deleted,secret,is_confidential,allowed_grant_type,assigned_user_id) VALUES (@cid,'property_ops_local_client',NOW(),NOW(),'1','1',0,SHA2('$SUITECRM_CLIENT_SECRET',256),1,'password','1'); SELECT @cid;" \
    2>/dev/null | tail -n 1
  } || true)"
  if [[ -n "$SUITECRM_CLIENT_ID" ]]; then
    break
  fi
  sleep "$SUITECRM_OAUTH_CLIENT_SLEEP_SECONDS"
done

if [[ -z "$SUITECRM_CLIENT_ID" ]]; then
  echo "Failed to create SuiteCRM OAuth client."
  exit 1
fi

echo "Writing live connector settings to .env..."
upsert_env "FREE_WORK_QUEUE_PROVIDER" "redmine"
upsert_env "SUITECRM_API_URL" "$SUITECRM_API_URL_VALUE"
upsert_env "SUITECRM_ACCESS_TOKEN" ""
upsert_env "SUITECRM_CLIENT_ID" "$SUITECRM_CLIENT_ID"
upsert_env "SUITECRM_CLIENT_SECRET" "$SUITECRM_CLIENT_SECRET"
upsert_env "SUITECRM_USERNAME" "$SUITECRM_ADMIN_USER"
upsert_env "SUITECRM_PASSWORD" "$SUITECRM_ADMIN_PASSWORD"
upsert_env "SUITECRM_TOKEN_URL" "$SUITECRM_TOKEN_URL_VALUE"

upsert_env "NODERED_EVENT_ENDPOINT" "$NODERED_EVENT_ENDPOINT_VALUE"
upsert_env "REQUIRE_LIVE_CONNECTORS" "true"

echo
echo "Bootstrap complete."
echo "SuiteCRM client id created and saved to .env"
echo
echo "Next run:"
echo "  source .venv/bin/activate"
echo "  PYTHONPATH=src python -m property_automation_demo.run_pipeline --source local --stack free --local-max-files 5000 --dq-strict true --require-live-connectors true"
