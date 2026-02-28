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

REDMINE_ADMIN_USER="${REDMINE_ADMIN_USER:-admin}"
REDMINE_PROJECT_IDENTIFIER="${REDMINE_PROJECT_IDENTIFIER:-property-ops}"
REDMINE_PROJECT_NAME="${REDMINE_PROJECT_NAME:-Property Ops}"
REDMINE_API_URL_VALUE="${REDMINE_API_URL_VALUE:-${REDMINE_API_URL:-REPLACE_WITH_REDMINE_API_URL}}"
REDMINE_BOOTSTRAP_ATTEMPTS="${REDMINE_BOOTSTRAP_ATTEMPTS:-30}"
REDMINE_BOOTSTRAP_SLEEP_SECONDS="${REDMINE_BOOTSTRAP_SLEEP_SECONDS:-5}"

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

echo "Bootstrapping Redmine API key/project..."

echo "Checking Redmine default issue metadata..."
NEEDS_DEFAULT_DATA="$(
  DOCKER_API_VERSION=1.52 docker compose -f "$ROOT_DIR/deploy/docker-compose.connectors.yml" exec -T redmine sh -lc \
  "cd /usr/src/redmine && SECRET_KEY_BASE=property_ops_redmine_secret_change_me REDMINE_SECRET_KEY_BASE=property_ops_redmine_secret_change_me bundle exec rails runner \
  'puts((Tracker.count == 0 || IssueStatus.count == 0 || IssuePriority.count == 0) ? \"yes\" : \"no\")'" \
  | tail -n 1
)"

if [[ "$NEEDS_DEFAULT_DATA" == "yes" ]]; then
  echo "Loading Redmine default data (trackers/statuses/priorities)..."
  DOCKER_API_VERSION=1.52 docker compose -f "$ROOT_DIR/deploy/docker-compose.connectors.yml" exec -T redmine sh -lc \
    "cd /usr/src/redmine && SECRET_KEY_BASE=property_ops_redmine_secret_change_me REDMINE_SECRET_KEY_BASE=property_ops_redmine_secret_change_me REDMINE_LANG=en bundle exec rake redmine:load_default_data RAILS_ENV=production"
fi

BOOTSTRAP_OUTPUT=""
for attempt in $(seq 1 "$REDMINE_BOOTSTRAP_ATTEMPTS"); do
  set +e
  BOOTSTRAP_OUTPUT="$(
    DOCKER_API_VERSION=1.52 docker compose -f "$ROOT_DIR/deploy/docker-compose.connectors.yml" exec -T redmine sh -lc \
    "cd /usr/src/redmine && SECRET_KEY_BASE=property_ops_redmine_secret_change_me REDMINE_SECRET_KEY_BASE=property_ops_redmine_secret_change_me bundle exec rails runner \
    'Setting.rest_api_enabled = 1;
    u = User.find_by(login: \"$REDMINE_ADMIN_USER\");
    raise(\"Redmine admin user not found\") unless u;
    p = Project.find_or_initialize_by(identifier: \"$REDMINE_PROJECT_IDENTIFIER\");
    p.name = \"$REDMINE_PROJECT_NAME\";
    p.description = \"Property Ops automation work queue\";
    p.is_public = true;
    p.enabled_module_names = %w[issue_tracking time_tracking];
    p.tracker_ids = Tracker.pluck(:id);
    p.save!;
    t = Token.find_or_create_by(user_id: u.id, action: \"api\");
    t.save!;
    tracker = Tracker.first;
    puts(\"REDMINE_API_KEY=#{t.value}\");
    puts(\"REDMINE_PROJECT_ID=#{p.id}\");
    puts(\"REDMINE_TRACKER_ID=#{tracker ? tracker.id : 1}\");'"
  )"
  rc=$?
  set -e
  if [[ $rc -eq 0 ]]; then
    break
  fi
  if [[ "$attempt" -eq "$REDMINE_BOOTSTRAP_ATTEMPTS" ]]; then
    echo "Redmine bootstrap failed after $REDMINE_BOOTSTRAP_ATTEMPTS attempts."
    exit 1
  fi
  sleep "$REDMINE_BOOTSTRAP_SLEEP_SECONDS"
done

REDMINE_API_KEY="$(printf '%s\n' "$BOOTSTRAP_OUTPUT" | awk -F= '/^REDMINE_API_KEY=/{print $2}' | tail -n 1)"
REDMINE_PROJECT_ID="$(printf '%s\n' "$BOOTSTRAP_OUTPUT" | awk -F= '/^REDMINE_PROJECT_ID=/{print $2}' | tail -n 1)"
REDMINE_TRACKER_ID="$(printf '%s\n' "$BOOTSTRAP_OUTPUT" | awk -F= '/^REDMINE_TRACKER_ID=/{print $2}' | tail -n 1)"

if [[ -z "$REDMINE_API_KEY" || -z "$REDMINE_PROJECT_ID" ]]; then
  echo "Failed to parse Redmine bootstrap output."
  exit 1
fi

upsert_env "FREE_WORK_QUEUE_PROVIDER" "redmine"
upsert_env "REDMINE_API_URL" "$REDMINE_API_URL_VALUE"
upsert_env "REDMINE_API_KEY" "$REDMINE_API_KEY"
upsert_env "REDMINE_PROJECT_ID" "$REDMINE_PROJECT_ID"
upsert_env "REDMINE_TRACKER_ID" "${REDMINE_TRACKER_ID:-1}"

echo "Redmine bootstrap complete."
echo "Project ID: $REDMINE_PROJECT_ID"
