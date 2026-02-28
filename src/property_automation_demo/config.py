from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv


load_dotenv()


@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL", "postgresql+psycopg2://postgres:postgres@localhost:5432/property_ops"
    )
    socrata_app_token: str = os.getenv("SOCRATA_APP_TOKEN", "")
    data_limit: int = int(os.getenv("DATA_LIMIT", "5000"))
    sla_days: int = int(os.getenv("SLA_DAYS", "7"))
    data_source: str = os.getenv("DATA_SOURCE", "local").lower()
    local_data_dirs: str = os.getenv(
        "LOCAL_DATA_DIRS",
        "data/nyc_open_data",
    )
    local_max_files: int = int(os.getenv("LOCAL_MAX_FILES", "0"))
    integration_stack: str = os.getenv("INTEGRATION_STACK", "free").lower()

    monday_api_token: str = os.getenv("MONDAY_API_TOKEN", "")
    monday_board_id: str = os.getenv("MONDAY_BOARD_ID", "")
    monday_group_id: str = os.getenv("MONDAY_GROUP_ID", "")

    hubspot_private_app_token: str = os.getenv("HUBSPOT_PRIVATE_APP_TOKEN", "")
    hubspot_pipeline_id: str = os.getenv("HUBSPOT_PIPELINE_ID", "")

    redmine_api_url: str = os.getenv("REDMINE_API_URL", "")
    redmine_api_key: str = os.getenv("REDMINE_API_KEY", "")
    redmine_project_id: str = os.getenv("REDMINE_PROJECT_ID", "")
    redmine_tracker_id: str = os.getenv("REDMINE_TRACKER_ID", "1")

    suitecrm_api_url: str = os.getenv("SUITECRM_API_URL", "")
    suitecrm_access_token: str = os.getenv("SUITECRM_ACCESS_TOKEN", "")
    suitecrm_client_id: str = os.getenv("SUITECRM_CLIENT_ID", "")
    suitecrm_client_secret: str = os.getenv("SUITECRM_CLIENT_SECRET", "")
    suitecrm_username: str = os.getenv("SUITECRM_USERNAME", "")
    suitecrm_password: str = os.getenv("SUITECRM_PASSWORD", "")
    suitecrm_token_url: str = os.getenv("SUITECRM_TOKEN_URL", "")

    nodered_event_endpoint: str = os.getenv("NODERED_EVENT_ENDPOINT", "")
    nodered_event_token: str = os.getenv("NODERED_EVENT_TOKEN", "")
    redmine_request_timeout: int = int(os.getenv("REDMINE_REQUEST_TIMEOUT", "90"))
    suitecrm_request_timeout: int = int(os.getenv("SUITECRM_REQUEST_TIMEOUT", "60"))
    nodered_request_timeout: int = int(os.getenv("NODERED_REQUEST_TIMEOUT", "30"))
    connector_retries: int = int(os.getenv("CONNECTOR_RETRIES", "1"))
    connector_retry_backoff_seconds: float = float(os.getenv("CONNECTOR_RETRY_BACKOFF_SECONDS", "1.5"))
    crm_action_limit: int = int(os.getenv("CRM_ACTION_LIMIT", "10"))
    live_connector_startup_wait_seconds: int = int(os.getenv("LIVE_CONNECTOR_STARTUP_WAIT_SECONDS", "240"))
    live_connector_poll_interval_seconds: float = float(os.getenv("LIVE_CONNECTOR_POLL_INTERVAL_SECONDS", "5"))

    dq_strict: bool = os.getenv("DQ_STRICT", "true").strip().lower() in {"1", "true", "yes", "y"}
    dq_max_null_ratio: float = float(os.getenv("DQ_MAX_NULL_RATIO", "0.20"))
    require_live_connectors: bool = os.getenv("REQUIRE_LIVE_CONNECTORS", "false").strip().lower() in {
        "1",
        "true",
        "yes",
        "y",
    }


settings = Settings()
