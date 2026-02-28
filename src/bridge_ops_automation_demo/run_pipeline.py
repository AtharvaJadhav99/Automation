from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

from bridge_ops_automation_demo.automations import run_automations
from bridge_ops_automation_demo.config import settings
from bridge_ops_automation_demo.connectors.free_stack import (
    NodeRedEventClient,
    RedmineClient,
    SuiteCRMClient,
)
from bridge_ops_automation_demo.connectors.hubspot import HubSpotClient
from bridge_ops_automation_demo.connectors.monday import MondayClient
from bridge_ops_automation_demo.data_quality import run_data_quality_checks
from bridge_ops_automation_demo.dashboard import generate_dashboard_assets
from bridge_ops_automation_demo.db import ensure_schema, get_engine
from bridge_ops_automation_demo.ingest import run_ingestion
from bridge_ops_automation_demo.local_ingest import run_local_ingestion
from bridge_ops_automation_demo.monitoring import generate_pipeline_health_report
from bridge_ops_automation_demo.report_pack import generate_recurring_reports
from bridge_ops_automation_demo.runtime_state import (
    ensure_runtime_tables,
    finish_pipeline_run,
    set_pipeline_state,
    start_pipeline_run,
)
from bridge_ops_automation_demo.transform import run_transformations


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bridge Tower style business automation pipeline")
    parser.add_argument("--limit", type=int, default=settings.data_limit, help="Rows per dataset to ingest")
    parser.add_argument(
        "--stack",
        choices=["free", "saas"],
        default=settings.integration_stack,
        help="Integration stack: free (Redmine/SuiteCRM/Node-RED) or saas (monday/HubSpot)",
    )
    parser.add_argument(
        "--source",
        choices=["local", "api"],
        default=settings.data_source,
        help="Dataset source mode: local files or live API",
    )
    parser.add_argument(
        "--local-dirs",
        type=str,
        default=settings.local_data_dirs,
        help="Comma-separated local dataset directories",
    )
    parser.add_argument(
        "--local-max-files",
        type=int,
        default=settings.local_max_files,
        help="Max local files to process (0 means all files)",
    )
    parser.add_argument("--sla-days", type=int, default=settings.sla_days, help="SLA threshold in days")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("outputs"),
        help="Output directory for CSV reports",
    )
    parser.add_argument(
        "--skip-crm-sync",
        action="store_true",
        help="Skip outbound connector API calls (still writes queue outputs)",
    )
    parser.add_argument(
        "--dq-strict",
        choices=["true", "false"],
        default="true" if settings.dq_strict else "false",
        help="Fail run on data quality errors (true/false)",
    )
    parser.add_argument(
        "--dq-max-null-ratio",
        type=float,
        default=settings.dq_max_null_ratio,
        help="Maximum allowed null ratio in critical columns",
    )
    parser.add_argument(
        "--require-live-connectors",
        choices=["true", "false"],
        default="true" if settings.require_live_connectors else "false",
        help="Fail run if any connector returns mock/error",
    )
    parser.add_argument(
        "--crm-action-limit",
        type=int,
        default=settings.crm_action_limit,
        help="Max outbound actions per automation rule to avoid connector overload on small local setups",
    )
    return parser.parse_args()


def _is_enabled(client: object) -> bool:
    return bool(getattr(client, "enabled", False))


def _validate_live_connector_requirements(
    require_live_connectors: bool,
    skip_crm_sync: bool,
    work_queue_client: object,
    crm_client: object,
    event_client: object | None,
    require_work_queue: bool = True,
) -> None:
    if not require_live_connectors or skip_crm_sync:
        return

    missing: list[str] = []
    if require_work_queue and not _is_enabled(work_queue_client):
        missing.append("work_queue")
    if not _is_enabled(crm_client):
        missing.append("crm")
    if event_client is None or not _is_enabled(event_client):
        missing.append("nodered")

    if missing:
        raise RuntimeError(
            "Live connector mode is enabled but required connectors are not configured/enabled: "
            + ", ".join(missing)
        )


def _check_suitecrm_ready(client: SuiteCRMClient) -> tuple[bool, str]:
    if not _is_enabled(client):
        return False, "suitecrm connector is not enabled"
    try:
        token, token_error = client._get_access_token()
        if token_error is not None:
            return False, str(token_error)
        if not token:
            return False, "suitecrm access token is empty"
        return True, "ready"
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)


def _check_nodered_ready(client: NodeRedEventClient | None) -> tuple[bool, str]:
    if client is None:
        return False, "nodered connector is not configured"
    if not _is_enabled(client):
        return False, "nodered connector is not enabled"
    try:
        response = requests.get(client.endpoint, timeout=client.request_timeout)
        # 404/405 are acceptable here: service is reachable and endpoint exists for POST only.
        if response.status_code < 500:
            return True, f"reachable ({response.status_code})"
        return False, f"http {response.status_code}"
    except requests.RequestException as exc:
        return False, str(exc)
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)


def _check_redmine_ready(client: RedmineClient) -> tuple[bool, str]:
    if not _is_enabled(client):
        return False, "redmine connector is not enabled"
    endpoint = client.api_url.rstrip("/") + "/users/current.json"
    headers = {"X-Redmine-API-Key": client.api_key}
    try:
        response = requests.get(endpoint, headers=headers, timeout=client.request_timeout)
        if response.status_code == 200:
            return True, "ready"
        return False, f"http {response.status_code}"
    except requests.RequestException as exc:
        return False, str(exc)
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)


def _wait_for_live_connector_readiness(
    enabled: bool,
    stack: str,
    require_work_queue: bool,
    work_queue_client: object,
    crm_client: object,
    event_client: object | None,
) -> None:
    if not enabled or stack != "free":
        return
    if not isinstance(crm_client, SuiteCRMClient):
        return

    deadline = time.time() + max(1, int(settings.live_connector_startup_wait_seconds))
    poll_seconds = max(1.0, float(settings.live_connector_poll_interval_seconds))
    last_work_queue_error = "not_checked"
    last_suitecrm_error = "not_checked"
    last_nodered_error = "not_checked"
    scope = "work queue + SuiteCRM + Node-RED" if require_work_queue else "SuiteCRM + Node-RED"
    print(f"Live connector preflight: waiting for {scope} readiness (timeout {int(settings.live_connector_startup_wait_seconds)}s)...")
    while time.time() < deadline:
        work_queue_ok = True
        if require_work_queue:
            if isinstance(work_queue_client, RedmineClient):
                work_queue_ok, work_queue_msg = _check_redmine_ready(work_queue_client)
            else:
                work_queue_ok = _is_enabled(work_queue_client)
                work_queue_msg = "ready" if work_queue_ok else "work queue connector is not enabled"
            last_work_queue_error = work_queue_msg

        suitecrm_ok, suitecrm_msg = _check_suitecrm_ready(crm_client)
        nodered_ok, nodered_msg = _check_nodered_ready(
            event_client if isinstance(event_client, NodeRedEventClient) else None
        )
        last_suitecrm_error = suitecrm_msg
        last_nodered_error = nodered_msg
        if work_queue_ok and suitecrm_ok and nodered_ok:
            return
        time.sleep(poll_seconds)

    raise RuntimeError(
        "Live connector preflight failed before automation step. "
        f"Work queue (redmine): {last_work_queue_error}. "
        f"SuiteCRM: {last_suitecrm_error}. Node-RED: {last_nodered_error}."
    )


def main() -> None:
    args = parse_args()
    engine = get_engine()
    ensure_schema(engine)
    ensure_runtime_tables(engine)
    run_id = start_pipeline_run(engine, source_mode=args.source, integration_stack=args.stack)
    print(f"Integration stack: {args.stack}")
    print(f"Pipeline run id: {run_id}")

    ingest_result: dict[str, int] = {}
    transform_result: dict[str, int] = {}
    automation_result: dict[str, int] = {}
    report_result: dict[str, int] = {}
    dashboard_result: dict[str, int] = {}
    dq_result: dict = {}
    health_result: dict = {}

    try:
        if args.stack == "free":
            work_queue_client = RedmineClient(
                api_url="" if args.skip_crm_sync else settings.redmine_api_url,
                api_key="" if args.skip_crm_sync else settings.redmine_api_key,
                project_id="" if args.skip_crm_sync else settings.redmine_project_id,
                tracker_id=settings.redmine_tracker_id,
                request_timeout=settings.redmine_request_timeout,
                retries=settings.connector_retries,
                retry_backoff_seconds=settings.connector_retry_backoff_seconds,
            )
            work_target_name = "redmine"
            crm_client = SuiteCRMClient(
                api_url="" if args.skip_crm_sync else settings.suitecrm_api_url,
                access_token="" if args.skip_crm_sync else settings.suitecrm_access_token,
                client_id="" if args.skip_crm_sync else settings.suitecrm_client_id,
                client_secret="" if args.skip_crm_sync else settings.suitecrm_client_secret,
                username="" if args.skip_crm_sync else settings.suitecrm_username,
                password="" if args.skip_crm_sync else settings.suitecrm_password,
                token_url="" if args.skip_crm_sync else settings.suitecrm_token_url,
                request_timeout=settings.suitecrm_request_timeout,
                retries=settings.connector_retries,
                retry_backoff_seconds=settings.connector_retry_backoff_seconds,
            )
            event_client = (
                None
                if args.skip_crm_sync
                else NodeRedEventClient(
                    endpoint=settings.nodered_event_endpoint,
                    token=settings.nodered_event_token,
                    request_timeout=settings.nodered_request_timeout,
                    retries=settings.connector_retries,
                    retry_backoff_seconds=settings.connector_retry_backoff_seconds,
                )
            )
            crm_target_name = "suitecrm"
        else:
            work_queue_client = MondayClient(
                api_token="" if args.skip_crm_sync else settings.monday_api_token,
                board_id="" if args.skip_crm_sync else settings.monday_board_id,
                group_id=settings.monday_group_id,
            )
            crm_client = HubSpotClient(
                private_app_token="" if args.skip_crm_sync else settings.hubspot_private_app_token,
                pipeline_id=settings.hubspot_pipeline_id,
            )
            event_client = None
            work_target_name = "monday"
            crm_target_name = "hubspot"

        require_live_connectors = args.require_live_connectors == "true"
        effective_require_live_connectors = require_live_connectors and (not args.skip_crm_sync)
        effective_work_queue_sync_enabled = not args.skip_crm_sync
        _validate_live_connector_requirements(
            require_live_connectors=effective_require_live_connectors,
            skip_crm_sync=args.skip_crm_sync,
            work_queue_client=work_queue_client,
            crm_client=crm_client,
            event_client=event_client,
            require_work_queue=effective_work_queue_sync_enabled,
        )
        _wait_for_live_connector_readiness(
            enabled=effective_require_live_connectors,
            stack=args.stack,
            require_work_queue=effective_work_queue_sync_enabled,
            work_queue_client=work_queue_client,
            crm_client=crm_client,
            event_client=event_client,
        )

        if args.source == "local":
            local_dirs = [x.strip() for x in args.local_dirs.split(",") if x.strip()]
            max_files = args.local_max_files if args.local_max_files > 0 else None
            print("Step 1/7: Ingesting raw datasets from local files...")
            ingest_result = run_local_ingestion(engine, local_dirs=local_dirs, max_files=max_files)
        else:
            print("Step 1/7: Ingesting raw datasets from NYC Open Data...")
            ingest_result = run_ingestion(engine, limit=args.limit, app_token=settings.socrata_app_token)

        print("Step 2/7: Building curated analytics models...")
        transform_result = run_transformations(engine, sla_days=args.sla_days)

        print("Step 3/7: Running data quality checks...")
        dq_result = run_data_quality_checks(
            engine,
            output_dir=args.output_dir,
            strict_mode=args.dq_strict == "true",
            max_null_ratio=args.dq_max_null_ratio,
        )

        print("Step 4/7: Running automation rules and CRM sync actions...")
        automation_result = run_automations(
            engine,
            work_queue_client=work_queue_client,
            crm_client=crm_client,
            output_dir=args.output_dir,
            work_target_name=work_target_name,
            crm_target_name=crm_target_name,
            event_client=event_client,
            run_id=run_id,
            require_live_connectors=effective_require_live_connectors,
            work_queue_enabled=effective_work_queue_sync_enabled,
            action_limit=max(1, int(args.crm_action_limit)),
        )
        if effective_require_live_connectors and int(automation_result.get("dead_letter_actions", 0)) > 0:
            raise RuntimeError("Live connector mode failed: dead-letter actions found in automation step.")
        print("Step 5/7: Generating recurring finance and operations reports...")
        report_result = generate_recurring_reports(engine, output_dir=args.output_dir)
        print("Step 6/7: Building dashboard assets...")
        dashboard_result = generate_dashboard_assets(engine, output_dir=args.output_dir)
        print("Step 7/7: Writing health report...")
        health_result = generate_pipeline_health_report(
            output_dir=args.output_dir,
            run_id=run_id,
            metrics={
                "ingestion": ingest_result,
                "transformations": transform_result,
                "data_quality": dq_result,
                "automations": automation_result,
                "reports": report_result,
                "dashboard": dashboard_result,
            },
            dq_summary=dq_result,
        )

        metrics = {
            "ingestion": ingest_result,
            "transformations": transform_result,
            "data_quality": dq_result,
            "automations": automation_result,
            "reports": report_result,
            "dashboard": dashboard_result,
            "health": {"status": health_result.get("status", "unknown")},
        }
        finish_pipeline_run(engine, run_id=run_id, status="success", metrics=metrics)
        set_pipeline_state(engine, "last_successful_run_at", datetime.now(timezone.utc).isoformat())
        set_pipeline_state(engine, "last_successful_run_id", run_id)
        set_pipeline_state(engine, "last_source_mode", args.source)
        set_pipeline_state(engine, "last_integration_stack", args.stack)
    except Exception as exc:  # noqa: BLE001
        partial_metrics = {
            "ingestion": ingest_result,
            "transformations": transform_result,
            "data_quality": dq_result,
            "automations": automation_result,
            "reports": report_result,
            "dashboard": dashboard_result,
            "health": health_result,
        }
        finish_pipeline_run(engine, run_id=run_id, status="failed", metrics=partial_metrics, error_text=str(exc))
        raise

    print("\nPipeline complete.")
    print("Ingestion:", ingest_result)
    print("Transformations:", transform_result)
    print("Data Quality:", dq_result)
    print("Automations:", automation_result)
    print("Recurring Reports:", report_result)
    print("Dashboard:", dashboard_result)
    print("Health:", {"status": health_result.get("status", "unknown")})
    print(f"Reports written to: {args.output_dir.resolve()}")


if __name__ == "__main__":
    main()
