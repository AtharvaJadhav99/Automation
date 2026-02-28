from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import table_name, table_ref
from bridge_ops_automation_demo.runtime_state import load_outbox_registry, save_outbox_registry


RULESET_VERSION = "v1"


def _safe_read(engine: Engine, schema: str, name: str) -> pd.DataFrame:
    try:
        return pd.read_sql(f"SELECT * FROM {table_ref(engine, schema, name)}", engine)
    except Exception:
        return pd.DataFrame()


def _write_table(engine: Engine, output_name: str, df: pd.DataFrame) -> None:
    sql_schema, sql_name = table_name(engine, "automation", output_name)
    df.to_sql(
        name=sql_name,
        con=engine,
        schema=sql_schema,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=1000,
    )


def _log_phase(engine: Engine, phase: str, rows_affected: int, status: str, note: str = "") -> None:
    run_log_ref = table_ref(engine, "automation", "run_log")
    stmt = text(
        f"""
        INSERT INTO {run_log_ref} (phase, rows_affected, status, created_at, note)
        VALUES (:phase, :rows_affected, :status, :created_at, :note)
        """
    )
    with engine.begin() as conn:
        conn.execute(
            stmt,
            {
                "phase": phase,
                "rows_affected": int(rows_affected),
                "status": status,
                "created_at": datetime.now(timezone.utc),
                "note": note,
            },
        )


def build_invoice_exceptions(engine: Engine) -> pd.DataFrame:
    invoices = _safe_read(engine, "curated", "fact_invoice")
    orders = _safe_read(engine, "curated", "fact_work_order")

    if invoices.empty:
        return pd.DataFrame(
            columns=["invoice_id", "work_order_id", "reason", "invoice_amount", "charge_amount", "severity"]
        )

    joined = invoices.merge(
        orders[["work_order_id", "charge_amount", "status", "source"]],
        on="work_order_id",
        how="left",
    )
    joined["charge_amount"] = pd.to_numeric(joined["charge_amount"], errors="coerce").fillna(0.0)
    joined["invoice_amount"] = pd.to_numeric(joined["invoice_amount"], errors="coerce").fillna(0.0)

    missing_order = joined["source"].isna()
    overcharge = joined["charge_amount"] > 0
    overcharge = overcharge & (joined["invoice_amount"] > joined["charge_amount"] * 1.2)

    exceptions = joined[missing_order | overcharge].copy()
    if exceptions.empty:
        return pd.DataFrame(
            columns=["invoice_id", "work_order_id", "reason", "invoice_amount", "charge_amount", "severity"]
        )

    exceptions["reason"] = ""
    exceptions.loc[missing_order.loc[exceptions.index], "reason"] = "No linked work order"
    exceptions.loc[overcharge.loc[exceptions.index], "reason"] = "Invoice exceeds work-order charge by >20%"
    exceptions["severity"] = exceptions["reason"].apply(lambda x: "CRITICAL" if "No linked" in x else "HIGH")

    return exceptions[
        ["invoice_id", "work_order_id", "reason", "invoice_amount", "charge_amount", "severity"]
    ].drop_duplicates()


def build_sla_escalations(engine: Engine) -> pd.DataFrame:
    sla = _safe_read(engine, "curated", "fact_sla")
    work_orders = _safe_read(engine, "curated", "fact_work_order")

    if sla.empty:
        return pd.DataFrame(columns=["work_order_id", "days_open", "breach_level", "department", "owner_queue"])

    joined = sla.merge(work_orders[["work_order_id", "source", "status"]], on="work_order_id", how="left")
    escalations = joined[joined["is_breach"] == True].copy()  # noqa: E712
    if escalations.empty:
        return pd.DataFrame(columns=["work_order_id", "days_open", "breach_level", "department", "owner_queue"])

    escalations["department"] = escalations["source_x"].map(
        {"omo_charges": "Property Management", "hwo_charges": "Construction"}
    ).fillna("Operations")
    escalations["owner_queue"] = escalations["breach_level"].map(
        {"critical": "Director Queue", "warning": "Manager Queue"}
    ).fillna("Analyst Queue")

    return escalations[["work_order_id", "days_open", "breach_level", "department", "owner_queue"]].drop_duplicates()


def build_complaint_triage(engine: Engine) -> pd.DataFrame:
    complaints = _safe_read(engine, "curated", "fact_complaint")
    if complaints.empty:
        return pd.DataFrame(
            columns=["complaint_id", "complaint_type", "status", "assigned_department", "priority"]
        )

    status = complaints["status"].fillna("").astype(str).str.lower()
    open_mask = ~status.str.contains("closed|resolved|completed", regex=True)
    triage = complaints[open_mask].copy()

    if triage.empty:
        return pd.DataFrame(
            columns=["complaint_id", "complaint_type", "status", "assigned_department", "priority"]
        )

    ctype = triage["complaint_type"].fillna("").astype(str).str.lower()
    triage["assigned_department"] = "Property Management"
    triage.loc[ctype.str.contains("heat|water|mold|leak|plumbing", regex=True), "assigned_department"] = "Construction"
    triage.loc[ctype.str.contains("billing|invoice|payment", regex=True), "assigned_department"] = "Finance"
    triage.loc[ctype.str.contains("permit|zoning|development", regex=True), "assigned_department"] = "Land Development"

    triage["priority"] = triage["priority"].replace("", "MEDIUM").fillna("MEDIUM")

    return triage[["complaint_id", "complaint_type", "status", "assigned_department", "priority"]].drop_duplicates()


def _sync_to_crm(
    work_queue_client: Any,
    crm_client: Any,
    invoice_exceptions: pd.DataFrame,
    sla_escalations: pd.DataFrame,
    complaint_triage: pd.DataFrame,
    work_target_name: str,
    crm_target_name: str,
    outbox_registry: pd.DataFrame,
    event_client: Any | None = None,
    require_live_connectors: bool = False,
    work_queue_enabled: bool = True,
    action_limit: int = 10,
) -> tuple[list[dict], pd.DataFrame, int]:
    actions: list[dict] = []
    skipped = 0

    def _mode_to_status(result: dict) -> str:
        mode = str(result.get("mode", "")).lower()
        if mode == "live":
            return "success"
        if mode == "mock":
            if require_live_connectors:
                return "error"
            return "pending"
        return "error"

    def _normalize_result(result: dict, target: str) -> dict:
        if not isinstance(result, dict):
            return {"mode": "error", "message": f"{target} connector returned non-dict result"}
        mode = str(result.get("mode", "")).lower()
        if mode != "mock" or not require_live_connectors:
            return result
        return {
            "mode": "error",
            "message": f"Live mode required but {target} connector returned mock response",
            "original_result": result,
        }

    def _record_action(action_key: str, target: str, entity_id: str, rule_name: str, result: dict) -> None:
        nonlocal outbox_registry
        now = datetime.now(timezone.utc).isoformat()
        status = _mode_to_status(result)
        result_json = json.dumps(result, default=str)

        if outbox_registry.empty:
            outbox_registry = pd.DataFrame(
                columns=[
                    "action_key",
                    "target",
                    "entity_id",
                    "rule_name",
                    "status",
                    "attempt_count",
                    "first_seen_at",
                    "last_attempt_at",
                    "result_json",
                ]
            )

        existing = outbox_registry["action_key"] == action_key
        if existing.any():
            idx = outbox_registry[existing].index[0]
            attempts = int(outbox_registry.at[idx, "attempt_count"] or 0) + 1
            outbox_registry.at[idx, "attempt_count"] = attempts
            outbox_registry.at[idx, "status"] = status
            outbox_registry.at[idx, "last_attempt_at"] = now
            outbox_registry.at[idx, "result_json"] = result_json
            return

        outbox_registry = pd.concat(
            [
                outbox_registry,
                pd.DataFrame(
                    [
                        {
                            "action_key": action_key,
                            "target": target,
                            "entity_id": entity_id,
                            "rule_name": rule_name,
                            "status": status,
                            "attempt_count": 1,
                            "first_seen_at": now,
                            "last_attempt_at": now,
                            "result_json": result_json,
                        }
                    ]
                ),
            ],
            ignore_index=True,
        )

    def _already_completed(action_key: str) -> bool:
        if outbox_registry.empty:
            return False
        row = outbox_registry[outbox_registry["action_key"] == action_key]
        if row.empty:
            return False
        return str(row.iloc[0].get("status", "")).lower() == "success"

    invoice_actions_sent = 0
    for _, row in invoice_exceptions.iterrows():
        if invoice_actions_sent >= action_limit:
            break
        item_name = f"Invoice Exception {row['invoice_id']}"
        entity_id = str(row["invoice_id"])
        payload = {
            "text": str(row["reason"]),
            "numbers": str(row["invoice_amount"]),
        }
        if work_queue_enabled:
            action_key = f"{RULESET_VERSION}|{work_target_name}|invoice_exception|{entity_id}"
            if _already_completed(action_key):
                skipped += 1
                continue
            result = _normalize_result(
                work_queue_client.create_item(item_name=item_name, column_values=payload),
                work_target_name,
            )
            actions.append(
                {
                    "target": work_target_name,
                    "result": result,
                }
            )
            _record_action(action_key, work_target_name, entity_id, "invoice_exception", result)
            invoice_actions_sent += 1
        if event_client is not None:
            event_key = f"{RULESET_VERSION}|nodered|invoice_exception_created|{entity_id}"
            if _already_completed(event_key):
                skipped += 1
                continue
            event_result = _normalize_result(
                event_client.emit_event("invoice_exception_created", {"item_name": item_name, **payload}),
                "nodered",
            )
            actions.append(
                {
                    "target": "nodered",
                    "result": event_result,
                }
            )
            _record_action(event_key, "nodered", entity_id, "invoice_exception_event", event_result)
            if not work_queue_enabled:
                invoice_actions_sent += 1

    sla_actions_sent = 0
    for _, row in sla_escalations.iterrows():
        if sla_actions_sent >= action_limit:
            break
        entity_id = str(row["work_order_id"])
        action_key = f"{RULESET_VERSION}|{crm_target_name}|sla_escalation|{entity_id}"
        if _already_completed(action_key):
            skipped += 1
            continue
        ticket_subject = f"SLA Breach Work Order {row['work_order_id']}"
        ticket_body = (
            f"Work order has been open for {row['days_open']} days. "
            f"Breach level: {row['breach_level']}. Department: {row['department']}."
        )
        priority = "HIGH" if str(row["breach_level"]).lower() == "critical" else "MEDIUM"
        result = _normalize_result(
            crm_client.create_ticket(ticket_subject, ticket_body, priority=priority),
            crm_target_name,
        )
        actions.append(
            {
                "target": crm_target_name,
                "result": result,
            }
        )
        _record_action(action_key, crm_target_name, entity_id, "sla_escalation", result)
        sla_actions_sent += 1
        if event_client is not None:
            event_key = f"{RULESET_VERSION}|nodered|sla_escalation_created|{entity_id}"
            if _already_completed(event_key):
                skipped += 1
                continue
            event_result = _normalize_result(
                event_client.emit_event(
                    "sla_escalation_created",
                    {
                        "subject": ticket_subject,
                        "priority": priority,
                        "department": str(row["department"]),
                    },
                ),
                "nodered",
            )
            actions.append(
                {
                    "target": "nodered",
                    "result": event_result,
                }
            )
            _record_action(event_key, "nodered", entity_id, "sla_escalation_event", event_result)

    complaint_actions_sent = 0
    for _, row in complaint_triage.iterrows():
        if complaint_actions_sent >= action_limit:
            break
        item_name = f"Complaint {row['complaint_id']}"
        entity_id = str(row["complaint_id"])
        payload = {
            "text": str(row["assigned_department"]),
            "status": str(row["priority"]),
        }
        if work_queue_enabled:
            action_key = f"{RULESET_VERSION}|{work_target_name}|complaint_triage|{entity_id}"
            if _already_completed(action_key):
                skipped += 1
                continue
            result = _normalize_result(
                work_queue_client.create_item(item_name=item_name, column_values=payload),
                work_target_name,
            )
            actions.append(
                {
                    "target": work_target_name,
                    "result": result,
                }
            )
            _record_action(action_key, work_target_name, entity_id, "complaint_triage", result)
            complaint_actions_sent += 1
        if event_client is not None:
            event_key = f"{RULESET_VERSION}|nodered|complaint_triage_created|{entity_id}"
            if _already_completed(event_key):
                skipped += 1
                continue
            event_result = _normalize_result(
                event_client.emit_event("complaint_triage_created", {"item_name": item_name, **payload}),
                "nodered",
            )
            actions.append(
                {
                    "target": "nodered",
                    "result": event_result,
                }
            )
            _record_action(event_key, "nodered", entity_id, "complaint_triage_event", event_result)
            if not work_queue_enabled:
                complaint_actions_sent += 1

    return actions, outbox_registry, skipped


def _build_kpi_summary(
    work_orders: pd.DataFrame,
    invoices: pd.DataFrame,
    complaints: pd.DataFrame,
    invoice_exceptions: pd.DataFrame,
    sla_escalations: pd.DataFrame,
) -> pd.DataFrame:
    total_work_orders = len(work_orders)
    total_invoices = len(invoices)
    total_complaints = len(complaints)

    open_orders = 0
    avg_resolution_days = 0.0
    if not work_orders.empty:
        status = work_orders["status"].fillna("").astype(str).str.lower()
        open_orders = int((~status.str.contains("closed|complete|resolved|done", regex=True)).sum())

        created = pd.to_datetime(work_orders["created_at"], errors="coerce", utc=True)
        closed = pd.to_datetime(work_orders["closed_at"], errors="coerce", utc=True)
        resolved = (closed - created).dt.total_seconds() / 86400.0
        avg_resolution_days = float(resolved.dropna().mean() or 0.0)

    invoice_exception_rate = float(len(invoice_exceptions) / total_invoices) if total_invoices else 0.0
    sla_breach_rate = float(len(sla_escalations) / total_work_orders) if total_work_orders else 0.0

    estimated_hours_saved_per_week = (
        len(invoice_exceptions) * 0.25 + len(sla_escalations) * 0.2 + len(complaints.head(200)) * 0.05
    )

    return pd.DataFrame(
        [
            {
                "kpi_generated_at": datetime.now(timezone.utc),
                "total_work_orders": total_work_orders,
                "open_work_orders": open_orders,
                "total_invoices": total_invoices,
                "total_complaints": total_complaints,
                "invoice_exception_rate": round(invoice_exception_rate, 4),
                "sla_breach_rate": round(sla_breach_rate, 4),
                "avg_resolution_days": round(avg_resolution_days, 2),
                "estimated_hours_saved_per_week": round(float(estimated_hours_saved_per_week), 2),
            }
        ]
    )


def _extract_dead_letter_actions(crm_actions: list[dict], run_id: str) -> pd.DataFrame:
    rows: list[dict] = []
    for idx, action in enumerate(crm_actions):
        target = str(action.get("target", "unknown"))
        result = action.get("result", {})
        if not isinstance(result, dict):
            continue
        mode = str(result.get("mode", "")).lower()
        if mode != "error":
            continue
        rows.append(
            {
                "run_id": run_id,
                "action_index": idx,
                "target": target,
                "error_message": str(result.get("message") or result.get("payload") or "Unknown connector error"),
                "status_code": str(result.get("status_code", "")),
                "result_json": json.dumps(result, default=str),
                "retry_status": "pending",
                "created_at": datetime.now(timezone.utc),
            }
        )
    if not rows:
        return pd.DataFrame(
            columns=[
                "run_id",
                "action_index",
                "target",
                "error_message",
                "status_code",
                "result_json",
                "retry_status",
                "created_at",
            ]
        )
    return pd.DataFrame(rows)


def run_automations(
    engine: Engine,
    work_queue_client: Any,
    crm_client: Any,
    output_dir: Path,
    work_target_name: str = "work_queue",
    crm_target_name: str = "crm",
    event_client: Any | None = None,
    run_id: str = "",
    require_live_connectors: bool = False,
    work_queue_enabled: bool = True,
    action_limit: int = 10,
) -> dict[str, int]:
    output_dir.mkdir(parents=True, exist_ok=True)

    work_orders = _safe_read(engine, "curated", "fact_work_order")
    invoices = _safe_read(engine, "curated", "fact_invoice")
    complaints = _safe_read(engine, "curated", "fact_complaint")

    invoice_exceptions = build_invoice_exceptions(engine)
    sla_escalations = build_sla_escalations(engine)
    complaint_triage = build_complaint_triage(engine)

    _write_table(engine, "invoice_exceptions", invoice_exceptions)
    _write_table(engine, "sla_escalations", sla_escalations)
    _write_table(engine, "complaint_triage", complaint_triage)

    outbox_registry = load_outbox_registry(engine)
    crm_actions, outbox_registry, skipped_actions = _sync_to_crm(
        work_queue_client=work_queue_client,
        crm_client=crm_client,
        invoice_exceptions=invoice_exceptions,
        sla_escalations=sla_escalations,
        complaint_triage=complaint_triage,
        work_target_name=work_target_name,
        crm_target_name=crm_target_name,
        outbox_registry=outbox_registry,
        event_client=event_client,
        require_live_connectors=require_live_connectors,
        work_queue_enabled=work_queue_enabled,
        action_limit=action_limit,
    )
    save_outbox_registry(engine, outbox_registry)
    crm_log = pd.DataFrame(crm_actions)
    if crm_log.empty:
        crm_log = pd.DataFrame(columns=["target", "result"])
    else:
        crm_log["result"] = crm_log["result"].apply(lambda x: json.dumps(x, default=str))
    _write_table(engine, "crm_sync_log", crm_log)

    dead_letter = _extract_dead_letter_actions(crm_actions, run_id=run_id)
    _write_table(engine, "dead_letter_actions", dead_letter)

    kpi_summary = _build_kpi_summary(
        work_orders=work_orders,
        invoices=invoices,
        complaints=complaints,
        invoice_exceptions=invoice_exceptions,
        sla_escalations=sla_escalations,
    )
    _write_table(engine, "kpi_summary", kpi_summary)

    invoice_exceptions.to_csv(output_dir / "invoice_exceptions.csv", index=False)
    sla_escalations.to_csv(output_dir / "sla_escalations.csv", index=False)
    complaint_triage.to_csv(output_dir / "complaint_triage.csv", index=False)
    kpi_summary.to_csv(output_dir / "kpi_summary.csv", index=False)
    crm_log.to_csv(output_dir / "crm_sync_log.csv", index=False)
    dead_letter.to_csv(output_dir / "dead_letter_actions.csv", index=False)

    _log_phase(engine, "automations", len(invoice_exceptions) + len(sla_escalations), "success")

    return {
        "invoice_exceptions": len(invoice_exceptions),
        "sla_escalations": len(sla_escalations),
        "complaint_triage": len(complaint_triage),
        "crm_actions": len(crm_log),
        "crm_actions_skipped_idempotent": skipped_actions,
        "dead_letter_actions": len(dead_letter),
        "kpi_rows": len(kpi_summary),
    }
