from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import table_ref


RAW_TABLES = [
    "omo_charges",
    "omo_invoices",
    "hwo_charges",
    "dwelling_registrations",
    "housing_complaints",
    "service_requests_311",
]

CURATED_TABLES = [
    "dim_property",
    "fact_work_order",
    "fact_invoice",
    "fact_complaint",
    "fact_sla",
]


def _safe_read(engine: Engine, schema: str, table: str) -> pd.DataFrame:
    try:
        return pd.read_sql(f"SELECT * FROM {table_ref(engine, schema, table)}", engine)
    except Exception:
        return pd.DataFrame()


def _add_check(
    checks: list[dict[str, Any]],
    check_id: str,
    severity: str,
    passed: bool,
    metric_value: Any,
    threshold: str,
    details: str,
) -> None:
    checks.append(
        {
            "check_id": check_id,
            "severity": severity,
            "passed": bool(passed),
            "metric_value": metric_value,
            "threshold": threshold,
            "details": details,
        }
    )


def run_data_quality_checks(
    engine: Engine,
    output_dir: Path,
    strict_mode: bool,
    max_null_ratio: float = 0.20,
) -> dict[str, Any]:
    monitoring_dir = output_dir / "monitoring"
    monitoring_dir.mkdir(parents=True, exist_ok=True)

    checks: list[dict[str, Any]] = []

    raw_frames = {name: _safe_read(engine, "raw", name) for name in RAW_TABLES}
    curated_frames = {name: _safe_read(engine, "curated", name) for name in CURATED_TABLES}

    for name, df in raw_frames.items():
        _add_check(
            checks,
            check_id=f"raw_row_count_{name}",
            severity="error",
            passed=not df.empty,
            metric_value=int(len(df)),
            threshold="> 0",
            details=f"Raw table raw.{name} must have rows.",
        )

    for name, df in curated_frames.items():
        _add_check(
            checks,
            check_id=f"curated_row_count_{name}",
            severity="error",
            passed=not df.empty,
            metric_value=int(len(df)),
            threshold="> 0",
            details=f"Curated table curated.{name} must have rows.",
        )

    work_orders = curated_frames.get("fact_work_order", pd.DataFrame())
    invoices = curated_frames.get("fact_invoice", pd.DataFrame())
    complaints = curated_frames.get("fact_complaint", pd.DataFrame())
    sla = curated_frames.get("fact_sla", pd.DataFrame())

    if not work_orders.empty:
        dup_count = int(work_orders.duplicated(subset=["source", "work_order_id"]).sum())
        _add_check(
            checks,
            check_id="uniq_fact_work_order",
            severity="error",
            passed=dup_count == 0,
            metric_value=dup_count,
            threshold="= 0 duplicates",
            details="fact_work_order must be unique by (source, work_order_id).",
        )

    if not invoices.empty:
        dup_count = int(invoices.duplicated(subset=["invoice_id"]).sum())
        _add_check(
            checks,
            check_id="uniq_fact_invoice",
            severity="error",
            passed=dup_count == 0,
            metric_value=dup_count,
            threshold="= 0 duplicates",
            details="fact_invoice must be unique by invoice_id.",
        )

    if not complaints.empty:
        dup_count = int(complaints.duplicated(subset=["source", "complaint_id"]).sum())
        _add_check(
            checks,
            check_id="uniq_fact_complaint",
            severity="warning",
            passed=dup_count == 0,
            metric_value=dup_count,
            threshold="= 0 duplicates",
            details="fact_complaint should be unique by (source, complaint_id).",
        )

    required_null_checks: list[tuple[str, pd.DataFrame, list[tuple[str, str, float]]]] = [
        ("fact_work_order", work_orders, [("work_order_id", "error", max_null_ratio), ("created_at", "error", max_null_ratio), ("source", "error", max_null_ratio)]),
        ("fact_invoice", invoices, [("invoice_id", "error", max_null_ratio), ("work_order_id", "error", max_null_ratio), ("invoice_amount", "error", max_null_ratio)]),
        ("fact_complaint", complaints, [("complaint_id", "error", max_null_ratio), ("property_id", "error", max_null_ratio), ("created_at", "warning", 0.50)]),
        ("fact_sla", sla, [("work_order_id", "error", max_null_ratio), ("days_open", "error", max_null_ratio)]),
    ]

    for model_name, frame, col_specs in required_null_checks:
        if frame.empty:
            continue
        for col, severity, threshold_value in col_specs:
            if col not in frame.columns:
                _add_check(
                    checks,
                    check_id=f"col_exists_{model_name}_{col}",
                    severity=severity,
                    passed=False,
                    metric_value="missing",
                    threshold="column exists",
                    details=f"Required column {col} missing in {model_name}.",
                )
                continue
            null_ratio = float(frame[col].isna().mean())
            _add_check(
                checks,
                check_id=f"null_ratio_{model_name}_{col}",
                severity=severity,
                passed=null_ratio <= threshold_value,
                metric_value=round(null_ratio, 4),
                threshold=f"<= {threshold_value:.2f}",
                details=f"Null ratio for {model_name}.{col}.",
            )

    if not sla.empty and not work_orders.empty:
        sla_rows = int(len(sla))
        wo_rows = int(len(work_orders))
        _add_check(
            checks,
            check_id="row_match_fact_sla_to_work_order",
            severity="warning",
            passed=sla_rows == wo_rows,
            metric_value=f"{sla_rows}/{wo_rows}",
            threshold="same row count",
            details="fact_sla rows should generally match fact_work_order rows.",
        )

    newest_ingest = None
    for df in raw_frames.values():
        if df.empty or "_ingested_at" not in df.columns:
            continue
        series = pd.to_datetime(df["_ingested_at"], errors="coerce", utc=True).dropna()
        if series.empty:
            continue
        cand = series.max()
        if newest_ingest is None or cand > newest_ingest:
            newest_ingest = cand

    if newest_ingest is not None:
        age_hours = float((datetime.now(timezone.utc) - newest_ingest.to_pydatetime()).total_seconds() / 3600.0)
        _add_check(
            checks,
            check_id="data_freshness_hours",
            severity="warning",
            passed=age_hours <= 48.0,
            metric_value=round(age_hours, 2),
            threshold="<= 48.0 hours",
            details="Most recent ingestion timestamp freshness.",
        )

    check_df = pd.DataFrame(checks)
    check_df.to_csv(monitoring_dir / "data_quality_report.csv", index=False)

    errors = int(((check_df["severity"] == "error") & (~check_df["passed"])).sum()) if not check_df.empty else 0
    warnings = int(((check_df["severity"] == "warning") & (~check_df["passed"])).sum()) if not check_df.empty else 0
    failed = int((~check_df["passed"]).sum()) if not check_df.empty else 0
    passed = int(check_df["passed"].sum()) if not check_df.empty else 0

    summary: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "strict_mode": bool(strict_mode),
        "max_null_ratio": float(max_null_ratio),
        "checks_total": int(len(check_df)),
        "checks_passed": passed,
        "checks_failed": failed,
        "errors": errors,
        "warnings": warnings,
        "status": "pass" if failed == 0 else ("warning" if errors == 0 else "fail"),
    }

    (monitoring_dir / "data_quality_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")

    if strict_mode and errors > 0:
        raise RuntimeError(
            "Data quality strict mode failed. See outputs/monitoring/data_quality_report.csv for details."
        )

    return summary
