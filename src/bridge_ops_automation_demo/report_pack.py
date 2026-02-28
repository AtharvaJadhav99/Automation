from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import table_ref


def _read_table(engine: Engine, schema: str, table: str) -> pd.DataFrame:
    try:
        return pd.read_sql(f"SELECT * FROM {table_ref(engine, schema, table)}", engine)
    except Exception:
        return pd.DataFrame()


def _to_float(value: object) -> float:
    try:
        return float(value)
    except Exception:
        return 0.0


def generate_recurring_reports(engine: Engine, output_dir: Path) -> dict[str, int]:
    reports_dir = output_dir / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    invoice_exceptions = _read_table(engine, "automation", "invoice_exceptions")
    sla_escalations = _read_table(engine, "automation", "sla_escalations")
    complaint_triage = _read_table(engine, "automation", "complaint_triage")
    kpi_summary = _read_table(engine, "automation", "kpi_summary")

    generated_at = datetime.now(timezone.utc)

    finance_total = len(invoice_exceptions)
    high_severity = 0
    exception_amount_sum = 0.0
    if not invoice_exceptions.empty:
        if "severity" in invoice_exceptions.columns:
            high_severity = int(
                invoice_exceptions["severity"].astype(str).str.upper().isin(["HIGH", "CRITICAL"]).sum()
            )
        if "invoice_amount" in invoice_exceptions.columns:
            exception_amount_sum = float(pd.to_numeric(invoice_exceptions["invoice_amount"], errors="coerce").fillna(0).sum())

    finance_report = pd.DataFrame(
        [
            {
                "report_generated_at": generated_at,
                "total_invoice_exceptions": finance_total,
                "high_or_critical_exceptions": high_severity,
                "exception_amount_sum": round(exception_amount_sum, 2),
                "control_recommendation": "Review top 25 exception invoices and enforce 2-step approval for >20% variance",
            }
        ]
    )
    finance_report.to_csv(reports_dir / "finance_weekly_report.csv", index=False)

    total_escalations = len(sla_escalations)
    critical_escalations = 0
    avg_days_open_breach = 0.0
    if not sla_escalations.empty:
        if "breach_level" in sla_escalations.columns:
            critical_escalations = int(sla_escalations["breach_level"].astype(str).str.lower().eq("critical").sum())
        if "days_open" in sla_escalations.columns:
            avg_days_open_breach = float(pd.to_numeric(sla_escalations["days_open"], errors="coerce").fillna(0).mean())

    ops_report = pd.DataFrame(
        [
            {
                "report_generated_at": generated_at,
                "total_sla_escalations": total_escalations,
                "critical_sla_escalations": critical_escalations,
                "avg_days_open_for_breach": round(avg_days_open_breach, 2),
                "total_open_complaint_triage": len(complaint_triage),
                "operational_recommendation": "Escalate critical work orders to Director Queue and rebalance technician assignments",
            }
        ]
    )
    ops_report.to_csv(reports_dir / "operations_weekly_report.csv", index=False)

    kpi_row = {}
    if not kpi_summary.empty:
        kpi_row = kpi_summary.iloc[0].to_dict()

    roi_report = pd.DataFrame(
        [
            {
                "report_generated_at": generated_at,
                "invoice_exception_rate": _to_float(kpi_row.get("invoice_exception_rate")),
                "sla_breach_rate": _to_float(kpi_row.get("sla_breach_rate")),
                "estimated_hours_saved_per_week": _to_float(kpi_row.get("estimated_hours_saved_per_week")),
                "automation_maturity": "Level 2 - cross-functional automations active",
            }
        ]
    )
    roi_report.to_csv(reports_dir / "executive_roi_report.csv", index=False)

    summary_md = f"""# Recurring Report Pack

Generated at: {generated_at.isoformat()}

## Finance
- Invoice exceptions: {finance_total}
- High/Critical exceptions: {high_severity}
- Exception amount sum: {round(exception_amount_sum, 2)}

## Operations
- SLA escalations: {total_escalations}
- Critical SLA escalations: {critical_escalations}
- Avg days open (breach): {round(avg_days_open_breach, 2)}
- Open complaints in triage: {len(complaint_triage)}

## Executive ROI
- Invoice exception rate: {round(_to_float(kpi_row.get('invoice_exception_rate')), 4)}
- SLA breach rate: {round(_to_float(kpi_row.get('sla_breach_rate')), 4)}
- Estimated hours saved/week: {round(_to_float(kpi_row.get('estimated_hours_saved_per_week')), 2)}
"""
    (reports_dir / "report_pack_summary.md").write_text(summary_md, encoding="utf-8")

    return {
        "finance_weekly_report": len(finance_report),
        "operations_weekly_report": len(ops_report),
        "executive_roi_report": len(roi_report),
        "report_pack_summary": 1,
    }
