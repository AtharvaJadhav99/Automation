from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy.engine import Engine

from property_automation_demo.db import table_ref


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


def _top_counts(df: pd.DataFrame, column: str, top_n: int = 8) -> list[dict]:
    if df.empty or column not in df.columns:
        return []
    series = df[column].fillna("Unknown").astype(str).str.strip().replace("", "Unknown")
    grouped = series.value_counts().head(top_n)
    return [{"label": str(idx), "value": int(val)} for idx, val in grouped.items()]


def _render_bar_list(rows: list[dict]) -> str:
    if not rows:
        return "<p class='muted'>No rows available.</p>"
    max_value = max(r["value"] for r in rows) or 1
    parts: list[str] = []
    for row in rows:
        pct = int((row["value"] / max_value) * 100)
        parts.append(
            f"""
            <div class="bar-row">
              <div class="bar-label">{row["label"]}</div>
              <div class="bar-wrap"><div class="bar-fill" style="width:{pct}%"></div></div>
              <div class="bar-value">{row["value"]}</div>
            </div>
            """
        )
    return "\n".join(parts)


def _table_html(df: pd.DataFrame, limit: int = 10) -> str:
    if df.empty:
        return "<p class='muted'>No rows available.</p>"
    safe = df.head(limit).copy()
    return safe.to_html(index=False, classes="data-table", border=0, justify="left")


def generate_dashboard_assets(engine: Engine, output_dir: Path) -> dict[str, int]:
    dashboard_dir = output_dir / "dashboard"
    dashboard_dir.mkdir(parents=True, exist_ok=True)

    kpi = _read_table(engine, "automation", "kpi_summary")
    invoice = _read_table(engine, "automation", "invoice_exceptions")
    sla = _read_table(engine, "automation", "sla_escalations")
    triage = _read_table(engine, "automation", "complaint_triage")

    kpi_row = kpi.iloc[0].to_dict() if not kpi.empty else {}
    kpi_cards = {
        "total_work_orders": int(_to_float(kpi_row.get("total_work_orders"))),
        "invoice_exception_rate": round(_to_float(kpi_row.get("invoice_exception_rate")) * 100, 2),
        "sla_breach_rate": round(_to_float(kpi_row.get("sla_breach_rate")) * 100, 2),
        "estimated_hours_saved_per_week": round(_to_float(kpi_row.get("estimated_hours_saved_per_week")), 2),
    }

    departments = _top_counts(sla, "department")
    complaint_depts = _top_counts(triage, "assigned_department")
    invoice_severity = _top_counts(invoice, "severity")
    invoice_table_cols = [c for c in ["invoice_id", "reason", "severity"] if c in invoice.columns]
    invoice_table = invoice[invoice_table_cols] if invoice_table_cols else pd.DataFrame()

    dashboard_payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "kpi_cards": kpi_cards,
        "charts": {
            "sla_by_department": departments,
            "complaint_triage_by_department": complaint_depts,
            "invoice_exceptions_by_severity": invoice_severity,
        },
    }
    (dashboard_dir / "metrics.json").write_text(json.dumps(dashboard_payload, indent=2), encoding="utf-8")

    html = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Property Ops Automation Dashboard</title>
  <style>
    :root {{
      --bg: #f8f6f4;
      --card: #ffffff;
      --ink: #1f1b18;
      --muted: #6f645b;
      --red: #a32020;
      --red-soft: #e26d5c;
      --line: #e9ddd3;
    }}
    body {{
      margin: 0;
      font-family: "Avenir Next", "Segoe UI", sans-serif;
      color: var(--ink);
      background: radial-gradient(circle at top right, #ffe9df 0%, var(--bg) 45%);
    }}
    .wrap {{
      max-width: 1200px;
      margin: 24px auto;
      padding: 0 16px 24px;
    }}
    .hero {{
      background: linear-gradient(120deg, #481212, #8d1d1d, #d85f4f);
      color: #fff8f6;
      border-radius: 16px;
      padding: 18px 20px;
      box-shadow: 0 14px 28px rgba(50, 20, 20, 0.18);
    }}
    .hero h1 {{ margin: 0 0 6px; font-size: 26px; }}
    .hero p {{ margin: 0; opacity: 0.95; }}
    .grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 12px;
      margin-top: 14px;
    }}
    .card {{
      background: var(--card);
      border: 1px solid var(--line);
      border-radius: 12px;
      padding: 14px;
    }}
    .kpi-title {{
      color: var(--muted);
      font-size: 12px;
      letter-spacing: 0.3px;
      text-transform: uppercase;
    }}
    .kpi-value {{
      font-size: 30px;
      margin-top: 8px;
      font-weight: 700;
      color: var(--red);
    }}
    .section-title {{
      margin: 20px 0 8px;
      font-size: 14px;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.5px;
    }}
    .bar-row {{
      display: grid;
      grid-template-columns: 220px 1fr 64px;
      gap: 8px;
      align-items: center;
      margin: 8px 0;
    }}
    .bar-label {{
      font-size: 13px;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }}
    .bar-wrap {{
      height: 12px;
      border-radius: 8px;
      background: #f3e3db;
      overflow: hidden;
    }}
    .bar-fill {{
      height: 100%;
      border-radius: 8px;
      background: linear-gradient(90deg, var(--red), var(--red-soft));
    }}
    .bar-value {{
      text-align: right;
      font-weight: 600;
      color: var(--red);
      font-size: 12px;
    }}
    .muted {{
      color: var(--muted);
      font-size: 13px;
    }}
    .data-table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 12px;
      background: #fff;
      border: 1px solid var(--line);
      border-radius: 8px;
      overflow: hidden;
      display: block;
      max-width: 100%;
      overflow-x: auto;
    }}
    .data-table th, .data-table td {{
      padding: 7px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      white-space: nowrap;
    }}
    .data-table th {{
      background: #fdf3ee;
      color: #633;
      position: sticky;
      top: 0;
    }}
  </style>
</head>
<body>
  <div class="wrap">
    <div class="hero">
      <h1>Property Ops Automation Dashboard</h1>
      <p>Production-style finance and operations control panel. Generated: {dashboard_payload["generated_at"]}</p>
    </div>

    <div class="grid">
      <div class="card"><div class="kpi-title">Total Work Orders</div><div class="kpi-value">{kpi_cards["total_work_orders"]}</div></div>
      <div class="card"><div class="kpi-title">Invoice Exception Rate</div><div class="kpi-value">{kpi_cards["invoice_exception_rate"]}%</div></div>
      <div class="card"><div class="kpi-title">SLA Breach Rate</div><div class="kpi-value">{kpi_cards["sla_breach_rate"]}%</div></div>
      <div class="card"><div class="kpi-title">Hours Saved / Week</div><div class="kpi-value">{kpi_cards["estimated_hours_saved_per_week"]}</div></div>
    </div>

    <div class="grid">
      <div class="card">
        <div class="section-title">SLA Escalations by Department</div>
        {_render_bar_list(departments)}
      </div>
      <div class="card">
        <div class="section-title">Complaint Triage by Department</div>
        {_render_bar_list(complaint_depts)}
      </div>
    </div>

    <div class="grid">
      <div class="card">
        <div class="section-title">Invoice Exceptions by Severity</div>
        {_render_bar_list(invoice_severity)}
      </div>
      <div class="card">
        <div class="section-title">Recent Invoice Exceptions</div>
        {_table_html(invoice_table, limit=12)}
      </div>
    </div>
  </div>
</body>
</html>
"""
    (dashboard_dir / "index.html").write_text(html, encoding="utf-8")

    return {
        "dashboard_index_html": 1,
        "dashboard_metrics_json": 1,
    }
