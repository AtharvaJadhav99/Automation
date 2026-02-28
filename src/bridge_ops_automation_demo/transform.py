from __future__ import annotations

import re
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import is_postgres, table_name, table_ref


def _load_raw_table(engine: Engine, table_name: str) -> pd.DataFrame:
    try:
        return pd.read_sql(f"SELECT * FROM {table_ref(engine, 'raw', table_name)}", engine)
    except Exception:
        return pd.DataFrame()


def _pick_column(columns: list[str], candidates: list[str]) -> str | None:
    def _canon(value: str) -> str:
        return re.sub(r"[^a-z0-9]+", "", str(value).lower())

    lower: dict[str, str] = {}
    for col in columns:
        key = _canon(col)
        if key and key not in lower:
            lower[key] = col

    for cand in candidates:
        key = _canon(cand)
        if key in lower:
            return lower[key]
    return None


def _to_datetime(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce", utc=True)


def _to_numeric(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


def _build_dim_property(dwelling: pd.DataFrame, complaints: pd.DataFrame, sr311: pd.DataFrame) -> pd.DataFrame:
    if dwelling.empty and complaints.empty and sr311.empty:
        return pd.DataFrame(columns=["property_id", "borough", "zip_code", "address", "source"])

    frames: list[pd.DataFrame] = []

    for source_name, df in [
        ("dwelling_registrations", dwelling),
        ("housing_complaints", complaints),
        ("service_requests_311", sr311),
    ]:
        if df.empty:
            continue

        cols = list(df.columns)
        property_col = _pick_column(cols, ["bin", "bbl", "propertyid", "property_id", "buildingid", "building_id"])
        borough_col = _pick_column(cols, ["borough", "boro"])
        zip_col = _pick_column(cols, ["zipcode", "zip", "zip_code", "postal_code"])
        address_col = _pick_column(cols, ["house_number", "street_name", "address", "full_address"])

        if property_col is None:
            continue

        prop = pd.DataFrame(
            {
                "property_id": df[property_col].astype(str),
                "borough": df[borough_col].astype(str) if borough_col else "",
                "zip_code": df[zip_col].astype(str) if zip_col else "",
                "address": df[address_col].astype(str) if address_col else "",
                "source": source_name,
            }
        )
        frames.append(prop)

    if not frames:
        return pd.DataFrame(columns=["property_id", "borough", "zip_code", "address", "source"])

    out = pd.concat(frames, ignore_index=True)
    out = out[out["property_id"].str.strip() != ""]
    return out.drop_duplicates(subset=["property_id"], keep="first")


def _work_order_frame(df: pd.DataFrame, source: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(
            columns=[
                "work_order_id",
                "property_id",
                "created_at",
                "closed_at",
                "status",
                "vendor",
                "charge_amount",
                "source",
            ]
        )

    cols = list(df.columns)
    id_col = _pick_column(
        cols,
        [
            "work_order_id",
            "order_number",
            "order_no",
            "job_number",
            "id",
            "complaintid",
            "omonumber",
            "hwonumber",
            "omoid",
            "hwoid",
        ],
    )
    property_col = _pick_column(cols, ["bbl", "bin", "property_id", "building_id", "buildingid"])
    created_col = _pick_column(
        cols,
        [
            "created_date",
            "created_datetime",
            "date_entered",
            "open_date",
            "issue_date",
            "omocreatedate",
            "hwocreatedate",
            "invoicedate",
        ],
    )
    closed_col = _pick_column(
        cols,
        [
            "closed_date",
            "completion_date",
            "date_closed",
            "resolved_date",
            "job_end_date",
            "completed_date",
            "completiondate",
        ],
    )
    status_col = _pick_column(
        cols,
        ["status", "work_status", "current_status", "resolution_status", "omostatusreason", "hwostatusreason", "lifecycle"],
    )
    vendor_col = _pick_column(cols, ["vendor", "vendor_name", "contractor", "supplier_name"])
    amount_col = _pick_column(
        cols,
        [
            "charge_amount",
            "amount",
            "total_amount",
            "cost",
            "invoice_amount",
            "charge",
            "omoawardamount",
            "hwoapprovedamount",
            "invoicebillamount",
            "invoicepayamount",
            "chargeamount",
        ],
    )

    fallback_id = pd.Series(range(1, len(df) + 1)).astype(str)

    out = pd.DataFrame(
        {
            "work_order_id": df[id_col].astype(str) if id_col else fallback_id,
            "property_id": df[property_col].astype(str) if property_col else "",
            "created_at": _to_datetime(df[created_col]) if created_col else pd.NaT,
            "closed_at": _to_datetime(df[closed_col]) if closed_col else pd.NaT,
            "status": df[status_col].astype(str) if status_col else "",
            "vendor": df[vendor_col].astype(str) if vendor_col else "",
            "charge_amount": _to_numeric(df[amount_col]) if amount_col else 0.0,
            "source": source,
        }
    )
    return out


def _build_fact_work_order(omo: pd.DataFrame, hwo: pd.DataFrame) -> pd.DataFrame:
    out = pd.concat(
        [_work_order_frame(omo, "omo_charges"), _work_order_frame(hwo, "hwo_charges")],
        ignore_index=True,
    )
    out["work_order_id"] = out["work_order_id"].fillna("unknown").astype(str)
    out["status"] = out["status"].fillna("")
    out["charge_amount"] = out["charge_amount"].fillna(0.0)
    return out.drop_duplicates(subset=["source", "work_order_id"], keep="first")


def _build_fact_invoice(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame(
            columns=[
                "invoice_id",
                "work_order_id",
                "invoice_date",
                "invoice_amount",
                "vendor",
                "invoice_status",
            ]
        )

    cols = list(df.columns)
    invoice_id_col = _pick_column(
        cols,
        ["invoice_id", "invoice_number", "invoice_no", "id", "invoiceid", "invoicesequenceid", "unique_key"],
    )
    wo_col = _pick_column(
        cols,
        ["work_order_id", "order_number", "order_no", "job_number", "omo_id", "omonumber", "hwonumber", "omoid", "hwoid"],
    )
    date_col = _pick_column(cols, ["invoice_date", "date", "bill_date", "created_date", "invoicedate"])
    amount_col = _pick_column(
        cols,
        ["invoice_amount", "amount", "total_amount", "charge_amount", "cost", "invoicebillamount", "invoicepayamount", "chargeamount"],
    )
    vendor_col = _pick_column(cols, ["vendor", "vendor_name", "supplier", "contractor"])
    status_col = _pick_column(cols, ["status", "invoice_status", "payment_status", "invoicestatus"])

    fallback_id = pd.Series(range(1, len(df) + 1)).astype(str)

    out = pd.DataFrame(
        {
            "invoice_id": df[invoice_id_col].astype(str) if invoice_id_col else fallback_id,
            "work_order_id": df[wo_col].astype(str) if wo_col else "",
            "invoice_date": _to_datetime(df[date_col]) if date_col else pd.NaT,
            "invoice_amount": _to_numeric(df[amount_col]) if amount_col else 0.0,
            "vendor": df[vendor_col].astype(str) if vendor_col else "",
            "invoice_status": df[status_col].astype(str) if status_col else "",
        }
    )
    out["invoice_amount"] = out["invoice_amount"].fillna(0.0)
    return out.drop_duplicates(subset=["invoice_id"], keep="first")


def _build_fact_complaint(complaints: pd.DataFrame, sr311: pd.DataFrame) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for source_name, df in [("housing_complaints", complaints), ("service_requests_311", sr311)]:
        if df.empty:
            continue
        cols = list(df.columns)
        id_col = _pick_column(cols, ["complaint_id", "unique_key", "complaintid", "id"])
        property_col = _pick_column(cols, ["bin", "bbl", "property_id", "building_id", "buildingid"])
        created_col = _pick_column(cols, ["created_date", "created_datetime", "date_entered", "open_date"])
        closed_col = _pick_column(cols, ["closed_date", "resolution_action_updated_date", "resolved_date"])
        status_col = _pick_column(cols, ["status", "current_status", "resolution_description"])
        type_col = _pick_column(cols, ["complaint_type", "problem", "descriptor", "category"])
        priority_col = _pick_column(cols, ["priority", "urgency", "severity"])

        fallback_id = pd.Series(range(1, len(df) + 1)).astype(str)
        item = pd.DataFrame(
            {
                "complaint_id": df[id_col].astype(str) if id_col else fallback_id,
                "property_id": df[property_col].astype(str) if property_col else "",
                "created_at": _to_datetime(df[created_col]) if created_col else pd.NaT,
                "closed_at": _to_datetime(df[closed_col]) if closed_col else pd.NaT,
                "status": df[status_col].astype(str) if status_col else "",
                "complaint_type": df[type_col].astype(str) if type_col else "",
                "priority": df[priority_col].astype(str) if priority_col else "",
                "source": source_name,
            }
        )
        frames.append(item)

    if not frames:
        return pd.DataFrame(
            columns=[
                "complaint_id",
                "property_id",
                "created_at",
                "closed_at",
                "status",
                "complaint_type",
                "priority",
                "source",
            ]
        )

    out = pd.concat(frames, ignore_index=True)
    return out.drop_duplicates(subset=["source", "complaint_id"], keep="first")


def _build_sla_events(fact_work_order: pd.DataFrame, sla_days: int) -> pd.DataFrame:
    if fact_work_order.empty:
        return pd.DataFrame(
            columns=[
                "work_order_id",
                "source",
                "days_open",
                "status",
                "is_breach",
                "breach_level",
                "evaluated_at",
            ]
        )

    now = pd.Timestamp.now(tz="UTC")
    created = _to_datetime(fact_work_order["created_at"])
    closed = _to_datetime(fact_work_order["closed_at"])
    effective_close = closed.fillna(now)
    days_open = (effective_close - created).dt.total_seconds() / 86400.0
    days_open = days_open.fillna(0).clip(lower=0)

    status_lower = fact_work_order["status"].fillna("").str.lower()
    is_closed = status_lower.str.contains("closed|complete|resolved|done", regex=True)
    is_breach = (days_open > sla_days) & (~is_closed)

    breach_level = pd.Series("on_track", index=fact_work_order.index)
    breach_level[is_breach & (days_open <= sla_days * 2)] = "warning"
    breach_level[is_breach & (days_open > sla_days * 2)] = "critical"

    return pd.DataFrame(
        {
            "work_order_id": fact_work_order["work_order_id"],
            "source": fact_work_order["source"],
            "days_open": days_open.round(2),
            "status": fact_work_order["status"],
            "is_breach": is_breach,
            "breach_level": breach_level,
            "evaluated_at": datetime.now(timezone.utc),
        }
    )


def _write_curated(engine: Engine, model_name: str, df: pd.DataFrame) -> None:
    sql_schema, sql_name = table_name(engine, "curated", model_name)
    df.to_sql(
        name=sql_name,
        con=engine,
        schema=sql_schema,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=2000,
    )


def run_transformations(engine: Engine, sla_days: int) -> dict[str, int]:
    omo = _load_raw_table(engine, "omo_charges")
    hwo = _load_raw_table(engine, "hwo_charges")
    invoices = _load_raw_table(engine, "omo_invoices")
    dwelling = _load_raw_table(engine, "dwelling_registrations")
    complaints = _load_raw_table(engine, "housing_complaints")
    sr311 = _load_raw_table(engine, "service_requests_311")

    dim_property = _build_dim_property(dwelling, complaints, sr311)
    fact_work_order = _build_fact_work_order(omo, hwo)
    fact_invoice = _build_fact_invoice(invoices)
    fact_complaint = _build_fact_complaint(complaints, sr311)
    fact_sla = _build_sla_events(fact_work_order, sla_days=sla_days)

    _write_curated(engine, "dim_property", dim_property)
    _write_curated(engine, "fact_work_order", fact_work_order)
    _write_curated(engine, "fact_invoice", fact_invoice)
    _write_curated(engine, "fact_complaint", fact_complaint)
    _write_curated(engine, "fact_sla", fact_sla)

    run_log_ref = table_ref(engine, "automation", "run_log")
    if is_postgres(engine):
        run_log_ddl = """
        CREATE TABLE IF NOT EXISTS {run_log_ref} (
            id BIGSERIAL PRIMARY KEY,
            phase TEXT NOT NULL,
            rows_affected BIGINT NOT NULL,
            status TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL,
            note TEXT
        )
        """.format(run_log_ref=run_log_ref)
    else:
        run_log_ddl = """
        CREATE TABLE IF NOT EXISTS {run_log_ref} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            phase TEXT NOT NULL,
            rows_affected INTEGER NOT NULL,
            status TEXT NOT NULL,
            created_at TEXT NOT NULL,
            note TEXT
        )
        """.format(run_log_ref=run_log_ref)
    with engine.begin() as conn:
        conn.execute(text(run_log_ddl))

    return {
        "dim_property": len(dim_property),
        "fact_work_order": len(fact_work_order),
        "fact_invoice": len(fact_invoice),
        "fact_complaint": len(fact_complaint),
        "fact_sla": len(fact_sla),
    }
