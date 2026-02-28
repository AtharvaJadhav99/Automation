from __future__ import annotations

import re
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import is_postgres, table_name, table_ref
from bridge_ops_automation_demo.datasets import DATASETS, DatasetSpec, fetch_dataset


def _to_snake(name: str) -> str:
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", str(name).strip().lower())
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned or "column"


def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    used: dict[str, int] = {}
    new_cols: list[str] = []
    for col in df.columns:
        base = _to_snake(col)
        idx = used.get(base, 0)
        used[base] = idx + 1
        new_cols.append(base if idx == 0 else f"{base}_{idx}")
    out = df.copy()
    out.columns = new_cols
    return out


def _ensure_ingestion_log(engine: Engine) -> None:
    ref = table_ref(engine, "raw", "ingestion_log")
    if is_postgres(engine):
        ddl = """
        CREATE TABLE IF NOT EXISTS {ref} (
            id BIGSERIAL PRIMARY KEY,
            table_name TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            rows_loaded BIGINT NOT NULL,
            loaded_at TIMESTAMPTZ NOT NULL,
            note TEXT
        )
        """.format(ref=ref)
    else:
        ddl = """
        CREATE TABLE IF NOT EXISTS {ref} (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            table_name TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            rows_loaded INTEGER NOT NULL,
            loaded_at TEXT NOT NULL,
            note TEXT
        )
        """.format(ref=ref)
    with engine.begin() as conn:
        conn.execute(text(ddl))


def _write_ingestion_log(
    engine: Engine,
    table_name: str,
    dataset_id: str,
    rows_loaded: int,
    note: str = "",
) -> None:
    ref = table_ref(engine, "raw", "ingestion_log")
    stmt = text(
        f"""
        INSERT INTO {ref} (table_name, dataset_id, rows_loaded, loaded_at, note)
        VALUES (:table_name, :dataset_id, :rows_loaded, :loaded_at, :note)
        """
    )
    with engine.begin() as conn:
        conn.execute(
            stmt,
            {
                "table_name": table_name,
                "dataset_id": dataset_id,
                "rows_loaded": rows_loaded,
                "loaded_at": datetime.now(timezone.utc),
                "note": note,
            },
        )


def ingest_one(engine: Engine, spec: DatasetSpec, limit: int, app_token: str = "") -> int:
    try:
        df = fetch_dataset(spec, limit=limit, app_token=app_token)
    except Exception as exc:  # noqa: BLE001
        _write_ingestion_log(
            engine,
            table_name=spec.table_name,
            dataset_id=spec.dataset_id,
            rows_loaded=0,
            note=f"Fetch failed: {exc}",
        )
        return 0
    if df.empty:
        _write_ingestion_log(
            engine,
            table_name=spec.table_name,
            dataset_id=spec.dataset_id,
            rows_loaded=0,
            note="No rows returned",
        )
        return 0

    df = standardize_columns(df)
    df["_ingested_at"] = datetime.now(timezone.utc)
    sql_schema, sql_name = table_name(engine, "raw", spec.table_name)
    df.to_sql(
        name=sql_name,
        con=engine,
        schema=sql_schema,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=2000,
    )
    _write_ingestion_log(
        engine,
        table_name=spec.table_name,
        dataset_id=spec.dataset_id,
        rows_loaded=len(df),
        note=spec.purpose,
    )
    return len(df)


def run_ingestion(engine: Engine, limit: int, app_token: str = "") -> dict[str, int]:
    _ensure_ingestion_log(engine)
    results: dict[str, int] = {}
    for spec in DATASETS:
        results[spec.table_name] = ingest_one(engine, spec, limit=limit, app_token=app_token)
    return results
