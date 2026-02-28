from __future__ import annotations

import json
from datetime import datetime, timezone
from uuid import uuid4

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import table_name, table_ref


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _read_df(engine: Engine, schema: str, name: str, columns: list[str]) -> pd.DataFrame:
    try:
        return pd.read_sql(f"SELECT * FROM {table_ref(engine, schema, name)}", engine)
    except Exception:
        return pd.DataFrame(columns=columns)


def _write_df(engine: Engine, schema: str, name: str, df: pd.DataFrame) -> None:
    sql_schema, sql_name = table_name(engine, schema, name)
    df.to_sql(
        name=sql_name,
        con=engine,
        schema=sql_schema,
        if_exists="replace",
        index=False,
        method="multi",
        chunksize=2000,
    )


def ensure_runtime_tables(engine: Engine) -> None:
    pipeline_runs_ref = table_ref(engine, "automation", "pipeline_runs")
    pipeline_state_ref = table_ref(engine, "automation", "pipeline_state")
    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                CREATE TABLE IF NOT EXISTS {pipeline_runs_ref} (
                    run_id TEXT PRIMARY KEY,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    status TEXT NOT NULL,
                    source_mode TEXT,
                    integration_stack TEXT,
                    metrics_json TEXT,
                    error_text TEXT
                )
                """
            )
        )
        conn.execute(
            text(
                f"""
                CREATE TABLE IF NOT EXISTS {pipeline_state_ref} (
                    state_key TEXT PRIMARY KEY,
                    state_value TEXT,
                    updated_at TEXT NOT NULL
                )
                """
            )
        )


def start_pipeline_run(engine: Engine, source_mode: str, integration_stack: str) -> str:
    ensure_runtime_tables(engine)
    run_id = str(uuid4())
    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                INSERT INTO {table_ref(engine, 'automation', 'pipeline_runs')}
                (run_id, started_at, finished_at, status, source_mode, integration_stack, metrics_json, error_text)
                VALUES (:run_id, :started_at, NULL, :status, :source_mode, :integration_stack, :metrics_json, :error_text)
                """
            ),
            {
                "run_id": run_id,
                "started_at": _now_iso(),
                "status": "running",
                "source_mode": source_mode,
                "integration_stack": integration_stack,
                "metrics_json": "{}",
                "error_text": "",
            },
        )
    return run_id


def finish_pipeline_run(
    engine: Engine,
    run_id: str,
    status: str,
    metrics: dict,
    error_text: str = "",
) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                f"""
                UPDATE {table_ref(engine, 'automation', 'pipeline_runs')}
                SET finished_at = :finished_at,
                    status = :status,
                    metrics_json = :metrics_json,
                    error_text = :error_text
                WHERE run_id = :run_id
                """
            ),
            {
                "finished_at": _now_iso(),
                "status": status,
                "metrics_json": json.dumps(metrics, default=str),
                "error_text": error_text[:4000],
                "run_id": run_id,
            },
        )


def set_pipeline_state(engine: Engine, state_key: str, state_value: str) -> None:
    state_ref = table_ref(engine, "automation", "pipeline_state")
    with engine.begin() as conn:
        conn.execute(text(f"DELETE FROM {state_ref} WHERE state_key = :k"), {"k": state_key})
        conn.execute(
            text(
                f"""
                INSERT INTO {state_ref} (state_key, state_value, updated_at)
                VALUES (:state_key, :state_value, :updated_at)
                """
            ),
            {
                "state_key": state_key,
                "state_value": state_value,
                "updated_at": _now_iso(),
            },
        )


def get_pipeline_state(engine: Engine, state_key: str) -> str | None:
    state_ref = table_ref(engine, "automation", "pipeline_state")
    with engine.begin() as conn:
        row = conn.execute(
            text(f"SELECT state_value FROM {state_ref} WHERE state_key = :k"), {"k": state_key}
        ).fetchone()
    if row is None:
        return None
    return str(row[0])


def load_processed_files(engine: Engine) -> pd.DataFrame:
    return _read_df(
        engine,
        "raw",
        "processed_files",
        ["file_path", "file_hash", "file_mtime_ns", "file_size_bytes", "last_processed_at", "is_active"],
    )


def save_processed_files(engine: Engine, df: pd.DataFrame) -> None:
    cols = ["file_path", "file_hash", "file_mtime_ns", "file_size_bytes", "last_processed_at", "is_active"]
    if df.empty:
        df = pd.DataFrame(columns=cols)
    else:
        df = df[cols].copy()
    _write_df(engine, "raw", "processed_files", df)


def load_local_documents(engine: Engine) -> pd.DataFrame:
    return _read_df(
        engine,
        "raw",
        "local_documents",
        [
            "doc_id",
            "property_id",
            "work_order_id",
            "created_date",
            "closed_date",
            "status",
            "vendor_name",
            "charge_amount",
            "complaint_type",
            "priority",
            "source_bucket",
            "file_path",
            "file_hash",
            "file_mtime_ns",
            "file_size_bytes",
            "_ingested_at",
        ],
    )


def save_local_documents(engine: Engine, df: pd.DataFrame) -> None:
    cols = [
        "doc_id",
        "property_id",
        "work_order_id",
        "created_date",
        "closed_date",
        "status",
        "vendor_name",
        "charge_amount",
        "complaint_type",
        "priority",
        "source_bucket",
        "file_path",
        "file_hash",
        "file_mtime_ns",
        "file_size_bytes",
        "_ingested_at",
    ]
    if df.empty:
        df = pd.DataFrame(columns=cols)
    else:
        df = df[cols].copy()
    _write_df(engine, "raw", "local_documents", df)


def load_outbox_registry(engine: Engine) -> pd.DataFrame:
    return _read_df(
        engine,
        "automation",
        "outbox_registry",
        [
            "action_key",
            "target",
            "entity_id",
            "rule_name",
            "status",
            "attempt_count",
            "first_seen_at",
            "last_attempt_at",
            "result_json",
        ],
    )


def save_outbox_registry(engine: Engine, df: pd.DataFrame) -> None:
    cols = [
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
    if df.empty:
        df = pd.DataFrame(columns=cols)
    else:
        df = df[cols].copy()
    _write_df(engine, "automation", "outbox_registry", df)
