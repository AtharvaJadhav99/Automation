from __future__ import annotations

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.config import settings


def get_engine() -> Engine:
    return create_engine(settings.database_url, future=True)


def is_postgres(engine: Engine) -> bool:
    return engine.dialect.name.startswith("postgres")


def table_name(engine: Engine, schema: str, name: str) -> tuple[str | None, str]:
    if is_postgres(engine):
        return schema, name
    # SQLite fallback: encode schema into table name.
    return None, f"{schema}__{name}"


def table_ref(engine: Engine, schema: str, name: str) -> str:
    sql_schema, sql_name = table_name(engine, schema, name)
    if sql_schema:
        return f'{sql_schema}."{sql_name}"'
    return f'"{sql_name}"'


def ensure_schema(engine: Engine) -> None:
    if not is_postgres(engine):
        return
    statements = [
        "CREATE SCHEMA IF NOT EXISTS raw",
        "CREATE SCHEMA IF NOT EXISTS curated",
        "CREATE SCHEMA IF NOT EXISTS automation",
    ]
    with engine.begin() as conn:
        for stmt in statements:
            conn.execute(text(stmt))
