CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS curated;
CREATE SCHEMA IF NOT EXISTS automation;

CREATE TABLE IF NOT EXISTS raw.ingestion_log (
    id BIGSERIAL PRIMARY KEY,
    table_name TEXT NOT NULL,
    dataset_id TEXT NOT NULL,
    rows_loaded BIGINT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL,
    note TEXT
);

CREATE TABLE IF NOT EXISTS automation.run_log (
    id BIGSERIAL PRIMARY KEY,
    phase TEXT NOT NULL,
    rows_affected BIGINT NOT NULL,
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    note TEXT
);
