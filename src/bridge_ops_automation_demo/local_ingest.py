from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy.engine import Engine

from bridge_ops_automation_demo.db import table_name
from bridge_ops_automation_demo.ingest import standardize_columns
from bridge_ops_automation_demo.runtime_state import (
    load_local_documents,
    load_processed_files,
    save_local_documents,
    save_processed_files,
)


DATE_RE = re.compile(r"^(\d{8})")
DOCKET_RE = re.compile(r"\b([A-Z]{1,3}\d{2,4}-\d{1,5}(?:\.\d{1,3})?)\b")
MONEY_RE = re.compile(r"\$\s*([0-9][0-9,]*(?:\.\d+)?)\s*(million|billion)?", re.IGNORECASE)
COMPANY_RE = re.compile(r"\b([A-Z][A-Za-z&.,\- ]{2,80}(?:Inc\.|L\.L\.C\.|LLC|Corporation|Company))\b")
NYC_CSV_PACK_FILES = {
    "omo_charges": "omo_charges.csv",
    "omo_invoices": "omo_invoices.csv",
    "hwo_charges": "hwo_charges.csv",
    "dwelling_registrations": "dwelling_registrations.csv",
    "housing_complaints": "housing_complaints.csv",
    "service_requests_311": "service_requests_311.csv",
}


@dataclass(frozen=True)
class LocalDoc:
    file_path: Path
    file_hash: str
    file_mtime_ns: int
    file_size_bytes: int
    doc_id: str
    property_id: str
    work_order_id: str
    created_at: datetime
    closed_at: datetime | None
    status: str
    vendor: str
    charge_amount: float
    complaint_type: str
    priority: str
    source_bucket: str


def _stable_int(value: str) -> int:
    digest = hashlib.sha256(value.encode("utf-8", errors="ignore")).hexdigest()
    return int(digest[:12], 16)


def _parse_date_from_name(name: str) -> datetime:
    match = DATE_RE.search(name)
    if not match:
        return datetime.now(timezone.utc)
    try:
        return datetime.strptime(match.group(1), "%Y%m%d").replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc)


def _extract_amount(text: str, key: str) -> float:
    match = MONEY_RE.search(text)
    if match:
        val = float(match.group(1).replace(",", ""))
        unit = (match.group(2) or "").lower()
        if unit == "million":
            return val * 1_000_000
        if unit == "billion":
            return val * 1_000_000_000
        return val

    seed = _stable_int(key)
    return float(50_000 + (seed % 4_500_000))


def _extract_vendor(text: str, file_name: str) -> str:
    match = COMPANY_RE.search(text)
    if match:
        return match.group(1).strip()
    return f"Vendor-{_stable_int(file_name) % 250:03d}"


def _classify(text: str, key: str) -> tuple[str, str, str]:
    low = text.lower()

    if any(token in low for token in ["deny", "denied", "reject", "rejected"]):
        status = "Rejected"
        closed = True
    elif any(token in low for token in ["issued", "approved", "grant", "granted", "order"]):
        status = "Closed"
        closed = True
    else:
        status = "Open"
        closed = False

    if any(token in low for token in ["environment", "nepa", "emission", "wildlife", "wetland"]):
        complaint_type = "Environmental"
    elif any(token in low for token in ["rate", "revenue", "invoice", "cost", "tariff"]):
        complaint_type = "Billing"
    elif any(token in low for token in ["construct", "construction", "pipeline", "compressor", "repair"]):
        complaint_type = "Maintenance"
    else:
        complaint_type = "General"

    if any(token in low for token in ["critical", "emergency", "hazard", "urgent", "safety"]):
        priority = "HIGH"
    elif complaint_type in {"Environmental", "Billing"}:
        priority = "MEDIUM"
    else:
        priority = "LOW"

    return status if closed else "Open", complaint_type, priority


def _to_sql(engine: Engine, schema: str, name: str, df: pd.DataFrame) -> None:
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


def _discover_files(local_dirs: list[Path], max_files: int | None = None) -> list[Path]:
    files: list[Path] = []
    for d in local_dirs:
        if not d.exists() or not d.is_dir():
            continue
        files.extend(sorted(d.rglob("*.TXT")))
        files.extend(sorted(d.rglob("*.txt")))

    dedup = sorted({str(p.resolve()) for p in files})
    if max_files is not None:
        dedup = dedup[:max_files]
    return [Path(x) for x in dedup]


def _hash_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def _fingerprint_files(files: list[Path]) -> pd.DataFrame:
    rows = []
    for path in files:
        try:
            stat = path.stat()
            file_hash = _hash_file(path)
            rows.append(
                {
                    "file_path": str(path),
                    "file_hash": file_hash,
                    "file_mtime_ns": int(getattr(stat, "st_mtime_ns", int(stat.st_mtime * 1_000_000_000))),
                    "file_size_bytes": int(stat.st_size),
                }
            )
        except Exception:
            continue
    return pd.DataFrame(rows)


def _discover_nyc_csv_pack(local_dirs: list[Path]) -> dict[str, Path]:
    found: dict[str, Path] = {}
    for table_name_key, file_name in NYC_CSV_PACK_FILES.items():
        for directory in local_dirs:
            direct = directory / file_name
            if direct.exists() and direct.is_file():
                found[table_name_key] = direct.resolve()
                break
            hits = sorted(directory.rglob(file_name))
            if hits:
                found[table_name_key] = hits[0].resolve()
                break
    return found


def _write_empty_raw_table(engine: Engine, table: str) -> None:
    _to_sql(engine, "raw", table, pd.DataFrame(columns=["_ingested_at"]))


def _ingest_nyc_csv_pack(engine: Engine, local_dirs: list[Path], max_rows: int | None = None) -> dict[str, int] | None:
    csv_pack = _discover_nyc_csv_pack(local_dirs)
    if not csv_pack:
        return None

    files = sorted(csv_pack.values(), key=lambda p: str(p))
    current_df = _fingerprint_files(files)
    processed_df = load_processed_files(engine)
    changed_paths = _changed_files(current_df, processed_df)

    now = datetime.now(timezone.utc)
    counts: dict[str, int] = {}
    for raw_table, file_name in NYC_CSV_PACK_FILES.items():
        csv_path = csv_pack.get(raw_table)
        if not csv_path:
            _write_empty_raw_table(engine, raw_table)
            counts[raw_table] = 0
            continue

        read_kwargs = {"low_memory": False}
        if max_rows is not None and max_rows > 0:
            read_kwargs["nrows"] = max_rows
        df = pd.read_csv(csv_path, **read_kwargs)
        df = standardize_columns(df)
        df["_ingested_at"] = now
        _to_sql(engine, "raw", raw_table, df)
        counts[raw_table] = len(df)

    processed_next = current_df.copy()
    if processed_next.empty:
        processed_next = pd.DataFrame(
            columns=["file_path", "file_hash", "file_mtime_ns", "file_size_bytes", "last_processed_at", "is_active"]
        )
    else:
        processed_next["last_processed_at"] = now.isoformat()
        processed_next["is_active"] = True
    save_processed_files(engine, processed_next)

    # CSV-pack mode does not use synthetic local document extraction.
    save_local_documents(engine, pd.DataFrame())

    counts["files_discovered"] = len(current_df)
    counts["files_new_or_changed"] = len(changed_paths)
    counts["local_documents_total"] = 0
    return counts


def _changed_files(current_df: pd.DataFrame, processed_df: pd.DataFrame) -> list[str]:
    if current_df.empty:
        return []
    if processed_df.empty:
        return current_df["file_path"].tolist()

    prev = processed_df.set_index("file_path", drop=False)
    changed: list[str] = []
    for row in current_df.itertuples(index=False):
        fp = str(row.file_path)
        if fp not in prev.index:
            changed.append(fp)
            continue

        prev_row = prev.loc[fp]
        prev_hash = str(prev_row.get("file_hash", ""))
        prev_mtime = int(prev_row.get("file_mtime_ns", 0) or 0)
        prev_size = int(prev_row.get("file_size_bytes", 0) or 0)
        if prev_hash != str(row.file_hash) or prev_mtime != int(row.file_mtime_ns) or prev_size != int(row.file_size_bytes):
            changed.append(fp)

    return changed


def _collect_docs_from_files(changed_df: pd.DataFrame) -> list[LocalDoc]:
    if changed_df.empty:
        return []

    index = changed_df.set_index("file_path", drop=False)
    docs: list[LocalDoc] = []

    for file_path in changed_df["file_path"].tolist():
        path = Path(file_path)
        try:
            text = path.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue

        row = index.loc[file_path]
        head_text = text[:8000]
        doc_id = path.stem
        docket_match = DOCKET_RE.search(head_text)
        docket = docket_match.group(1) if docket_match else f"DCK-{_stable_int(doc_id) % 500000}"

        created_at = _parse_date_from_name(path.name)
        status, complaint_type, priority = _classify(head_text, doc_id)

        if status == "Open":
            closed_at = None
        else:
            delta_days = (_stable_int(doc_id) % 45) + 1
            closed_at = created_at + pd.Timedelta(days=delta_days)

        charge_amount = _extract_amount(head_text, doc_id)
        vendor = _extract_vendor(head_text, path.name)
        property_id = f"PROP-{_stable_int(docket) % 30000:05d}"
        work_order_id = f"WO-{_stable_int(doc_id) % 900000:06d}"
        source_bucket = "omo" if (_stable_int(doc_id) % 2 == 0) else "hwo"

        docs.append(
            LocalDoc(
                file_path=path,
                file_hash=str(row.file_hash),
                file_mtime_ns=int(row.file_mtime_ns),
                file_size_bytes=int(row.file_size_bytes),
                doc_id=doc_id,
                property_id=property_id,
                work_order_id=work_order_id,
                created_at=created_at,
                closed_at=closed_at,
                status=status,
                vendor=vendor,
                charge_amount=round(charge_amount, 2),
                complaint_type=complaint_type,
                priority=priority,
                source_bucket=source_bucket,
            )
        )

    return docs


def _empty_raw_tables(engine: Engine) -> None:
    _to_sql(
        engine,
        "raw",
        "omo_charges",
        pd.DataFrame(
            columns=[
                "work_order_id",
                "property_id",
                "created_date",
                "closed_date",
                "status",
                "vendor_name",
                "charge_amount",
                "file_path",
            ]
        ),
    )
    _to_sql(
        engine,
        "raw",
        "omo_invoices",
        pd.DataFrame(
            columns=["invoice_id", "work_order_id", "invoice_date", "invoice_amount", "vendor_name", "status"]
        ),
    )
    _to_sql(
        engine,
        "raw",
        "hwo_charges",
        pd.DataFrame(
            columns=[
                "work_order_id",
                "property_id",
                "created_date",
                "closed_date",
                "status",
                "vendor_name",
                "charge_amount",
                "file_path",
            ]
        ),
    )
    _to_sql(
        engine,
        "raw",
        "dwelling_registrations",
        pd.DataFrame(columns=["property_id", "borough", "zipcode", "address", "building_id"]),
    )
    _to_sql(
        engine,
        "raw",
        "housing_complaints",
        pd.DataFrame(
            columns=["complaint_id", "bin", "created_date", "closed_date", "status", "complaint_type", "priority"]
        ),
    )
    _to_sql(
        engine,
        "raw",
        "service_requests_311",
        pd.DataFrame(
            columns=["unique_key", "bin", "created_date", "closed_date", "status", "complaint_type", "priority"]
        ),
    )


def _build_raw_tables_from_local_docs(engine: Engine, base_df: pd.DataFrame) -> dict[str, int]:
    if base_df.empty:
        _empty_raw_tables(engine)
        return {
            "omo_charges": 0,
            "omo_invoices": 0,
            "hwo_charges": 0,
            "dwelling_registrations": 0,
            "housing_complaints": 0,
            "service_requests_311": 0,
        }

    omo = base_df[base_df["source_bucket"] == "omo"].copy()
    hwo = base_df[base_df["source_bucket"] == "hwo"].copy()

    omo_charges = omo[
        ["work_order_id", "property_id", "created_date", "closed_date", "status", "vendor_name", "charge_amount", "file_path"]
    ].reset_index(drop=True)
    hwo_charges = hwo[
        ["work_order_id", "property_id", "created_date", "closed_date", "status", "vendor_name", "charge_amount", "file_path"]
    ].reset_index(drop=True)

    invoices = []
    for row in base_df.itertuples(index=False):
        spread = 0.85 + ((_stable_int(str(row.doc_id)) % 70) / 100.0)
        invoices.append(
            {
                "invoice_id": f"INV-{_stable_int(str(row.doc_id)) % 9_000_000:07d}",
                "work_order_id": row.work_order_id,
                "invoice_date": row.created_date,
                "invoice_amount": round(float(row.charge_amount) * spread, 2),
                "vendor_name": row.vendor_name,
                "status": "open" if str(row.status) == "Open" else "approved",
            }
        )
    omo_invoices = pd.DataFrame(invoices)

    property_records = (
        base_df[["property_id"]]
        .drop_duplicates()
        .assign(
            borough=lambda d: d["property_id"].apply(
                lambda x: ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"][_stable_int(str(x)) % 5]
            ),
            zipcode=lambda d: d["property_id"].apply(lambda x: str(10000 + (_stable_int(str(x)) % 89999))),
            address=lambda d: d["property_id"].apply(lambda x: f"{(_stable_int(str(x)) % 9999) + 1} Main St"),
            building_id=lambda d: d["property_id"],
        )
        .reset_index(drop=True)
    )

    complaints = pd.DataFrame(
        {
            "complaint_id": base_df["doc_id"].apply(lambda x: f"CMP-{_stable_int(str(x)) % 9_000_000:07d}"),
            "bin": base_df["property_id"],
            "created_date": base_df["created_date"],
            "closed_date": base_df["closed_date"],
            "status": base_df["status"],
            "complaint_type": base_df["complaint_type"],
            "priority": base_df["priority"],
        }
    )

    sr311 = pd.DataFrame(
        {
            "unique_key": base_df["doc_id"].apply(lambda x: f"SR-{_stable_int(str(x)) % 9_000_000:07d}"),
            "bin": base_df["property_id"],
            "created_date": base_df["created_date"],
            "closed_date": base_df["closed_date"],
            "status": base_df["status"],
            "complaint_type": base_df["complaint_type"],
            "priority": base_df["priority"],
        }
    )

    _to_sql(engine, "raw", "omo_charges", omo_charges)
    _to_sql(engine, "raw", "omo_invoices", omo_invoices)
    _to_sql(engine, "raw", "hwo_charges", hwo_charges)
    _to_sql(engine, "raw", "dwelling_registrations", property_records)
    _to_sql(engine, "raw", "housing_complaints", complaints)
    _to_sql(engine, "raw", "service_requests_311", sr311)

    return {
        "omo_charges": len(omo_charges),
        "omo_invoices": len(omo_invoices),
        "hwo_charges": len(hwo_charges),
        "dwelling_registrations": len(property_records),
        "housing_complaints": len(complaints),
        "service_requests_311": len(sr311),
    }


def run_local_ingestion(engine: Engine, local_dirs: list[str], max_files: int | None = None) -> dict[str, int]:
    dirs = [Path(d).expanduser().resolve() for d in local_dirs if d.strip()]

    nyc_csv_counts = _ingest_nyc_csv_pack(engine, dirs, max_rows=max_files)
    if nyc_csv_counts is not None:
        return nyc_csv_counts

    files = _discover_files(dirs, max_files=max_files)
    current_df = _fingerprint_files(files)
    processed_df = load_processed_files(engine)
    existing_docs = load_local_documents(engine)

    changed_paths = _changed_files(current_df, processed_df)
    changed_df = current_df[current_df["file_path"].isin(changed_paths)].copy() if not current_df.empty else pd.DataFrame()

    docs = _collect_docs_from_files(changed_df)
    new_docs_df = pd.DataFrame(
        [
            {
                "doc_id": d.doc_id,
                "property_id": d.property_id,
                "work_order_id": d.work_order_id,
                "created_date": d.created_at,
                "closed_date": d.closed_at,
                "status": d.status,
                "vendor_name": d.vendor,
                "charge_amount": d.charge_amount,
                "complaint_type": d.complaint_type,
                "priority": d.priority,
                "source_bucket": d.source_bucket,
                "file_path": str(d.file_path),
                "file_hash": d.file_hash,
                "file_mtime_ns": d.file_mtime_ns,
                "file_size_bytes": d.file_size_bytes,
                "_ingested_at": datetime.now(timezone.utc),
            }
            for d in docs
        ]
    )

    merged_docs = existing_docs.copy()
    if not new_docs_df.empty:
        if merged_docs.empty:
            merged_docs = new_docs_df.copy()
        else:
            merged_docs = merged_docs[~merged_docs["file_path"].isin(new_docs_df["file_path"])].copy()
            merged_docs = pd.concat([merged_docs, new_docs_df], ignore_index=True)

    strict_delete_tracking = max_files is None
    if strict_delete_tracking:
        current_paths = set(current_df["file_path"].tolist())
        if merged_docs.empty:
            merged_docs = pd.DataFrame(columns=new_docs_df.columns if not new_docs_df.empty else existing_docs.columns)
        if not merged_docs.empty:
            merged_docs = merged_docs[merged_docs["file_path"].isin(current_paths)].copy()

    save_local_documents(engine, merged_docs)

    now_iso = datetime.now(timezone.utc).isoformat()
    if current_df.empty:
        processed_next = pd.DataFrame(
            columns=["file_path", "file_hash", "file_mtime_ns", "file_size_bytes", "last_processed_at", "is_active"]
        )
    else:
        processed_next = current_df.copy()
        processed_next["last_processed_at"] = now_iso
        processed_next["is_active"] = True

    if strict_delete_tracking and not processed_df.empty:
        removed = processed_df[~processed_df["file_path"].isin(set(current_df.get("file_path", [])))].copy()
        if not removed.empty:
            removed["last_processed_at"] = now_iso
            removed["is_active"] = False
            keep_cols = ["file_path", "file_hash", "file_mtime_ns", "file_size_bytes", "last_processed_at", "is_active"]
            processed_next = pd.concat([processed_next[keep_cols], removed[keep_cols]], ignore_index=True)
            processed_next = processed_next.drop_duplicates(subset=["file_path"], keep="first")

    save_processed_files(engine, processed_next)

    raw_counts = _build_raw_tables_from_local_docs(engine, merged_docs)
    raw_counts["files_discovered"] = len(current_df)
    raw_counts["files_new_or_changed"] = len(changed_df)
    raw_counts["local_documents_total"] = len(merged_docs)

    return raw_counts
