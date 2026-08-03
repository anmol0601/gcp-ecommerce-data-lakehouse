"""
cloud_function_transform.py
Cloud Function-style ETL: read raw CSV → validate → clean → write Parquet.

Entry point: transform_raw_to_processed(event, context)

Deployment (GCS-triggered Cloud Function):
    gcloud functions deploy transform_raw_to_processed \
        --runtime python311 \
        --trigger-resource gs://ecommerce-raw \
        --trigger-event google.storage.object.finalize \
        --entry-point transform_raw_to_processed \
        --source scripts/ \
        --memory 512MB \
        --region us-central1

Local usage:
    python scripts/cloud_function_transform.py
"""

import os
import re
import logging
from pathlib import Path
from datetime import datetime
from typing import Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

RAW_DIR = Path(os.getenv("LOCAL_RAW_DIR", "data/raw"))
PROCESSED_DIR = Path(os.getenv("LOCAL_PROCESSED_DIR", "data/processed"))

# ── Schema definitions ────────────────────────────────────────────────────────

SCHEMAS = {
    "transactions": {
        "required_cols": ["transaction_id", "customer_id", "product_id", "amount",
                          "quantity", "status", "transaction_timestamp"],
        "dtypes": {
            "transaction_id": "string",
            "customer_id": "string",
            "product_id": "string",
            "amount": "float64",
            "quantity": "int64",
            "status": "string",
            "payment_method": "string",
            "currency": "string",
            "transaction_timestamp": "datetime64[ns]",
        },
        "timestamp_col": "transaction_timestamp",
        "non_negative": ["amount"],
        "positive": ["quantity"],
    },
    "orders": {
        "required_cols": ["order_id", "customer_id", "order_date", "order_status", "total_amount"],
        "dtypes": {
            "order_id": "string",
            "customer_id": "string",
            "total_amount": "float64",
            "discount_amount": "float64",
            "shipping_amount": "float64",
            "tax_amount": "float64",
            "order_date": "datetime64[ns]",
        },
        "timestamp_col": "order_date",
        "non_negative": ["total_amount", "discount_amount", "shipping_amount"],
        "positive": [],
    },
    "customers": {
        "required_cols": ["customer_id", "first_name", "last_name", "email"],
        "dtypes": {"customer_id": "string", "first_name": "string",
                   "last_name": "string", "email": "string"},
        "timestamp_col": "created_at",
        "non_negative": [],
        "positive": [],
    },
    "products": {
        "required_cols": ["product_id", "product_name", "category", "unit_price"],
        "dtypes": {"product_id": "string", "unit_price": "float64", "cost_price": "float64"},
        "timestamp_col": "created_at",
        "non_negative": ["unit_price", "cost_price"],
        "positive": [],
    },
    "order_items": {
        "required_cols": ["order_item_id", "order_id", "product_id", "quantity", "unit_price"],
        "dtypes": {"quantity": "int64", "unit_price": "float64", "line_total": "float64"},
        "timestamp_col": "created_at",
        "non_negative": ["unit_price", "line_total"],
        "positive": ["quantity"],
    },
    "payments": {
        "required_cols": ["payment_id", "order_id", "amount", "status"],
        "dtypes": {"amount": "float64"},
        "timestamp_col": "payment_timestamp",
        "non_negative": ["amount"],
        "positive": [],
    },
    "shipments": {
        "required_cols": ["shipment_id", "order_id", "status"],
        "dtypes": {},
        "timestamp_col": "created_at",
        "non_negative": ["shipping_cost"],
        "positive": [],
    },
    "web_events": {
        "required_cols": ["event_id", "event_type", "event_timestamp"],
        "dtypes": {},
        "timestamp_col": "event_timestamp",
        "non_negative": [],
        "positive": [],
    },
    "inventory_snapshots": {
        "required_cols": ["snapshot_id", "product_id", "snapshot_date", "current_stock"],
        "dtypes": {"current_stock": "int64", "reserved_stock": "int64"},
        "timestamp_col": "created_at",
        "non_negative": ["current_stock", "reserved_stock"],
        "positive": [],
    },
}

STATUS_NORMALISATION = {
    "transactions": {"COMPLETED": "completed", "FAILED": "failed", "REFUND": "refunded"},
    "orders": {"PENDING": "pending", "CONFIRM": "confirmed", "SHIP": "shipped",
               "DELIVER": "delivered", "CANCEL": "cancelled"},
    "payments": {"SUCCESS": "success", "FAIL": "failed", "PENDING": "pending"},
    "shipments": {"DELIVERED": "delivered", "IN TRANSIT": "in_transit"},
}


# ── Validation + cleaning ─────────────────────────────────────────────────────

class SchemaValidationError(Exception):
    pass


def validate_schema(df: pd.DataFrame, entity: str) -> None:
    schema = SCHEMAS.get(entity, {})
    required = schema.get("required_cols", [])
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise SchemaValidationError(f"[{entity}] Missing required columns: {missing}")


def cast_dtypes(df: pd.DataFrame, entity: str) -> pd.DataFrame:
    schema = SCHEMAS.get(entity, {})
    for col, dtype in schema.get("dtypes", {}).items():
        if col not in df.columns:
            continue
        try:
            if "datetime" in dtype:
                df[col] = pd.to_datetime(df[col], errors="coerce")
            elif dtype == "int64":
                df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype("int64")
            elif dtype == "float64":
                df[col] = pd.to_numeric(df[col], errors="coerce")
            else:
                df[col] = df[col].astype(str).where(df[col].notna(), None)
        except Exception as exc:
            log.warning("[%s] Could not cast %s to %s: %s", entity, col, dtype, exc)
    return df


def clean_dataframe(df: pd.DataFrame, entity: str) -> tuple[pd.DataFrame, dict]:
    """Apply standard cleaning rules; return cleaned df and an audit dict."""
    original_len = len(df)
    audit: dict = {"original_rows": original_len, "dropped_rows": 0, "issues": []}

    schema = SCHEMAS.get(entity, {})

    # Drop rows missing any required column
    required = schema.get("required_cols", [])
    before = len(df)
    df = df.dropna(subset=[c for c in required if c in df.columns])
    dropped = before - len(df)
    if dropped:
        audit["issues"].append(f"Dropped {dropped} rows with null required fields")
        audit["dropped_rows"] += dropped

    # Clip non-negative columns
    for col in schema.get("non_negative", []):
        if col in df.columns:
            neg = (pd.to_numeric(df[col], errors="coerce") < 0).sum()
            if neg:
                df[col] = pd.to_numeric(df[col], errors="coerce").clip(lower=0)
                audit["issues"].append(f"Clipped {neg} negative values in {col}")

    # Clip positive columns (floor at 1)
    for col in schema.get("positive", []):
        if col in df.columns:
            zero = (pd.to_numeric(df[col], errors="coerce") <= 0).sum()
            if zero:
                df[col] = pd.to_numeric(df[col], errors="coerce").clip(lower=1)
                audit["issues"].append(f"Clipped {zero} non-positive values in {col}")

    # Normalise status columns
    if "status" in df.columns and entity in STATUS_NORMALISATION:
        norm = STATUS_NORMALISATION[entity]
        df["status"] = df["status"].str.strip().str.lower().replace(
            {k.lower(): v for k, v in norm.items()}
        )

    # Deduplicate on first column (assumed primary key)
    pk = df.columns[0]
    before = len(df)
    df = df.drop_duplicates(subset=[pk], keep="last")
    dupes = before - len(df)
    if dupes:
        audit["issues"].append(f"Removed {dupes} duplicate rows on {pk}")
        audit["dropped_rows"] += dupes

    # Strip whitespace from string columns
    str_cols = df.select_dtypes(include="object").columns
    df[str_cols] = df[str_cols].apply(lambda s: s.str.strip() if s.dtype == "O" else s)

    return df, audit


def add_processing_metadata(df: pd.DataFrame, entity: str, source_path: str) -> pd.DataFrame:
    """Add pipeline metadata columns for lineage tracking."""
    now = datetime.utcnow().isoformat()
    df = df.copy()
    df["_ingested_at"] = now
    df["_source_file"] = source_path
    df["_entity"] = entity
    df["_pipeline_version"] = "1.0.0"
    return df


# ── Parquet writer ────────────────────────────────────────────────────────────

def write_parquet(df: pd.DataFrame, out_path: Path) -> None:
    """Write a DataFrame to Parquet using snappy compression."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, str(out_path), compression="snappy")
    log.info("  Wrote %d rows → %s (%d bytes)", len(df), out_path, out_path.stat().st_size)


# ── Core transform function ───────────────────────────────────────────────────

def transform_entity(entity: str, partition_date: Optional[str] = None) -> dict:
    """Transform raw CSV for a single entity into processed Parquet."""
    if partition_date is None:
        partition_date = datetime.utcnow().strftime("%Y-%m-%d")

    raw_path = RAW_DIR / entity / f"date={partition_date}" / f"{entity}.csv"
    if not raw_path.exists():
        log.warning("[%s] Raw file not found: %s", entity, raw_path)
        return {"entity": entity, "status": "skipped", "reason": "file not found"}

    log.info("[%s] Reading raw file: %s", entity, raw_path)
    df = pd.read_csv(raw_path, dtype=str, low_memory=False)
    log.info("[%s] Loaded %d rows, %d columns", entity, len(df), len(df.columns))

    try:
        validate_schema(df, entity)
    except SchemaValidationError as exc:
        log.error(str(exc))
        return {"entity": entity, "status": "failed", "reason": str(exc)}

    df = cast_dtypes(df, entity)
    df, audit = clean_dataframe(df, entity)
    df = add_processing_metadata(df, entity, str(raw_path))

    # GCS equivalent: gs://ecommerce-processed/{entity}/year=/month=/day=/data.parquet
    year, month, day = partition_date.split("-")
    out_path = PROCESSED_DIR / entity / f"year={year}" / f"month={month}" / f"day={day}" / "data.parquet"
    write_parquet(df, out_path)

    return {
        "entity": entity,
        "status": "success",
        "output_path": str(out_path),
        "rows_output": len(df),
        "audit": audit,
    }


def transform_all(partition_date: Optional[str] = None) -> list[dict]:
    return [transform_entity(e, partition_date) for e in SCHEMAS.keys()]


# ── Cloud Function entry point ────────────────────────────────────────────────

def transform_raw_to_processed(event: dict, context=None) -> None:
    """
    GCS-triggered Cloud Function entry point.

    event["name"] format: {entity}/date={YYYY-MM-DD}/{entity}.csv
    """
    file_name = event.get("name", "")
    log.info("Cloud Function triggered for: gs://%s/%s", event.get("bucket", ""), file_name)

    # Parse entity and partition date from the GCS object path
    match = re.match(r"^(?P<entity>[^/]+)/date=(?P<date>\d{4}-\d{2}-\d{2})/", file_name)
    if not match:
        log.warning("Unrecognised file path pattern: %s", file_name)
        return

    entity = match.group("entity")
    partition_date = match.group("date")

    # In production: download from GCS to /tmp before processing
    # from google.cloud import storage
    # storage.Client().bucket(event["bucket"]).blob(file_name).download_to_filename(f"/tmp/{entity}.csv")

    result = transform_entity(entity, partition_date)
    log.info("Transform result: %s", result)


# ── Local run ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from datetime import date
    partition_date = date.today().strftime("%Y-%m-%d")
    log.info("Running local ETL for partition_date=%s", partition_date)
    results = transform_all(partition_date)
    for r in results:
        status = r.get("status", "unknown")
        rows = r.get("rows_output", 0)
        log.info("  %-25s  status=%-8s  rows=%d", r["entity"], status, rows)
