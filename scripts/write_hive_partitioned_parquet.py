"""
write_hive_partitioned_parquet.py
Write processed DataFrames into Hive-style partitioned Parquet directories.

Output layout:
  Local:  data/processed/{entity}/year=YYYY/month=MM/day=DD/data.parquet
  GCS:    gs://ecommerce-processed/{entity}/year=YYYY/month=MM/day=DD/data.parquet

BigQuery external tables read this layout automatically when
`hive_partition_uri_prefix` is set in the table OPTIONS clause.

──────────────────────────────────────────────────────────────────────────────
Optional Spark / Dataproc usage (large-scale, 10M+ rows):
──────────────────────────────────────────────────────────────────────────────
  from pyspark.sql import SparkSession
  spark = SparkSession.builder.appName("HivePartitionWriter").getOrCreate()
  df = spark.read.csv("gs://ecommerce-raw/transactions/...")
  df.write \\
      .partitionBy("year", "month", "day") \\
      .mode("overwrite") \\
      .parquet("gs://ecommerce-processed/transactions/")

The pandas+pyarrow implementation below produces identical output for
local development and small-to-medium datasets.
──────────────────────────────────────────────────────────────────────────────
"""

import os
import logging
from pathlib import Path
from datetime import datetime

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

RAW_DIR = Path(os.getenv("LOCAL_RAW_DIR", "data/raw"))
PROCESSED_DIR = Path(os.getenv("LOCAL_PROCESSED_DIR", "data/processed"))

# Timestamp column used to derive year/month/day partition values
TIMESTAMP_COLS = {
    "transactions": "transaction_timestamp",
    "orders": "order_date",
    "order_items": "created_at",
    "customers": "created_at",
    "products": "created_at",
    "payments": "payment_timestamp",
    "shipments": "created_at",
    "web_events": "event_timestamp",
    "inventory_snapshots": "created_at",
}


# ── Core partition writer ─────────────────────────────────────────────────────

def write_hive_partitioned(
    df: pd.DataFrame,
    entity: str,
    base_dir: Path = PROCESSED_DIR,
    partition_cols: list[str] = None,
    compression: str = "snappy",
) -> list[Path]:
    """
    Partition a DataFrame by [year, month, day] and write one Parquet file
    per partition into Hive-style directory paths.

    Returns a list of written Parquet file paths.
    """
    partition_cols = partition_cols or ["year", "month", "day"]

    # Derive partition columns from the timestamp column
    ts_col = TIMESTAMP_COLS.get(entity)
    if ts_col and ts_col in df.columns:
        df = df.copy()
        ts = pd.to_datetime(df[ts_col], errors="coerce")
        df["year"] = ts.dt.strftime("%Y")
        df["month"] = ts.dt.strftime("%m")
        df["day"] = ts.dt.strftime("%d")
    else:
        # Fall back: use today's date for all rows
        today = datetime.utcnow()
        df = df.copy()
        df["year"] = today.strftime("%Y")
        df["month"] = today.strftime("%m")
        df["day"] = today.strftime("%d")

    written: list[Path] = []
    for keys, partition_df in df.groupby(["year", "month", "day"]):
        year, month, day = keys
        # Drop the synthetic partition columns before writing — BigQuery infers
        # them from the folder path, so they must NOT be inside the file.
        data_df = partition_df.drop(columns=["year", "month", "day"], errors="ignore")

        out_dir = base_dir / entity / f"year={year}" / f"month={month}" / f"day={day}"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / "data.parquet"

        table = pa.Table.from_pandas(data_df, preserve_index=False)
        pq.write_table(table, str(out_path), compression=compression)
        written.append(out_path)

    log.info("[%s] Wrote %d partitions under %s", entity, len(written), base_dir / entity)
    return written


def partition_from_raw_csv(entity: str, raw_date: str) -> list[Path]:
    """Read a raw CSV for a single entity+date and write Hive-partitioned Parquet."""
    raw_path = RAW_DIR / entity / f"date={raw_date}" / f"{entity}.csv"
    if not raw_path.exists():
        log.warning("[%s] Raw file not found: %s", entity, raw_path)
        return []

    df = pd.read_csv(raw_path, dtype=str, low_memory=False)
    log.info("[%s] Loaded %d rows from %s", entity, len(df), raw_path)
    return write_hive_partitioned(df, entity)


def partition_all_entities(raw_date: str) -> dict:
    """Write Hive-partitioned Parquet for every entity from a given raw date."""
    results = {}
    for entity in TIMESTAMP_COLS.keys():
        written = partition_from_raw_csv(entity, raw_date)
        results[entity] = {"partitions_written": len(written),
                           "paths": [str(p) for p in written]}
    return results


def print_partition_tree(base_dir: Path = PROCESSED_DIR) -> None:
    """Print the Hive partition folder tree for inspection."""
    print(f"\nHive partition layout under {base_dir}:")
    for path in sorted(base_dir.rglob("*.parquet")):
        print(f"  {path}")


# ── GCS upload hint ───────────────────────────────────────────────────────────

def upload_partitions_to_gcs(entity: str, gcs_bucket: str = "ecommerce-processed") -> None:
    """
    Upload all local Parquet partitions for an entity to GCS.

    Production implementation:
        from google.cloud import storage
        client = storage.Client()
        bucket = client.bucket(gcs_bucket)
        for parquet_file in (PROCESSED_DIR / entity).rglob("*.parquet"):
            blob_name = str(parquet_file).replace(str(PROCESSED_DIR) + "/", "")
            bucket.blob(blob_name).upload_from_filename(str(parquet_file))

    GCS path: gs://ecommerce-processed/{entity}/year=YYYY/month=MM/day=DD/data.parquet
    """
    log.info("GCS upload hint: gs://%s/%s/year=*/month=*/day=*/*.parquet", gcs_bucket, entity)


# ── Main ──────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from datetime import date
    raw_date = date.today().strftime("%Y-%m-%d")
    log.info("Writing Hive-partitioned Parquet for raw_date=%s", raw_date)

    results = partition_all_entities(raw_date)
    for entity, info in results.items():
        log.info("  %-25s  partitions=%d", entity, info["partitions_written"])

    print_partition_tree()
