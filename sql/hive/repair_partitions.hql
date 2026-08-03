-- ─────────────────────────────────────────────────────────────────────────────
-- repair_partitions.hql
-- Discover and register new Hive partitions after files are written to GCS.
--
-- Context:
--   When Parquet files are written directly to GCS (by Python/Spark/Cloud
--   Functions) without going through Hive INSERT statements, the Hive
--   Metastore does not automatically know about the new partition folders.
--
--   MSCK REPAIR TABLE scans the LOCATION directory, finds folders matching
--   the PARTITIONED BY pattern (year=*/month=*/day=*), and registers them
--   in the Metastore so they appear in query results.
--
--   BigQuery external tables handle this automatically via
--   hive_partition_uri_prefix and wildcard URIs — no repair step needed.
--
-- Run this script daily after the Parquet write job completes.
-- In Dataproc, trigger via Airflow: HiveOperator or BeamRunJavaPipelineOperator
-- ─────────────────────────────────────────────────────────────────────────────

USE silver;

MSCK REPAIR TABLE transactions;
MSCK REPAIR TABLE orders;
MSCK REPAIR TABLE customers;
MSCK REPAIR TABLE products;
MSCK REPAIR TABLE web_events;
MSCK REPAIR TABLE inventory_snapshots;

USE bronze;

MSCK REPAIR TABLE transactions_raw;

-- ── Verify partition counts after repair ──────────────────────────────────────
SHOW PARTITIONS silver.transactions;
SHOW PARTITIONS silver.orders;
SHOW PARTITIONS silver.web_events;

-- ── Alternative: ADD PARTITION for a single known partition ───────────────────
-- Faster than MSCK REPAIR when you know the exact new partition:
--
-- ALTER TABLE silver.transactions
--   ADD IF NOT EXISTS PARTITION (year='2026', month='08', day='02')
--   LOCATION 'gs://ecommerce-processed/transactions/year=2026/month=08/day=02';
