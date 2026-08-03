-- ─────────────────────────────────────────────────────────────────────────────
-- 02_create_external_tables.sql
-- Create BigQuery external tables over Hive-partitioned Parquet files in GCS.
--
-- Key concepts:
--   • External tables query Parquet directly from GCS — no data copy needed.
--   • hive_partition_uri_prefix tells BigQuery where the partition path begins.
--   • WITH PARTITION COLUMNS declares columns inferred from folder names.
--   • Partition pruning is automatic: WHERE year='2026' scans only 2026 data.
--
-- Replace 'your-gcp-project-id' and bucket names with your real values.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── Transactions ──────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.transactions_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/transactions/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/transactions/',
  require_hive_partition_filter = false
);

-- ── Orders ────────────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.orders_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/orders/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/orders/',
  require_hive_partition_filter = false
);

-- ── Order Items ───────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.order_items_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/order_items/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/order_items/',
  require_hive_partition_filter = false
);

-- ── Customers ─────────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.customers_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/customers/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/customers/',
  require_hive_partition_filter = false
);

-- ── Products ──────────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.products_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/products/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/products/',
  require_hive_partition_filter = false
);

-- ── Payments ──────────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.payments_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/payments/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/payments/',
  require_hive_partition_filter = false
);

-- ── Shipments ─────────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.shipments_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/shipments/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/shipments/',
  require_hive_partition_filter = false
);

-- ── Web Events ────────────────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.web_events_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/web_events/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/web_events/',
  require_hive_partition_filter = false
);

-- ── Inventory Snapshots ───────────────────────────────────────────────────────
CREATE OR REPLACE EXTERNAL TABLE `your-gcp-project-id.staging_schema.inventory_snapshots_external`
WITH PARTITION COLUMNS (
  year  STRING,
  month STRING,
  day   STRING
)
OPTIONS (
  format                     = 'PARQUET',
  uris                       = ['gs://ecommerce-processed/inventory_snapshots/year=*/month=*/day=*/*.parquet'],
  hive_partition_uri_prefix  = 'gs://ecommerce-processed/inventory_snapshots/',
  require_hive_partition_filter = false
);

-- ── Verification query ────────────────────────────────────────────────────────
-- Run after creation to confirm partition discovery:
--
-- SELECT year, month, day, COUNT(*) AS row_count
-- FROM `your-gcp-project-id.staging_schema.transactions_external`
-- GROUP BY 1, 2, 3
-- ORDER BY 1, 2, 3;
