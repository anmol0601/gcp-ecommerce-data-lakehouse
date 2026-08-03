-- ─────────────────────────────────────────────────────────────────────────────
-- create_external_tables.hql
-- Hive external table definitions for the e-commerce data lakehouse.
--
-- These demonstrate the Hive-style partitioning concept that underpins:
--   • BigQuery external tables with hive_partition_uri_prefix
--   • Spark/Dataproc partition discovery
--   • Presto/Trino and Athena table definitions on GCS/S3
--
-- The LOCATION points to GCS (use gs:// prefix in Dataproc / Hive on GCP).
-- Replace bucket names with your own.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── Bronze layer: raw landing zone (CSV) ──────────────────────────────────────
CREATE DATABASE IF NOT EXISTS bronze;

CREATE EXTERNAL TABLE IF NOT EXISTS bronze.transactions_raw (
  transaction_id        STRING,
  customer_id           STRING,
  product_id            STRING,
  amount                DOUBLE,
  quantity              INT,
  status                STRING,
  payment_method        STRING,
  currency              STRING,
  transaction_timestamp STRING,
  created_at            STRING
)
PARTITIONED BY (
  date  STRING    -- matches folder: date=YYYY-MM-DD
)
ROW FORMAT DELIMITED
  FIELDS TERMINATED BY ','
  LINES TERMINATED BY '\n'
STORED AS TEXTFILE
TBLPROPERTIES ("skip.header.line.count"="1")
LOCATION 'gs://ecommerce-raw/transactions';

-- ── Silver layer: processed Parquet with Hive partition scheme ────────────────
CREATE DATABASE IF NOT EXISTS silver;

CREATE EXTERNAL TABLE IF NOT EXISTS silver.transactions (
  transaction_id        STRING,
  customer_id           STRING,
  product_id            STRING,
  amount                DOUBLE,
  quantity              INT,
  status                STRING,
  payment_method        STRING,
  currency              STRING,
  transaction_timestamp TIMESTAMP,
  _ingested_at          STRING,
  _source_file          STRING,
  _entity               STRING,
  _pipeline_version     STRING
)
PARTITIONED BY (
  year  STRING,   -- matches folder: year=YYYY
  month STRING,   -- matches folder: month=MM
  day   STRING    -- matches folder: day=DD
)
STORED AS PARQUET
LOCATION 'gs://ecommerce-processed/transactions';

CREATE EXTERNAL TABLE IF NOT EXISTS silver.orders (
  order_id          STRING,
  customer_id       STRING,
  order_date        TIMESTAMP,
  order_status      STRING,
  channel           STRING,
  total_amount      DOUBLE,
  discount_amount   DOUBLE,
  shipping_amount   DOUBLE,
  tax_amount        DOUBLE,
  currency          STRING,
  promo_code        STRING,
  _ingested_at      STRING,
  _source_file      STRING
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'gs://ecommerce-processed/orders';

CREATE EXTERNAL TABLE IF NOT EXISTS silver.customers (
  customer_id   STRING,
  first_name    STRING,
  last_name     STRING,
  email         STRING,
  phone         STRING,
  city          STRING,
  state         STRING,
  country       STRING,
  postal_code   STRING,
  signup_date   STRING,
  tier          STRING,
  is_active     BOOLEAN,
  created_at    TIMESTAMP,
  updated_at    TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'gs://ecommerce-processed/customers';

CREATE EXTERNAL TABLE IF NOT EXISTS silver.products (
  product_id    STRING,
  product_name  STRING,
  category      STRING,
  subcategory   STRING,
  brand         STRING,
  sku           STRING,
  unit_price    DOUBLE,
  cost_price    DOUBLE,
  weight_kg     DOUBLE,
  in_stock      BOOLEAN,
  rating        DOUBLE,
  review_count  INT,
  created_at    TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'gs://ecommerce-processed/products';

CREATE EXTERNAL TABLE IF NOT EXISTS silver.web_events (
  event_id              STRING,
  customer_id           STRING,
  session_id            STRING,
  event_type            STRING,
  product_id            STRING,
  page_url              STRING,
  referrer              STRING,
  device_type           STRING,
  browser               STRING,
  event_timestamp       TIMESTAMP,
  session_duration_sec  INT
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'gs://ecommerce-processed/web_events';

CREATE EXTERNAL TABLE IF NOT EXISTS silver.inventory_snapshots (
  snapshot_id       STRING,
  product_id        STRING,
  warehouse_id      STRING,
  snapshot_date     DATE,
  current_stock     INT,
  reserved_stock    INT,
  reorder_point     INT,
  reorder_quantity  INT,
  unit_cost         DOUBLE,
  created_at        TIMESTAMP
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 'gs://ecommerce-processed/inventory_snapshots';

-- ─────────────────────────────────────────────────────────────────────────────
-- NOTE: After creating external tables, run MSCK REPAIR TABLE (see
-- repair_partitions.hql) to register existing partitions in the Hive
-- Metastore so they are visible to queries.
-- ─────────────────────────────────────────────────────────────────────────────
