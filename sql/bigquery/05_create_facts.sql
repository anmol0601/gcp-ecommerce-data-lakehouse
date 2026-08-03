-- ─────────────────────────────────────────────────────────────────────────────
-- 05_create_facts.sql
-- Build fact tables in the analytics schema using dimensional surrogate keys.
-- Uses CTEs, window functions, and dimension lookups.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── fact_transactions ─────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_transactions` AS
WITH txn AS (
  SELECT * FROM `your-gcp-project-id.staging_schema.stg_transactions`
),
customer_sk AS (
  SELECT customer_id, customer_sk
  FROM `your-gcp-project-id.analytics_schema.dim_customer`
  WHERE is_current = TRUE
),
product_sk AS (
  SELECT product_id, product_sk
  FROM `your-gcp-project-id.analytics_schema.dim_product`
),
payment_sk AS (
  SELECT payment_method, payment_method_sk
  FROM `your-gcp-project-id.analytics_schema.dim_payment_method`
)
SELECT
  txn.transaction_id,
  COALESCE(c.customer_sk,    -1) AS customer_sk,
  COALESCE(p.product_sk,     -1) AS product_sk,
  COALESCE(pm.payment_method_sk, -1) AS payment_method_sk,
  FORMAT_DATE('%Y%m%d', DATE(txn.transaction_timestamp)) AS date_id,
  txn.amount,
  txn.quantity,
  ROUND(txn.amount * txn.quantity, 2) AS gross_revenue,
  txn.status,
  txn.payment_method,
  txn.currency,
  txn.transaction_timestamp,
  txn.year, txn.month, txn.day
FROM txn
LEFT JOIN customer_sk c    ON txn.customer_id   = c.customer_id
LEFT JOIN product_sk  p    ON txn.product_id    = p.product_id
LEFT JOIN payment_sk  pm   ON txn.payment_method = pm.payment_method;

-- ── fact_orders ───────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_orders` AS
WITH ord AS (
  SELECT * FROM `your-gcp-project-id.staging_schema.stg_orders`
),
customer_sk AS (
  SELECT customer_id, customer_sk
  FROM `your-gcp-project-id.analytics_schema.dim_customer`
  WHERE is_current = TRUE
),
-- Count order items per order for enrichment
item_counts AS (
  SELECT order_id, COUNT(*) AS item_count, SUM(quantity) AS total_units
  FROM `your-gcp-project-id.staging_schema.stg_order_items`
  GROUP BY order_id
)
SELECT
  ord.order_id,
  COALESCE(c.customer_sk, -1)           AS customer_sk,
  FORMAT_DATE('%Y%m%d', DATE(ord.order_date)) AS date_id,
  ord.order_status,
  ord.channel,
  ord.total_amount,
  ord.discount_amount,
  ord.shipping_amount,
  ord.tax_amount,
  ord.currency,
  ord.promo_code,
  COALESCE(ic.item_count,    0) AS item_count,
  COALESCE(ic.total_units,   0) AS total_units,
  ord.order_date
FROM ord
LEFT JOIN customer_sk c  ON ord.customer_id = c.customer_id
LEFT JOIN item_counts ic ON ord.order_id    = ic.order_id;

-- ── fact_order_items ──────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_order_items` AS
SELECT
  oi.order_item_id,
  oi.order_id,
  COALESCE(p.product_sk, -1)     AS product_sk,
  FORMAT_DATE('%Y%m%d', DATE(oi.created_at)) AS date_id,
  oi.quantity,
  oi.unit_price,
  oi.discount_pct,
  oi.line_total,
  ROUND(oi.line_total * (1 - oi.discount_pct / 100), 2) AS net_line_total,
  oi.created_at
FROM `your-gcp-project-id.staging_schema.stg_order_items` oi
LEFT JOIN `your-gcp-project-id.analytics_schema.dim_product` p
  ON oi.product_id = p.product_id;

-- ── fact_payments ─────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_payments` AS
SELECT
  pay.payment_id,
  pay.order_id,
  COALESCE(pm.payment_method_sk, -1) AS payment_method_sk,
  FORMAT_DATE('%Y%m%d', DATE(pay.payment_timestamp)) AS date_id,
  pay.amount,
  pay.currency,
  pay.status,
  CASE pay.status WHEN 'success' THEN 1 ELSE 0 END AS is_successful,
  pay.gateway,
  pay.gateway_transaction_id,
  pay.payment_timestamp
FROM `your-gcp-project-id.staging_schema.stg_payments` pay
LEFT JOIN `your-gcp-project-id.analytics_schema.dim_payment_method` pm
  ON pay.payment_method = pm.payment_method;

-- ── fact_shipments ────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_shipments` AS
SELECT
  s.shipment_id,
  s.order_id,
  FORMAT_DATE('%Y%m%d', s.ship_date) AS date_id,
  s.carrier,
  s.tracking_number,
  s.status,
  s.ship_date,
  s.estimated_delivery_date,
  s.actual_delivery_date,
  DATE_DIFF(COALESCE(s.actual_delivery_date, s.estimated_delivery_date),
            s.ship_date, DAY)                        AS transit_days,
  DATE_DIFF(s.actual_delivery_date, s.estimated_delivery_date, DAY) AS delivery_delay_days,
  CASE
    WHEN s.actual_delivery_date IS NULL           THEN 'in_transit'
    WHEN s.actual_delivery_date > s.estimated_delivery_date THEN 'late'
    ELSE 'on_time'
  END                                               AS delivery_performance,
  s.weight_kg,
  s.shipping_cost
FROM `your-gcp-project-id.staging_schema.stg_shipments` s;

-- ── fact_web_events ───────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_web_events` AS
SELECT
  we.event_id,
  COALESCE(c.customer_sk,  -1) AS customer_sk,
  COALESCE(p.product_sk,   -1) AS product_sk,
  FORMAT_DATE('%Y%m%d', DATE(we.event_timestamp)) AS date_id,
  we.session_id,
  we.event_type,
  we.page_url,
  we.referrer,
  we.device_type,
  we.browser,
  we.session_duration_sec,
  CASE we.event_type
    WHEN 'page_view'      THEN 1 WHEN 'product_view' THEN 2
    WHEN 'add_to_cart'    THEN 3 WHEN 'checkout_start' THEN 4
    WHEN 'purchase'       THEN 5 ELSE 0
  END                         AS funnel_stage,
  we.event_timestamp
FROM `your-gcp-project-id.staging_schema.stg_web_events` we
LEFT JOIN `your-gcp-project-id.analytics_schema.dim_customer` c
  ON we.customer_id = c.customer_id AND c.is_current = TRUE
LEFT JOIN `your-gcp-project-id.analytics_schema.dim_product` p
  ON we.product_id = p.product_id;

-- ── fact_inventory_snapshot ───────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.fact_inventory_snapshot` AS
WITH avg_daily_sales AS (
  SELECT
    product_id,
    SUM(quantity) / NULLIF(DATE_DIFF(MAX(DATE(transaction_timestamp)),
                                     MIN(DATE(transaction_timestamp)), DAY), 0) AS avg_daily_units
  FROM `your-gcp-project-id.staging_schema.stg_transactions`
  WHERE status = 'completed'
  GROUP BY product_id
)
SELECT
  inv.snapshot_id,
  COALESCE(p.product_sk, -1)                     AS product_sk,
  FORMAT_DATE('%Y%m%d', inv.snapshot_date)        AS date_id,
  inv.warehouse_id,
  inv.snapshot_date,
  inv.current_stock,
  inv.reserved_stock,
  inv.current_stock - inv.reserved_stock          AS available_stock,
  inv.reorder_point,
  inv.reorder_quantity,
  inv.unit_cost,
  inv.current_stock * inv.unit_cost               AS inventory_value,
  COALESCE(ads.avg_daily_units, 0)                AS avg_daily_sales,
  CASE
    WHEN COALESCE(ads.avg_daily_units, 0) = 0 THEN 9999
    ELSE ROUND((inv.current_stock - inv.reserved_stock) / ads.avg_daily_units, 1)
  END                                             AS days_of_stock_remaining
FROM `your-gcp-project-id.staging_schema.stg_inventory_snapshots` inv
LEFT JOIN `your-gcp-project-id.analytics_schema.dim_product` p ON inv.product_id = p.product_id
LEFT JOIN avg_daily_sales ads ON inv.product_id = ads.product_id;
