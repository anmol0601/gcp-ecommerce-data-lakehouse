-- ─────────────────────────────────────────────────────────────────────────────
-- 03_create_staging_tables.sql
-- Create staging tables from external tables.
-- Applies: type casting, timestamp standardisation, deduplication,
--          status normalisation, and clean column exposure.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── stg_transactions ──────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_transactions` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY transaction_id
      ORDER BY transaction_timestamp DESC
    ) AS _row_num
  FROM `your-gcp-project-id.staging_schema.transactions_external`
  WHERE transaction_id IS NOT NULL
)
SELECT
  transaction_id,
  customer_id,
  product_id,
  SAFE_CAST(amount      AS FLOAT64)   AS amount,
  SAFE_CAST(quantity    AS INT64)     AS quantity,
  LOWER(TRIM(status))                 AS status,
  LOWER(TRIM(payment_method))         AS payment_method,
  UPPER(TRIM(currency))               AS currency,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', transaction_timestamp) AS transaction_timestamp,
  year, month, day
FROM deduplicated
WHERE _row_num = 1
  AND SAFE_CAST(amount AS FLOAT64) >= 0
  AND SAFE_CAST(quantity AS INT64) > 0;

-- ── stg_customers ─────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_customers` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY customer_id
      ORDER BY updated_at DESC
    ) AS _row_num
  FROM `your-gcp-project-id.staging_schema.customers_external`
  WHERE customer_id IS NOT NULL
)
SELECT
  customer_id,
  TRIM(first_name)                    AS first_name,
  TRIM(last_name)                     AS last_name,
  CONCAT(TRIM(first_name), ' ', TRIM(last_name)) AS customer_name,
  LOWER(TRIM(email))                  AS email,
  TRIM(phone)                         AS phone,
  TRIM(city)                          AS city,
  TRIM(state)                         AS state,
  UPPER(TRIM(country))                AS country,
  TRIM(postal_code)                   AS postal_code,
  SAFE.PARSE_DATE('%Y-%m-%d', signup_date) AS signup_date,
  UPPER(TRIM(tier))                   AS tier,
  SAFE_CAST(is_active AS BOOL)        AS is_active,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', created_at) AS created_at,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', updated_at) AS updated_at
FROM deduplicated
WHERE _row_num = 1;

-- ── stg_products ──────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_products` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY created_at DESC) AS _row_num
  FROM `your-gcp-project-id.staging_schema.products_external`
  WHERE product_id IS NOT NULL
)
SELECT
  product_id,
  TRIM(product_name)                  AS product_name,
  TRIM(category)                      AS category,
  TRIM(subcategory)                   AS subcategory,
  TRIM(brand)                         AS brand,
  TRIM(sku)                           AS sku,
  SAFE_CAST(unit_price  AS FLOAT64)   AS unit_price,
  SAFE_CAST(cost_price  AS FLOAT64)   AS cost_price,
  SAFE_CAST(weight_kg   AS FLOAT64)   AS weight_kg,
  SAFE_CAST(in_stock    AS BOOL)      AS in_stock,
  SAFE_CAST(rating      AS FLOAT64)   AS rating,
  SAFE_CAST(review_count AS INT64)    AS review_count,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', created_at) AS created_at
FROM deduplicated
WHERE _row_num = 1
  AND SAFE_CAST(unit_price AS FLOAT64) > 0;

-- ── stg_orders ────────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_orders` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC) AS _row_num
  FROM `your-gcp-project-id.staging_schema.orders_external`
  WHERE order_id IS NOT NULL
)
SELECT
  order_id,
  customer_id,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', order_date)    AS order_date,
  LOWER(TRIM(order_status))                                 AS order_status,
  LOWER(TRIM(channel))                                      AS channel,
  SAFE_CAST(total_amount    AS FLOAT64)                     AS total_amount,
  COALESCE(SAFE_CAST(discount_amount AS FLOAT64), 0.0)      AS discount_amount,
  COALESCE(SAFE_CAST(shipping_amount AS FLOAT64), 0.0)      AS shipping_amount,
  COALESCE(SAFE_CAST(tax_amount      AS FLOAT64), 0.0)      AS tax_amount,
  UPPER(TRIM(currency))                                     AS currency,
  promo_code
FROM deduplicated
WHERE _row_num = 1
  AND SAFE_CAST(total_amount AS FLOAT64) >= 0;

-- ── stg_order_items ───────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_order_items` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY order_item_id ORDER BY created_at DESC) AS _row_num
  FROM `your-gcp-project-id.staging_schema.order_items_external`
  WHERE order_item_id IS NOT NULL
)
SELECT
  order_item_id,
  order_id,
  product_id,
  SAFE_CAST(quantity        AS INT64)   AS quantity,
  SAFE_CAST(unit_price      AS FLOAT64) AS unit_price,
  SAFE_CAST(discount_pct    AS FLOAT64) AS discount_pct,
  SAFE_CAST(line_total      AS FLOAT64) AS line_total,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', created_at) AS created_at
FROM deduplicated
WHERE _row_num = 1
  AND SAFE_CAST(quantity AS INT64) > 0;

-- ── stg_payments ──────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_payments` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY payment_timestamp DESC) AS _row_num
  FROM `your-gcp-project-id.staging_schema.payments_external`
  WHERE payment_id IS NOT NULL
)
SELECT
  payment_id,
  order_id,
  LOWER(TRIM(payment_method))   AS payment_method,
  SAFE_CAST(amount AS FLOAT64)  AS amount,
  UPPER(TRIM(currency))         AS currency,
  LOWER(TRIM(status))           AS status,
  LOWER(TRIM(gateway))          AS gateway,
  gateway_transaction_id,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', payment_timestamp) AS payment_timestamp
FROM deduplicated
WHERE _row_num = 1;

-- ── stg_shipments ─────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_shipments` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY created_at DESC) AS _row_num
  FROM `your-gcp-project-id.staging_schema.shipments_external`
  WHERE shipment_id IS NOT NULL
)
SELECT
  shipment_id,
  order_id,
  TRIM(carrier)                               AS carrier,
  tracking_number,
  LOWER(TRIM(status))                         AS status,
  SAFE.PARSE_DATE('%Y-%m-%d', ship_date)      AS ship_date,
  SAFE.PARSE_DATE('%Y-%m-%d', estimated_delivery_date) AS estimated_delivery_date,
  SAFE.PARSE_DATE('%Y-%m-%d', actual_delivery_date)    AS actual_delivery_date,
  SAFE_CAST(weight_kg      AS FLOAT64)        AS weight_kg,
  SAFE_CAST(shipping_cost  AS FLOAT64)        AS shipping_cost
FROM deduplicated
WHERE _row_num = 1;

-- ── stg_web_events ────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_web_events` AS
SELECT
  event_id,
  customer_id,
  session_id,
  LOWER(TRIM(event_type))     AS event_type,
  product_id,
  page_url,
  LOWER(referrer)             AS referrer,
  LOWER(TRIM(device_type))    AS device_type,
  LOWER(TRIM(browser))        AS browser,
  SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', event_timestamp) AS event_timestamp,
  SAFE_CAST(session_duration_sec AS INT64) AS session_duration_sec
FROM `your-gcp-project-id.staging_schema.web_events_external`
WHERE event_id IS NOT NULL;

-- ── stg_inventory_snapshots ───────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.staging_schema.stg_inventory_snapshots` AS
WITH deduplicated AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY snapshot_id ORDER BY created_at DESC) AS _row_num
  FROM `your-gcp-project-id.staging_schema.inventory_snapshots_external`
  WHERE snapshot_id IS NOT NULL
)
SELECT
  snapshot_id,
  product_id,
  TRIM(warehouse_id)                          AS warehouse_id,
  SAFE.PARSE_DATE('%Y-%m-%d', snapshot_date)  AS snapshot_date,
  SAFE_CAST(current_stock   AS INT64)         AS current_stock,
  SAFE_CAST(reserved_stock  AS INT64)         AS reserved_stock,
  SAFE_CAST(reorder_point   AS INT64)         AS reorder_point,
  SAFE_CAST(reorder_quantity AS INT64)        AS reorder_quantity,
  SAFE_CAST(unit_cost        AS FLOAT64)      AS unit_cost
FROM deduplicated
WHERE _row_num = 1
  AND SAFE_CAST(current_stock AS INT64) >= 0;
