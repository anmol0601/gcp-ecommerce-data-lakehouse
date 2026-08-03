-- ─────────────────────────────────────────────────────────────────────────────
-- 04_create_dimensions.sql
-- Build dimension tables in the analytics schema.
-- Uses CTEs, window functions, SAFE_CAST, and SCD Type 2 for dim_customer.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── dim_date ──────────────────────────────────────────────────────────────────
-- Pre-generate a date spine from 2020-01-01 to 2030-12-31.
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.dim_date` AS
WITH date_spine AS (
  SELECT
    DATE_ADD(DATE '2020-01-01', INTERVAL n DAY) AS date
  FROM UNNEST(GENERATE_ARRAY(0, 3999)) AS n
)
SELECT
  FORMAT_DATE('%Y%m%d', date)       AS date_id,
  date,
  EXTRACT(YEAR  FROM date)          AS year,
  EXTRACT(QUARTER FROM date)        AS quarter,
  EXTRACT(MONTH FROM date)          AS month,
  FORMAT_DATE('%B', date)           AS month_name,
  EXTRACT(WEEK  FROM date)          AS week_of_year,
  EXTRACT(DAY   FROM date)          AS day_of_month,
  FORMAT_DATE('%A', date)           AS day_name,
  EXTRACT(DAYOFWEEK FROM date)      AS day_of_week,
  CASE EXTRACT(DAYOFWEEK FROM date)
    WHEN 1 THEN false WHEN 7 THEN false ELSE true
  END                               AS is_weekday,
  date BETWEEN DATE '2024-11-25' AND DATE '2024-12-31'
    OR date BETWEEN DATE '2025-11-24' AND DATE '2025-12-31'
    OR date BETWEEN DATE '2026-11-30' AND DATE '2026-12-31'
                                    AS is_holiday_season,
  FORMAT_DATE('%Y-Q%Q', date)       AS year_quarter,
  FORMAT_DATE('%Y-%m', date)        AS year_month
FROM date_spine;

-- ── dim_customer (SCD Type 2) ─────────────────────────────────────────────────
-- SCD Type 2 tracks historical changes to customer attributes.
-- Each change creates a new row. is_current=TRUE identifies the latest version.
--
-- In a real incremental pipeline, new/changed rows would be identified via
-- a merge source (CDC or change-detection query) and appended with:
--   valid_from = CURRENT_TIMESTAMP()
--   valid_to   = '9999-12-31'
-- while the previous current row gets its valid_to updated.
--
-- For this demo we load a single snapshot treating all rows as current.
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.dim_customer` AS
WITH customer_snapshot AS (
  SELECT
    customer_id,
    customer_name,
    email,
    phone,
    city,
    state,
    country,
    postal_code,
    signup_date,
    tier,
    is_active,
    created_at,
    updated_at,
    -- SCD Type 2 columns
    COALESCE(updated_at, created_at)        AS valid_from,
    CAST('9999-12-31' AS TIMESTAMP)         AS valid_to,
    TRUE                                    AS is_current
  FROM `your-gcp-project-id.staging_schema.stg_customers`
)
SELECT
  -- Surrogate key: deterministic hash for reproducibility
  FARM_FINGERPRINT(CONCAT(customer_id, FORMAT_TIMESTAMP('%Y%m%d', valid_from))) AS customer_sk,
  customer_id,
  customer_name,
  email,
  phone,
  city,
  state,
  country,
  postal_code,
  signup_date,
  tier,
  is_active,
  valid_from,
  valid_to,
  is_current
FROM customer_snapshot;

-- ── dim_product ───────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.dim_product` AS
SELECT
  FARM_FINGERPRINT(product_id)  AS product_sk,
  product_id,
  product_name,
  category,
  subcategory,
  brand,
  sku,
  unit_price,
  cost_price,
  ROUND(unit_price - cost_price, 2)                 AS gross_margin,
  ROUND((unit_price - cost_price) / NULLIF(unit_price, 0) * 100, 2) AS margin_pct,
  weight_kg,
  in_stock,
  rating,
  review_count,
  CASE
    WHEN rating >= 4.5 THEN 'Top Rated'
    WHEN rating >= 3.5 THEN 'Well Rated'
    WHEN rating >= 2.5 THEN 'Average'
    ELSE 'Poorly Rated'
  END AS rating_band,
  CASE
    WHEN unit_price >= 500 THEN 'Premium'
    WHEN unit_price >= 100 THEN 'Mid-Range'
    ELSE 'Budget'
  END AS price_tier
FROM `your-gcp-project-id.staging_schema.stg_products`;

-- ── dim_location ──────────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.dim_location` AS
SELECT DISTINCT
  FARM_FINGERPRINT(CONCAT(COALESCE(country,'?'), '|', COALESCE(state,'?'), '|', COALESCE(city,'?'))) AS location_sk,
  city,
  state,
  country,
  postal_code
FROM `your-gcp-project-id.staging_schema.stg_customers`
WHERE country IS NOT NULL;

-- ── dim_payment_method ────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.analytics_schema.dim_payment_method` AS
WITH methods AS (
  SELECT DISTINCT LOWER(TRIM(payment_method)) AS payment_method
  FROM `your-gcp-project-id.staging_schema.stg_transactions`
  UNION DISTINCT
  SELECT DISTINCT LOWER(TRIM(payment_method))
  FROM `your-gcp-project-id.staging_schema.stg_payments`
)
SELECT
  FARM_FINGERPRINT(payment_method) AS payment_method_sk,
  payment_method,
  CASE payment_method
    WHEN 'credit_card'    THEN 'Card'
    WHEN 'debit_card'     THEN 'Card'
    WHEN 'paypal'         THEN 'Digital Wallet'
    WHEN 'bank_transfer'  THEN 'Bank'
    WHEN 'crypto'         THEN 'Crypto'
    WHEN 'gift_card'      THEN 'Gift Card'
    ELSE 'Other'
  END AS payment_category
FROM methods;
