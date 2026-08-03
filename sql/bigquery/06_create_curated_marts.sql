-- ─────────────────────────────────────────────────────────────────────────────
-- 06_create_curated_marts.sql
-- Build business-facing aggregated mart tables in curated_marts dataset.
-- These tables power Looker Studio dashboards directly.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── mart_daily_revenue ────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_daily_revenue` AS
SELECT
  dd.date,
  dd.year,
  dd.month,
  dd.month_name,
  dd.day_of_month,
  dd.day_name,
  dd.is_weekday,
  dd.is_holiday_season,
  COUNT(DISTINCT ft.transaction_id)                           AS transaction_count,
  COUNT(DISTINCT ft.customer_sk)                              AS unique_customers,
  SUM(ft.gross_revenue)                                       AS revenue,
  SUM(CASE WHEN ft.status = 'completed' THEN ft.gross_revenue ELSE 0 END) AS completed_revenue,
  ROUND(AVG(ft.amount), 2)                                    AS avg_transaction_value,
  SUM(ft.quantity)                                            AS units_sold,
  -- Rolling 7-day revenue window
  SUM(SUM(ft.gross_revenue)) OVER (
    ORDER BY dd.date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
  )                                                           AS rolling_7d_revenue,
  -- Month-to-date revenue
  SUM(SUM(ft.gross_revenue)) OVER (
    PARTITION BY dd.year, dd.month ORDER BY dd.date
  )                                                           AS mtd_revenue
FROM `your-gcp-project-id.analytics_schema.fact_transactions` ft
JOIN `your-gcp-project-id.analytics_schema.dim_date` dd ON ft.date_id = dd.date_id
WHERE ft.status = 'completed'
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;

-- ── mart_top_products ─────────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_top_products` AS
WITH product_stats AS (
  SELECT
    ft.product_sk,
    dp.product_id,
    dp.product_name,
    dp.category,
    dp.subcategory,
    dp.brand,
    dp.unit_price,
    dp.price_tier,
    dp.rating,
    dp.rating_band,
    SUM(ft.gross_revenue)               AS total_revenue,
    SUM(ft.quantity)                    AS total_units_sold,
    COUNT(DISTINCT ft.transaction_id)   AS transaction_count,
    COUNT(DISTINCT ft.customer_sk)      AS unique_buyers,
    ROUND(AVG(ft.amount), 2)            AS avg_transaction_value
  FROM `your-gcp-project-id.analytics_schema.fact_transactions` ft
  JOIN `your-gcp-project-id.analytics_schema.dim_product` dp ON ft.product_sk = dp.product_sk
  WHERE ft.status = 'completed'
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
)
SELECT
  *,
  RANK() OVER (ORDER BY total_revenue DESC)                   AS revenue_rank,
  RANK() OVER (ORDER BY total_units_sold DESC)                AS units_rank,
  RANK() OVER (PARTITION BY category ORDER BY total_revenue DESC) AS category_revenue_rank,
  ROUND(total_revenue / SUM(total_revenue) OVER () * 100, 2) AS revenue_share_pct
FROM product_stats;

-- ── mart_customer_lifetime_value ──────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_customer_lifetime_value` AS
WITH customer_orders AS (
  SELECT
    ft.customer_sk,
    dc.customer_id,
    dc.customer_name,
    dc.email,
    dc.city,
    dc.country,
    dc.tier,
    dc.signup_date,
    COUNT(DISTINCT ft.transaction_id)              AS order_count,
    SUM(ft.gross_revenue)                          AS total_revenue,
    ROUND(AVG(ft.amount), 2)                       AS avg_order_value,
    MIN(DATE(ft.transaction_timestamp))            AS first_order_date,
    MAX(DATE(ft.transaction_timestamp))            AS last_order_date,
    DATE_DIFF(CURRENT_DATE(), dc.signup_date, DAY) AS customer_age_days,
    DATE_DIFF(CURRENT_DATE(), MAX(DATE(ft.transaction_timestamp)), DAY) AS days_since_last_order
  FROM `your-gcp-project-id.analytics_schema.fact_transactions` ft
  JOIN `your-gcp-project-id.analytics_schema.dim_customer` dc
    ON ft.customer_sk = dc.customer_sk
  WHERE ft.status = 'completed' AND dc.is_current = TRUE
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
)
SELECT
  *,
  ROUND(total_revenue / NULLIF(customer_age_days, 0) * 365, 2) AS annual_revenue_rate,
  CASE
    WHEN total_revenue >= 5000 AND order_count >= 10 THEN 'VIP'
    WHEN total_revenue >= 1000 OR order_count >= 5   THEN 'Loyal'
    WHEN order_count >= 2                            THEN 'Repeat'
    ELSE 'One-Time'
  END AS customer_segment,
  CASE
    WHEN days_since_last_order <= 30  THEN 'Active'
    WHEN days_since_last_order <= 90  THEN 'At Risk'
    WHEN days_since_last_order <= 180 THEN 'Churning'
    ELSE 'Churned'
  END AS churn_risk
FROM customer_orders;

-- ── mart_customer_retention ───────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_customer_retention` AS
WITH cohort_orders AS (
  SELECT
    dc.customer_id,
    DATE_TRUNC(dc.signup_date, MONTH)                  AS cohort_month,
    DATE_TRUNC(DATE(ft.transaction_timestamp), MONTH)  AS order_month
  FROM `your-gcp-project-id.analytics_schema.fact_transactions` ft
  JOIN `your-gcp-project-id.analytics_schema.dim_customer` dc ON ft.customer_sk = dc.customer_sk
  WHERE ft.status = 'completed' AND dc.is_current = TRUE
),
cohort_size AS (
  SELECT cohort_month, COUNT(DISTINCT customer_id) AS cohort_customers
  FROM cohort_orders
  GROUP BY cohort_month
),
monthly_retention AS (
  SELECT
    co.cohort_month,
    co.order_month,
    DATE_DIFF(co.order_month, co.cohort_month, MONTH) AS months_since_cohort,
    COUNT(DISTINCT co.customer_id) AS retained_customers
  FROM cohort_orders co
  GROUP BY 1, 2, 3
)
SELECT
  mr.cohort_month,
  mr.order_month,
  mr.months_since_cohort,
  mr.retained_customers,
  cs.cohort_customers,
  ROUND(mr.retained_customers / cs.cohort_customers * 100, 2) AS retention_rate_pct
FROM monthly_retention mr
JOIN cohort_size cs ON mr.cohort_month = cs.cohort_month
ORDER BY cohort_month, months_since_cohort;

-- ── mart_geographic_sales ─────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_geographic_sales` AS
SELECT
  dl.country,
  dl.state,
  dl.city,
  COUNT(DISTINCT ft.transaction_id)   AS transaction_count,
  COUNT(DISTINCT ft.customer_sk)      AS unique_customers,
  SUM(ft.gross_revenue)               AS total_revenue,
  ROUND(AVG(ft.amount), 2)            AS avg_order_value,
  SUM(ft.quantity)                    AS units_sold
FROM `your-gcp-project-id.analytics_schema.fact_transactions` ft
JOIN `your-gcp-project-id.analytics_schema.dim_customer` dc ON ft.customer_sk = dc.customer_sk
JOIN `your-gcp-project-id.analytics_schema.dim_location` dl
  ON dc.city = dl.city AND dc.country = dl.country
WHERE ft.status = 'completed' AND dc.is_current = TRUE
GROUP BY 1, 2, 3;

-- ── mart_payment_success_rate ─────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_payment_success_rate` AS
SELECT
  dd.date,
  fp.payment_method,
  dpm.payment_category,
  COUNT(*)                                                AS total_attempts,
  SUM(fp.is_successful)                                   AS successful_payments,
  COUNT(*) - SUM(fp.is_successful)                        AS failed_payments,
  ROUND(SUM(fp.is_successful) / COUNT(*) * 100, 2)        AS success_rate_pct,
  SUM(CASE WHEN fp.is_successful = 1 THEN fp.amount ELSE 0 END) AS successful_amount,
  SUM(fp.amount)                                          AS total_attempted_amount
FROM `your-gcp-project-id.analytics_schema.fact_payments` fp
JOIN `your-gcp-project-id.analytics_schema.dim_date` dd ON fp.date_id = dd.date_id
JOIN `your-gcp-project-id.analytics_schema.dim_payment_method` dpm ON fp.payment_method_sk = dpm.payment_method_sk
GROUP BY 1, 2, 3;

-- ── mart_inventory_risk ───────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_inventory_risk` AS
WITH latest_snapshot AS (
  SELECT
    product_sk,
    warehouse_id,
    snapshot_date,
    current_stock,
    reserved_stock,
    available_stock,
    reorder_point,
    reorder_quantity,
    unit_cost,
    inventory_value,
    avg_daily_sales,
    days_of_stock_remaining,
    ROW_NUMBER() OVER (PARTITION BY product_sk, warehouse_id ORDER BY snapshot_date DESC) AS rn
  FROM `your-gcp-project-id.analytics_schema.fact_inventory_snapshot`
)
SELECT
  ls.warehouse_id,
  dp.product_id,
  dp.product_name,
  dp.category,
  dp.brand,
  ls.snapshot_date,
  ls.current_stock,
  ls.reserved_stock,
  ls.available_stock,
  ls.reorder_point,
  ls.avg_daily_sales,
  ls.days_of_stock_remaining,
  ls.inventory_value,
  CASE
    WHEN ls.available_stock <= 0              THEN 'OUT_OF_STOCK'
    WHEN ls.days_of_stock_remaining <= 7      THEN 'CRITICAL'
    WHEN ls.days_of_stock_remaining <= 14     THEN 'HIGH'
    WHEN ls.available_stock <= ls.reorder_point THEN 'MEDIUM'
    ELSE 'OK'
  END AS risk_level,
  ls.available_stock <= ls.reorder_point AS needs_reorder
FROM latest_snapshot ls
JOIN `your-gcp-project-id.analytics_schema.dim_product` dp ON ls.product_sk = dp.product_sk
WHERE ls.rn = 1;

-- ── mart_conversion_funnel ────────────────────────────────────────────────────
CREATE OR REPLACE TABLE `your-gcp-project-id.curated_marts.mart_conversion_funnel` AS
WITH funnel_events AS (
  SELECT
    dd.date,
    dd.year_month,
    we.event_type,
    COUNT(DISTINCT we.session_id)   AS sessions,
    COUNT(DISTINCT we.customer_sk)  AS unique_users
  FROM `your-gcp-project-id.analytics_schema.fact_web_events` we
  JOIN `your-gcp-project-id.analytics_schema.dim_date` dd ON we.date_id = dd.date_id
  GROUP BY 1, 2, 3
)
SELECT
  year_month,
  MAX(CASE WHEN event_type = 'page_view'      THEN sessions END) AS page_views,
  MAX(CASE WHEN event_type = 'product_view'   THEN sessions END) AS product_views,
  MAX(CASE WHEN event_type = 'add_to_cart'    THEN sessions END) AS add_to_cart,
  MAX(CASE WHEN event_type = 'checkout_start' THEN sessions END) AS checkout_starts,
  MAX(CASE WHEN event_type = 'purchase'       THEN sessions END) AS purchases,
  ROUND(
    SAFE_DIVIDE(MAX(CASE WHEN event_type = 'purchase'  THEN sessions END),
                MAX(CASE WHEN event_type = 'page_view' THEN sessions END)) * 100, 2
  ) AS overall_conversion_rate_pct
FROM funnel_events
GROUP BY year_month
ORDER BY year_month;
