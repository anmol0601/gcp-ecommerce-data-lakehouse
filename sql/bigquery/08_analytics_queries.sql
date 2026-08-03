-- ─────────────────────────────────────────────────────────────────────────────
-- 08_analytics_queries.sql
-- Sample analytics queries over curated marts.
-- These are Looker Studio / ad-hoc exploration queries.
-- ─────────────────────────────────────────────────────────────────────────────

-- ── 1. Daily revenue trend (last 90 days) ────────────────────────────────────
SELECT
  date,
  revenue,
  completed_revenue,
  order_count        AS orders,
  avg_transaction_value,
  rolling_7d_revenue,
  mtd_revenue
FROM `your-gcp-project-id.curated_marts.mart_daily_revenue`
WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL 90 DAY)
ORDER BY date DESC;

-- ── 2. Top 10 products by revenue ────────────────────────────────────────────
SELECT
  revenue_rank,
  product_id,
  product_name,
  category,
  brand,
  total_revenue,
  total_units_sold,
  unique_buyers,
  avg_transaction_value,
  revenue_share_pct
FROM `your-gcp-project-id.curated_marts.mart_top_products`
ORDER BY revenue_rank
LIMIT 10;

-- ── 3. Revenue by product category ───────────────────────────────────────────
SELECT
  category,
  SUM(total_revenue)              AS category_revenue,
  SUM(total_units_sold)           AS category_units,
  COUNT(DISTINCT product_id)      AS product_count,
  ROUND(AVG(avg_transaction_value), 2) AS avg_order_value,
  ROUND(SUM(total_revenue) / SUM(SUM(total_revenue)) OVER () * 100, 2) AS revenue_share_pct
FROM `your-gcp-project-id.curated_marts.mart_top_products`
GROUP BY 1
ORDER BY category_revenue DESC;

-- ── 4. Customer lifetime value — top 20 customers ────────────────────────────
SELECT
  customer_id,
  customer_name,
  tier,
  country,
  total_revenue,
  order_count,
  avg_order_value,
  customer_segment,
  churn_risk,
  days_since_last_order,
  annual_revenue_rate
FROM `your-gcp-project-id.curated_marts.mart_customer_lifetime_value`
ORDER BY total_revenue DESC
LIMIT 20;

-- ── 5. Repeat purchase rate by customer segment ───────────────────────────────
SELECT
  customer_segment,
  COUNT(*)                        AS customer_count,
  ROUND(AVG(order_count), 1)      AS avg_orders,
  ROUND(AVG(total_revenue), 2)    AS avg_clv,
  ROUND(AVG(avg_order_value), 2)  AS avg_order_value,
  SUM(CASE WHEN order_count >= 2 THEN 1 ELSE 0 END) AS repeat_buyers,
  ROUND(SUM(CASE WHEN order_count >= 2 THEN 1 ELSE 0 END)
        / COUNT(*) * 100, 2)      AS repeat_purchase_rate_pct
FROM `your-gcp-project-id.curated_marts.mart_customer_lifetime_value`
GROUP BY 1
ORDER BY avg_clv DESC;

-- ── 6. Customer retention cohort (month-over-month) ──────────────────────────
SELECT
  FORMAT_DATE('%Y-%m', cohort_month) AS cohort,
  months_since_cohort                AS month_number,
  cohort_customers,
  retained_customers,
  retention_rate_pct
FROM `your-gcp-project-id.curated_marts.mart_customer_retention`
WHERE months_since_cohort <= 12
ORDER BY cohort_month, months_since_cohort;

-- ── 7. Geographic revenue distribution ───────────────────────────────────────
SELECT
  country,
  state,
  city,
  transaction_count,
  unique_customers,
  total_revenue,
  avg_order_value,
  ROUND(total_revenue / SUM(total_revenue) OVER () * 100, 2) AS revenue_share_pct
FROM `your-gcp-project-id.curated_marts.mart_geographic_sales`
ORDER BY total_revenue DESC
LIMIT 50;

-- ── 8. Payment success rate by method and date ───────────────────────────────
SELECT
  date,
  payment_method,
  payment_category,
  total_attempts,
  successful_payments,
  failed_payments,
  success_rate_pct,
  successful_amount
FROM `your-gcp-project-id.curated_marts.mart_payment_success_rate`
WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
ORDER BY date DESC, payment_method;

-- ── 9. Inventory risk report ──────────────────────────────────────────────────
SELECT
  warehouse_id,
  product_id,
  product_name,
  category,
  current_stock,
  available_stock,
  avg_daily_sales,
  days_of_stock_remaining,
  inventory_value,
  risk_level,
  needs_reorder
FROM `your-gcp-project-id.curated_marts.mart_inventory_risk`
WHERE risk_level IN ('CRITICAL', 'HIGH', 'OUT_OF_STOCK')
ORDER BY
  CASE risk_level
    WHEN 'OUT_OF_STOCK' THEN 1
    WHEN 'CRITICAL'     THEN 2
    WHEN 'HIGH'         THEN 3
    ELSE 4
  END,
  days_of_stock_remaining ASC;

-- ── 10. Conversion funnel by month ────────────────────────────────────────────
SELECT
  year_month,
  page_views,
  product_views,
  add_to_cart,
  checkout_starts,
  purchases,
  overall_conversion_rate_pct,
  ROUND(SAFE_DIVIDE(product_views, page_views) * 100, 2)    AS browse_rate_pct,
  ROUND(SAFE_DIVIDE(add_to_cart, product_views) * 100, 2)   AS atc_rate_pct,
  ROUND(SAFE_DIVIDE(purchases, add_to_cart) * 100, 2)       AS checkout_rate_pct
FROM `your-gcp-project-id.curated_marts.mart_conversion_funnel`
ORDER BY year_month DESC;

-- ── 11. Average delivery time by carrier ─────────────────────────────────────
SELECT
  carrier,
  COUNT(*)                                      AS shipment_count,
  ROUND(AVG(transit_days), 1)                   AS avg_transit_days,
  ROUND(AVG(delivery_delay_days), 1)            AS avg_delay_days,
  SUM(CASE WHEN delivery_performance = 'late' THEN 1 ELSE 0 END) AS late_shipments,
  ROUND(SUM(CASE WHEN delivery_performance = 'late' THEN 1 ELSE 0 END)
        / COUNT(*) * 100, 2)                    AS late_rate_pct,
  ROUND(AVG(shipping_cost), 2)                  AS avg_shipping_cost
FROM `your-gcp-project-id.analytics_schema.fact_shipments`
WHERE actual_delivery_date IS NOT NULL
GROUP BY 1
ORDER BY late_rate_pct DESC;
