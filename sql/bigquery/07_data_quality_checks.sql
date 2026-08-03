-- ─────────────────────────────────────────────────────────────────────────────
-- 07_data_quality_checks.sql
-- BigQuery SQL-based data quality checks.
-- Each query returns rows only when the check FAILS (count > 0 = problem).
-- ─────────────────────────────────────────────────────────────────────────────

-- ── 1. NULL customer_id in fact_transactions ──────────────────────────────────
SELECT
  'null_customer_id_in_transactions' AS check_name,
  'CRITICAL'                          AS severity,
  COUNT(*)                            AS failed_rows,
  'Null customer_id detected in fact_transactions. Check upstream ingestion.' AS action
FROM `your-gcp-project-id.analytics_schema.fact_transactions`
WHERE customer_sk = -1   -- -1 surrogate key means lookup failed (customer_id was null)
HAVING COUNT(*) > 0;

-- ── 2. NULL transaction_id ────────────────────────────────────────────────────
SELECT
  'null_transaction_id'  AS check_name,
  'CRITICAL'             AS severity,
  COUNT(*)               AS failed_rows,
  'Remove rows with null transaction_id in ETL.' AS action
FROM `your-gcp-project-id.staging_schema.stg_transactions`
WHERE transaction_id IS NULL
HAVING COUNT(*) > 0;

-- ── 3. Negative amount in transactions ────────────────────────────────────────
SELECT
  'negative_transaction_amount' AS check_name,
  'ERROR'                        AS severity,
  COUNT(*)                       AS failed_rows,
  'Clip or reject negative amounts in cloud_function_transform.py.' AS action
FROM `your-gcp-project-id.analytics_schema.fact_transactions`
WHERE amount < 0
HAVING COUNT(*) > 0;

-- ── 4. Non-positive quantity ──────────────────────────────────────────────────
SELECT
  'non_positive_quantity' AS check_name,
  'ERROR'                  AS severity,
  COUNT(*)                 AS failed_rows,
  'Floor quantity at 1 in ETL cleaning step.' AS action
FROM `your-gcp-project-id.analytics_schema.fact_transactions`
WHERE quantity <= 0
HAVING COUNT(*) > 0;

-- ── 5. Product rating out of range ────────────────────────────────────────────
SELECT
  'product_rating_out_of_range' AS check_name,
  'WARNING'                      AS severity,
  COUNT(*)                       AS failed_rows,
  'Clamp rating to [1.0, 5.0] during product ingestion.' AS action
FROM `your-gcp-project-id.analytics_schema.dim_product`
WHERE rating NOT BETWEEN 1.0 AND 5.0
HAVING COUNT(*) > 0;

-- ── 6. Orphaned order_items (no matching order) ───────────────────────────────
SELECT
  'orphaned_order_items' AS check_name,
  'ERROR'                 AS severity,
  COUNT(*)                AS failed_rows,
  'Filter order_items that have no matching order before loading fact_order_items.' AS action
FROM `your-gcp-project-id.analytics_schema.fact_order_items` oi
LEFT JOIN `your-gcp-project-id.analytics_schema.fact_orders` o USING (order_id)
WHERE o.order_id IS NULL
HAVING COUNT(*) > 0;

-- ── 7. Orphaned transactions (no matching customer) ───────────────────────────
SELECT
  'orphaned_transactions_no_customer' AS check_name,
  'ERROR'                              AS severity,
  COUNT(*)                             AS failed_rows,
  'Investigate customer records missing from dim_customer.' AS action
FROM `your-gcp-project-id.analytics_schema.fact_transactions`
WHERE customer_sk = -1
HAVING COUNT(*) > 0;

-- ── 8. Duplicate transaction_id in staging ────────────────────────────────────
SELECT
  'duplicate_transaction_id' AS check_name,
  'CRITICAL'                  AS severity,
  COUNT(*) - COUNT(DISTINCT transaction_id) AS failed_rows,
  'Apply ROW_NUMBER() deduplication in stg_transactions.' AS action
FROM `your-gcp-project-id.staging_schema.stg_transactions`
HAVING COUNT(*) - COUNT(DISTINCT transaction_id) > 0;

-- ── 9. Data freshness — latest transaction older than 48 hours ────────────────
SELECT
  'transaction_freshness_48h'  AS check_name,
  'WARNING'                     AS severity,
  1                             AS failed_rows,
  CONCAT('Latest transaction is ', CAST(DATE_DIFF(CURRENT_DATE(), DATE(MAX(transaction_timestamp)), DAY), STRING), ' days old. Expected: ≤ 2 days.') AS action
FROM `your-gcp-project-id.staging_schema.stg_transactions`
HAVING MAX(transaction_timestamp) < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 48 HOUR);

-- ── 10. Payment success rate below 90% ────────────────────────────────────────
SELECT
  'payment_success_rate_below_90pct' AS check_name,
  'WARNING'                           AS severity,
  COUNT(*) - SUM(is_successful)       AS failed_payments,
  CONCAT('Success rate: ', CAST(ROUND(AVG(is_successful) * 100, 1) AS STRING), '%. Threshold: 90%. Investigate gateway errors.') AS action
FROM `your-gcp-project-id.analytics_schema.fact_payments`
HAVING AVG(is_successful) < 0.90;

-- ── Summary view: count all DQ failures across checks ─────────────────────────
-- Wrap each check as a subquery and UNION ALL for a single report.
-- (Abbreviated example — expand with all 10 checks above.)
--
-- SELECT check_name, severity, failed_rows, action
-- FROM (
--   <check_1 query>
--   UNION ALL
--   <check_2 query>
--   ...
-- )
-- ORDER BY severity, check_name;
