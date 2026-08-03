-- dbt mart model: fact_transactions
{{ config(materialized='table', schema='analytics_schema') }}

WITH txn AS (
    SELECT * FROM {{ ref('stg_transactions') }}
),
dim_customer AS (
    SELECT customer_id, customer_sk
    FROM {{ ref('dim_customer') }}
    WHERE is_current = TRUE
)
SELECT
    txn.transaction_id,
    COALESCE(dc.customer_sk, -1)            AS customer_sk,
    txn.product_id,
    FORMAT_DATE('%Y%m%d', DATE(txn.transaction_timestamp)) AS date_id,
    txn.amount,
    txn.quantity,
    ROUND(txn.amount * txn.quantity, 2)     AS gross_revenue,
    txn.status,
    txn.payment_method,
    txn.currency,
    txn.transaction_timestamp,
    txn.year,
    txn.month,
    txn.day
FROM txn
LEFT JOIN dim_customer dc ON txn.customer_id = dc.customer_id
