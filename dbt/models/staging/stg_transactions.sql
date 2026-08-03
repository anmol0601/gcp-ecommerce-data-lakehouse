-- dbt staging model: stg_transactions
-- Reads from external table, deduplicates, and casts types.
{{ config(materialized='table', schema='staging_schema') }}

WITH source AS (
    SELECT * FROM {{ source('staging_schema', 'transactions_external') }}
),
deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id
            ORDER BY transaction_timestamp DESC
        ) AS _row_num
    FROM source
    WHERE transaction_id IS NOT NULL
)
SELECT
    transaction_id,
    customer_id,
    product_id,
    SAFE_CAST(amount     AS FLOAT64) AS amount,
    SAFE_CAST(quantity   AS INT64)   AS quantity,
    LOWER(TRIM(status))              AS status,
    LOWER(TRIM(payment_method))      AS payment_method,
    UPPER(TRIM(currency))            AS currency,
    SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', transaction_timestamp) AS transaction_timestamp,
    year, month, day
FROM deduplicated
WHERE _row_num = 1
  AND SAFE_CAST(amount   AS FLOAT64) >= 0
  AND SAFE_CAST(quantity AS INT64)   >  0
