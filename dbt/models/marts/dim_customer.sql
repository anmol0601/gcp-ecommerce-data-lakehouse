-- dbt mart model: dim_customer (SCD Type 2)
{{ config(materialized='table', schema='analytics_schema') }}

WITH customer_snapshot AS (
    SELECT
        customer_id,
        customer_name,
        email,
        city,
        state,
        country,
        signup_date,
        tier,
        is_active,
        created_at,
        updated_at,
        COALESCE(updated_at, created_at)    AS valid_from,
        CAST('9999-12-31' AS TIMESTAMP)     AS valid_to,
        TRUE                                AS is_current
    FROM {{ ref('stg_customers') }}
)
SELECT
    FARM_FINGERPRINT(CONCAT(customer_id,
        FORMAT_TIMESTAMP('%Y%m%d', valid_from))) AS customer_sk,
    customer_id,
    customer_name,
    email,
    city,
    state,
    country,
    signup_date,
    tier,
    is_active,
    valid_from,
    valid_to,
    is_current
FROM customer_snapshot
