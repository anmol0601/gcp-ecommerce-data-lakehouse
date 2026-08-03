-- dbt staging model: stg_customers
{{ config(materialized='table', schema='staging_schema') }}

WITH source AS (
    SELECT * FROM {{ source('staging_schema', 'customers_external') }}
),
deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS _row_num
    FROM source
    WHERE customer_id IS NOT NULL
)
SELECT
    customer_id,
    TRIM(first_name)                            AS first_name,
    TRIM(last_name)                             AS last_name,
    CONCAT(TRIM(first_name), ' ', TRIM(last_name)) AS customer_name,
    LOWER(TRIM(email))                          AS email,
    TRIM(city)                                  AS city,
    TRIM(state)                                 AS state,
    UPPER(TRIM(country))                        AS country,
    SAFE.PARSE_DATE('%Y-%m-%d', signup_date)    AS signup_date,
    UPPER(TRIM(tier))                           AS tier,
    SAFE_CAST(is_active AS BOOL)                AS is_active,
    SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', created_at) AS created_at,
    SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', updated_at) AS updated_at
FROM deduplicated
WHERE _row_num = 1
