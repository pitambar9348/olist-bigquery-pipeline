-- grain: one row per customer_id

{{
  config(
    materialized = 'view',
    )
}}

WITH source AS (
    SELECT * FROM {{ source('olist_raw', 'customers') }}
),
cleaned AS (
    SELECT
        NULLIF(TRIM(LOWER(customer_id)), '') AS customer_id,
        NULLIF(TRIM(LOWER(customer_unique_id)), '') AS customer_unique_id,
        NULLIF(TRIM(customer_zip_code_prefix), '') AS customer_zip_code_prefix,
        NULLIF(TRIM(INITCAP(customer_city)), '') AS customer_city,
        NULLIF(TRIM(UPPER(customer_state)), '') AS customer_state
    FROM source
)
SELECT * FROM cleaned