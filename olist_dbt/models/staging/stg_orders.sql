-- grain: one row per order

{{
  config(
    materialized = 'view',
    )
}}

WITH source AS (
    SELECT * FROM {{ source('olist_raw', 'orders') }}
),
cleaned AS (
    SELECT
        NULLIF(TRIM(LOWER(order_id)),'') AS order_id,
        NULLIF(TRIM(LOWER(customer_id)),'') AS customer_id,
        NULLIF(TRIM(LOWER(order_status)),'') AS order_status,
        SAFE_CAST(order_purchase_timestamp AS DATETIME) AS order_purchase_timestamp,
        SAFE_CAST(order_approved_at AS DATETIME) AS order_approved_at,
        SAFE_CAST(order_delivered_carrier_date AS DATETIME) AS order_delivered_carrier_date,
        SAFE_CAST(order_delivered_customer_date AS DATETIME) AS order_delivered_customer_date,
        DATE(SAFE_CAST(order_estimated_delivery_date AS DATETIME)) AS order_estimated_delivery_date
    FROM source
)
SELECT * FROM cleaned