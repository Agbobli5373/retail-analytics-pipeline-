{{ config(
    materialized='view',
    schema='staging'
) }}

WITH source AS (
    SELECT * FROM {{ source('retail_analytics', 'raw_transactions') }}
)

SELECT
    -- Primary key
    transaction_id,

    -- User information
    user_id,
    user_name,
    user_email,
    user_location,

    -- Product information
    product_id,
    product_name,
    product_category,

    -- Transaction details
    unit_price,
    quantity,
    total_amount,

    -- Timestamps
    timestamp as transaction_timestamp,
    payment_method,

    -- Metadata
    processed_at

FROM source
