{{ config(
    materialized='view',
    schema='intermediate'
) }}

WITH cleaned_transactions AS (
    SELECT
        -- Primary key
        transaction_id,

        -- User information (cleaned)
        user_id,
        NULLIF(TRIM(user_name), '') as user_name,
        NULLIF(TRIM(user_email), '') as user_email,
        NULLIF(TRIM(user_location), '') as user_location,

        -- Product information (cleaned)
        product_id,
        NULLIF(TRIM(product_name), '') as product_name,
        NULLIF(TRIM(product_category), '') as product_category,

        -- Transaction details (validated)
        CASE
            WHEN unit_price >= 0 THEN unit_price
            ELSE NULL
        END as unit_price,

        CASE
            WHEN quantity > 0 THEN quantity
            ELSE NULL
        END as quantity,

        CASE
            WHEN total_amount >= 0 THEN total_amount
            ELSE NULL
        END as total_amount,

        -- Timestamps
        transaction_timestamp,
        NULLIF(TRIM(payment_method), '') as payment_method,

        -- Metadata
        processed_at

    FROM {{ ref('stg_raw_transactions') }}
    WHERE transaction_id IS NOT NULL
)

SELECT
    *,
    -- Derived fields
    EXTRACT(YEAR FROM transaction_timestamp) as transaction_year,
    EXTRACT(MONTH FROM transaction_timestamp) as transaction_month,
    EXTRACT(DAY FROM transaction_timestamp) as transaction_day,
    EXTRACT(HOUR FROM transaction_timestamp) as transaction_hour,
    DATE_TRUNC('day', transaction_timestamp) as transaction_date

FROM cleaned_transactions
