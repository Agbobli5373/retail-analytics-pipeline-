{{ config(
    materialized='table',
    schema='analytics'
) }}

WITH product_metrics AS (
    SELECT
        product_id,
        product_name,
        product_category,

        -- Sales metrics
        COUNT(*) as total_transactions,
        SUM(quantity) as total_units_sold,
        SUM(total_amount) as total_revenue,
        AVG(total_amount) as avg_transaction_value,
        MIN(total_amount) as min_transaction_value,
        MAX(total_amount) as max_transaction_value,

        -- Price metrics
        AVG(unit_price) as avg_unit_price,
        MIN(unit_price) as min_unit_price,
        MAX(unit_price) as max_unit_price,

        -- Time metrics
        MIN(transaction_date) as first_sale_date,
        MAX(transaction_date) as last_sale_date,

        -- Update timestamp
        CURRENT_TIMESTAMP as updated_at

    FROM {{ ref('int_cleaned_transactions') }}
    WHERE product_name IS NOT NULL
    GROUP BY product_id, product_name, product_category
)

SELECT
    *,
    -- Calculated fields
    total_revenue / NULLIF(total_units_sold, 0) as avg_price_per_unit,
    total_revenue / NULLIF(total_transactions, 0) as avg_revenue_per_transaction,

    -- Ranking (will be useful for top products)
    ROW_NUMBER() OVER (ORDER BY total_revenue DESC) as revenue_rank,
    ROW_NUMBER() OVER (ORDER BY total_units_sold DESC) as units_sold_rank

FROM product_metrics
ORDER BY total_revenue DESC
