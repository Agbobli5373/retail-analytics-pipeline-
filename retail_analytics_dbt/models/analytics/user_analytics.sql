{{ config(
    materialized='table',
    schema='analytics'
) }}

WITH user_metrics AS (
    SELECT
        user_id,
        user_name,
        user_email,
        user_location,

        -- Transaction metrics
        COUNT(*) as total_transactions,
        SUM(total_amount) as total_spent,
        AVG(total_amount) as avg_transaction_value,
        MIN(total_amount) as min_transaction_value,
        MAX(total_amount) as max_transaction_value,

        -- Product preferences
        COUNT(DISTINCT product_category) as unique_categories_purchased,
        MODE() WITHIN GROUP (ORDER BY product_category) as most_common_category,

        -- Time metrics
        MIN(transaction_date) as first_purchase_date,
        MAX(transaction_date) as last_purchase_date,
        MAX(transaction_date) - MIN(transaction_date) as customer_lifespan,

        -- Update timestamp
        CURRENT_TIMESTAMP as updated_at

    FROM {{ ref('int_cleaned_transactions') }}
    WHERE user_name IS NOT NULL
    GROUP BY user_id, user_name, user_email, user_location
)

SELECT
    *,
    -- Customer segmentation
    CASE
        WHEN total_spent >= 1000 THEN 'High Value'
        WHEN total_spent >= 500 THEN 'Medium Value'
        WHEN total_spent >= 100 THEN 'Low Value'
        ELSE 'New Customer'
    END as customer_segment,

    -- Customer status
    CASE
        WHEN last_purchase_date >= CURRENT_DATE - INTERVAL '30 days' THEN 'Active'
        WHEN last_purchase_date >= CURRENT_DATE - INTERVAL '90 days' THEN 'Recent'
        ELSE 'Inactive'
    END as customer_status,

    -- Ranking
    ROW_NUMBER() OVER (ORDER BY total_spent DESC) as spending_rank

FROM user_metrics
ORDER BY total_spent DESC
