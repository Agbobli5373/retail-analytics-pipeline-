{{ config(
    materialized='table',
    schema='analytics'
) }}

WITH daily_sales AS (
    SELECT
        transaction_date,
        EXTRACT(YEAR FROM transaction_date) as year,
        EXTRACT(MONTH FROM transaction_date) as month,
        EXTRACT(DAY FROM transaction_date) as day,
        DATE_TRUNC('week', transaction_date) as week_start,

        -- Sales metrics
        COUNT(*) as daily_transactions,
        COUNT(DISTINCT user_id) as unique_customers,
        SUM(total_amount) as daily_revenue,
        AVG(total_amount) as avg_transaction_value,
        SUM(quantity) as daily_units_sold,

        -- Category breakdown
        COUNT(CASE WHEN product_category = 'Electronics' THEN 1 END) as electronics_transactions,
        COUNT(CASE WHEN product_category = 'Clothing' THEN 1 END) as clothing_transactions,
        COUNT(CASE WHEN product_category = 'Books' THEN 1 END) as books_transactions,
        COUNT(CASE WHEN product_category = 'Sports' THEN 1 END) as sports_transactions,
        COUNT(CASE WHEN product_category = 'Appliances' THEN 1 END) as appliances_transactions,

        SUM(CASE WHEN product_category = 'Electronics' THEN total_amount ELSE 0 END) as electronics_revenue,
        SUM(CASE WHEN product_category = 'Clothing' THEN total_amount ELSE 0 END) as clothing_revenue,
        SUM(CASE WHEN product_category = 'Books' THEN total_amount ELSE 0 END) as books_revenue,
        SUM(CASE WHEN product_category = 'Sports' THEN total_amount ELSE 0 END) as sports_revenue,
        SUM(CASE WHEN product_category = 'Appliances' THEN total_amount ELSE 0 END) as appliances_revenue

    FROM {{ ref('int_cleaned_transactions') }}
    GROUP BY transaction_date, year, month, day, week_start
)

SELECT
    *,
    -- Growth metrics (compared to previous day)
    daily_revenue - LAG(daily_revenue) OVER (ORDER BY transaction_date) as revenue_change,
    (daily_revenue - LAG(daily_revenue) OVER (ORDER BY transaction_date)) /
    NULLIF(LAG(daily_revenue) OVER (ORDER BY transaction_date), 0) * 100 as revenue_change_percent,

    -- Rolling averages
    AVG(daily_revenue) OVER (ORDER BY transaction_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) as rolling_7day_avg_revenue,
    AVG(daily_transactions) OVER (ORDER BY transaction_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) as rolling_7day_avg_transactions

FROM daily_sales
ORDER BY transaction_date DESC
