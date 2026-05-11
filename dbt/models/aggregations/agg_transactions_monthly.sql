/*
  Monthly aggregation: revenue and volume trends over time.
  Useful for finance reporting and seasonality analysis.
*/

WITH fact AS (

    SELECT * FROM {{ ref('fact_transactions') }}

)

SELECT
    DATE_TRUNC('month', transaction_date)   AS month,
    COUNT(*)                                AS total_transactions,
    COUNT(DISTINCT customer_id)             AS unique_customers,
    SUM(quantity)                           AS total_units_sold,
    ROUND(SUM(total_amount), 2)             AS total_revenue,
    ROUND(AVG(total_amount), 2)             AS avg_order_value

FROM fact
WHERE total_amount IS NOT NULL
GROUP BY 1
ORDER BY 1
