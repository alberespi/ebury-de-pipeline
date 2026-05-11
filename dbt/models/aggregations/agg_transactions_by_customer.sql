/*
  Per-customer aggregation: spend, frequency and recency.
  Useful for customer segmentation and retention analysis.
*/

WITH fact AS (

    SELECT * FROM {{ ref('fact_transactions') }}

)

SELECT
    customer_id,
    COUNT(*)                                AS total_transactions,
    SUM(quantity)                           AS total_units_bought,
    ROUND(SUM(total_amount), 2)             AS total_spend,
    ROUND(AVG(total_amount), 2)             AS avg_order_value,
    MIN(transaction_date)                   AS first_transaction_date,
    MAX(transaction_date)                   AS last_transaction_date

FROM fact
WHERE customer_id  IS NOT NULL
  AND total_amount IS NOT NULL
GROUP BY 1
ORDER BY total_spend DESC
