/*
  Dimension table: one row per unique product.
  Acts as the reference table for product_id in fact_transactions.
*/

WITH products AS (

    SELECT DISTINCT
        product_id,
        product_name
    FROM {{ ref('stg_transactions') }}
    WHERE product_id IS NOT NULL

)

SELECT
    product_id,
    product_name
FROM products
ORDER BY product_id
