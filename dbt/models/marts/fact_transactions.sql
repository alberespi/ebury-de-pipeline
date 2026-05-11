/*
  Fact table: one row per transaction.
  Drops the internal _flag_* columns (those live in data_quality_log).
  Adds total_amount as a derived metric ready for reporting.
*/

WITH stg AS (

    SELECT * FROM {{ ref('stg_transactions') }}

)

SELECT
    transaction_id,
    customer_id,
    transaction_date,
    product_id,
    quantity,
    price,
    tax,

    -- Derived metric: only computable when all three inputs are present
    CASE
        WHEN price IS NOT NULL
         AND quantity IS NOT NULL
         AND tax IS NOT NULL
        THEN ROUND((price * quantity) + tax, 2)
        ELSE NULL
    END AS total_amount,

    _loaded_at

FROM stg
