/*
  Data quality log: one row per issue detected in the raw data.
  Built from the _flag_* columns computed in stg_transactions.
  Useful for monitoring, alerting and source-system feedback.
*/

WITH stg AS (

    SELECT * FROM {{ ref('stg_transactions') }}

)

SELECT transaction_id, 'transaction_id_had_prefix'  AS issue_type, 'transaction_id had T-prefix (e.g. T1010)'           AS description, _loaded_at FROM stg WHERE _flag_id_prefix
UNION ALL
SELECT transaction_id, 'missing_customer_id',         'customer_id was NULL or empty',                                   _loaded_at FROM stg WHERE _flag_missing_customer
UNION ALL
SELECT transaction_id, 'non_standard_date_format',    'transaction_date was DD-MM-YYYY instead of YYYY-MM-DD',            _loaded_at FROM stg WHERE _flag_date_format
UNION ALL
SELECT transaction_id, 'product_id_had_prefix',       'product_id had P-prefix (e.g. P100)',                              _loaded_at FROM stg WHERE _flag_product_id_prefix
UNION ALL
SELECT transaction_id, 'invalid_price',               'price was non-numeric — set to NULL (e.g. "Two Hundred")',         _loaded_at FROM stg WHERE _flag_invalid_price
UNION ALL
SELECT transaction_id, 'invalid_tax',                 'tax was non-numeric — set to NULL (e.g. "Fifteen")',               _loaded_at FROM stg WHERE _flag_invalid_tax
UNION ALL
SELECT transaction_id, 'missing_quantity',            'quantity was NULL or empty',                                       _loaded_at FROM stg WHERE _flag_missing_quantity

ORDER BY transaction_id, issue_type
