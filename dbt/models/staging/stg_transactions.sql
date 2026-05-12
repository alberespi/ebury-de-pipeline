/*
  Staging model: single source of truth for data cleaning.
  All raw issues are resolved here so every downstream model
  receives clean, typed data without needing to repeat this logic.
*/

WITH source AS (

    SELECT * FROM {{ source('raw', 'customer_transactions') }}

),

flagged AS (

    -- Detect issues on raw values BEFORE any transformation.
    -- Flags are booleans that travel with each row into the marts layer
    -- so we can build a data_quality_log without re-scanning the raw table.
    SELECT
        *,
        transaction_id  ~ '^T[0-9]+'                                        AS _flag_id_prefix,
        (customer_id IS NULL OR customer_id = '')                            AS _flag_missing_customer,
        transaction_date ~ '^\d{2}-\d{2}-\d{4}$'                            AS _flag_date_format,
        product_id ~ '^P[0-9]+'                                             AS _flag_product_id_prefix,
        (price    IS NOT NULL AND price    !~ '^[0-9]+(\.[0-9]+)?$')        AS _flag_invalid_price,
        (tax      IS NOT NULL AND tax      !~ '^[0-9]+(\.[0-9]+)?$')        AS _flag_invalid_tax,
        (quantity IS NULL OR quantity = '')                                  AS _flag_missing_quantity

    FROM source

),

cleaned AS (

    SELECT
        -- transaction_id: strip leading 'T' prefix, cast to integer
        REGEXP_REPLACE(transaction_id, '^T', '')::INTEGER                   AS transaction_id,

        -- customer_id: raw comes as "501.0" (float string) → cast via float
        NULLIF(customer_id, '')::FLOAT::INTEGER                             AS customer_id,

        -- transaction_date: two formats found in the wild
        --   standard:     YYYY-MM-DD
        --   non-standard: DD-MM-YYYY
        CASE
            WHEN transaction_date ~ '^\d{2}-\d{2}-\d{4}$'
            THEN TO_DATE(transaction_date, 'DD-MM-YYYY')
            ELSE TO_DATE(transaction_date, 'YYYY-MM-DD')
        END                                                                 AS transaction_date,

        -- product_id: strip leading 'P' prefix, cast to integer
        REGEXP_REPLACE(product_id, '^P', '')::INTEGER                       AS product_id,

        product_name,

        -- quantity: comes as "1.0" float string → cast via FLOAT to avoid parse error
        NULLIF(quantity, '')::FLOAT::INTEGER                                AS quantity,

        -- price: non-numeric values (e.g. "Two Hundred") → NULL
        CASE
            WHEN price ~ '^[0-9]+(\.[0-9]+)?$' THEN price::NUMERIC
            ELSE NULL
        END                                                                 AS price,

        -- tax: non-numeric values (e.g. "Fifteen") → NULL
        CASE
            WHEN tax ~ '^[0-9]+(\.[0-9]+)?$' THEN tax::NUMERIC
            ELSE NULL
        END                                                                 AS tax,

        -- Data quality flags
        _flag_id_prefix,
        _flag_missing_customer,
        _flag_date_format,
        _flag_product_id_prefix,
        _flag_invalid_price,
        _flag_invalid_tax,
        _flag_missing_quantity,

        _loaded_at

    FROM flagged

)

SELECT * FROM cleaned
