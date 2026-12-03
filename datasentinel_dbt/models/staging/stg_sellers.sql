
SELECT
    TRIM(seller_id) AS seller_id,
    CAST(seller_zip_code_prefix AS STRING) AS seller_zip_code_prefix,
    INITCAP(TRIM(seller_city)) AS seller_city,
    UPPER(TRIM(seller_state)) AS seller_state
FROM {{ source('olist_raw', 'olist_sellers') }}
