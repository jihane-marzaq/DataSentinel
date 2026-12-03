
SELECT
    TRIM(review_id) AS review_id,
    TRIM(order_id) AS order_id,
    SAFE_CAST(review_score AS INT64) AS review_score,
    NULLIF(TRIM(review_comment_title), '') AS review_comment_title,
    NULLIF(TRIM(review_comment_message), '') AS review_comment_message,
    SAFE_CAST(review_creation_date AS TIMESTAMP)
        AS review_creation_date,
    SAFE_CAST(review_answer_timestamp AS TIMESTAMP)
        AS review_answer_timestamp
FROM {{ source('olist_raw', 'olist_order_reviews') }}
