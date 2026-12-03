
WITH order_items_agg AS (
    SELECT
        order_id,
        COUNT(*) AS items_count,
        SUM(price) AS items_total,
        SUM(freight_value) AS freight_total
    FROM {{ ref('stg_order_items') }}
    GROUP BY order_id
),

payments_agg AS (
    SELECT
        order_id,
        SUM(payment_value) AS payment_total
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
)

SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_approved_at,
    o.order_delivered_customer_date,
    o.order_estimated_delivery_date,
    COALESCE(i.items_count, 0) AS items_count,
    COALESCE(i.items_total, 0) AS items_total,
    COALESCE(i.freight_total, 0) AS freight_total,
    COALESCE(p.payment_total, 0) AS payment_total
FROM {{ ref('stg_orders') }} AS o
LEFT JOIN order_items_agg AS i
    ON o.order_id = i.order_id
LEFT JOIN payments_agg AS p
    ON o.order_id = p.order_id
