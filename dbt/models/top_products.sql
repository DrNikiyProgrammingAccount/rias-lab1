{{ config(materialized='table') }}

WITH clicks AS (
    SELECT * FROM {{ ref('popular_products') }}
),
orders AS (
    SELECT * FROM {{ ref('orders_facts') }}
)

SELECT
    c.product_id,
    c.click_count,
    COALESCE(o.total_orders, 0) AS total_orders,
    COALESCE(o.avg_price, 0) AS avg_price,
    COALESCE(o.total_revenue, 0) AS total_revenue,
    ROUND(c.click_count * 0.7 + COALESCE(o.total_orders, 0) * 0.3, 2) AS score,
    CURRENT_TIMESTAMP() AS updated_at
FROM clicks c
LEFT JOIN orders o ON c.product_id = o.product_id
ORDER BY score DESC
LIMIT 10
