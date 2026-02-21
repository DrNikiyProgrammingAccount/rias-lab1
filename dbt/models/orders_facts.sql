{{ config(materialized='table') }}

SELECT
    product_id,
    SUM(quantity) AS total_orders,
    SUM(quantity * price) AS total_revenue,
    AVG(price) AS avg_price,
    COUNT(DISTINCT order_id) AS order_count
FROM {{ source('raw', 'orders') }}
GROUP BY product_id
