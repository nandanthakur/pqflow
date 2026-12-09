-- Revenue per customer, joined with customer dimension
SELECT
    c.customer_id,
    c.name,
    c.country,
    COUNT(*)            AS order_count,
    SUM(o.amount)       AS revenue,
    MIN(o.order_date)   AS first_order,
    MAX(o.order_date)   AS last_order
FROM stg_orders o
JOIN customers c ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.name, c.country
