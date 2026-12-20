-- pqflow: sort_by=["customer_id"]
-- Mart: revenue per customer. A plain table, rebuilt only when fct_orders changes.
SELECT
    customer_id,
    country,
    COUNT(*)                         AS order_count,
    SUM(amount)                      AS revenue,
    MIN(CAST(order_date AS DATE))    AS first_order_date,
    MAX(CAST(order_date AS DATE))    AS last_order_date
FROM fct_orders
WHERE status = 'complete'
GROUP BY customer_id, country
