-- pqflow: sort_by=["order_date", "country"]
-- Mart: completed revenue per day and country, for dashboards and `pqflow metric`.
SELECT
    CAST(order_date AS DATE) AS order_date,
    country,
    COUNT(*)                 AS order_count,
    SUM(amount)              AS revenue
FROM fct_orders
WHERE status = 'complete'
GROUP BY CAST(order_date AS DATE), country
