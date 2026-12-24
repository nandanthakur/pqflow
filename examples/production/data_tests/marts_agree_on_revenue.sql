-- Both marts are built from fct_orders, so their total revenue must be the same.
SELECT customers.revenue AS customer_revenue, days.revenue AS daily_revenue
FROM (SELECT SUM(revenue) AS revenue FROM mart_customer_revenue) AS customers
CROSS JOIN (SELECT SUM(revenue) AS revenue FROM mart_daily_revenue) AS days
WHERE customers.revenue IS DISTINCT FROM days.revenue
