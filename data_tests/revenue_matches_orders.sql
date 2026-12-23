-- Revenue per customer must add up to the orders it was built from.
SELECT customers.revenue AS customer_revenue, orders.revenue AS order_revenue
FROM (SELECT SUM(revenue) AS revenue FROM customer_revenue) AS customers
CROSS JOIN (SELECT SUM(amount) AS revenue FROM stg_orders) AS orders
WHERE customers.revenue IS DISTINCT FROM orders.revenue
