-- Staging: clean and type the raw orders
SELECT
    order_id,
    customer_id,
    CAST(order_ts AS DATE)        AS order_date,
    ROUND(amount, 2)              AS amount,
    LOWER(status)                 AS status
FROM orders
WHERE status <> 'CANCELLED'
