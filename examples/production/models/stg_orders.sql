-- pqflow: materialized=view
-- Staging: one row per order, typed and cleaned. A view, because it is cheap and
-- only fct_orders reads it. Cancelled orders are dropped here, once, so no model
-- downstream has to remember to.
SELECT
    order_id,
    customer_id,
    order_ts,
    CAST(order_ts AS DATE) AS order_date,
    amount,
    LOWER(status)          AS status
FROM orders
WHERE status <> 'CANCELLED'
