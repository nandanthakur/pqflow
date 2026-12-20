-- pqflow: materialized=incremental
-- pqflow: updated_at=order_ts
-- pqflow: partition_by=order_date
-- pqflow: refresh=[{ within = "3 days", every = "run" }, { within = "30 days", every = "7 days" }]
-- pqflow: sort_by=["customer_id"]
-- pqflow: bloom_filter_columns=["customer_id"]
-- Fact table: one row per kept order, with the customer's country. Partitioned by
-- day; the last 3 days are checked on every run, the last 30 days weekly, and
-- older days are frozen (rebuild them with `run --include-frozen`).
-- $start_date bounds the history; `run --vars start_date=...` backfills.
SELECT
    o.order_id,
    o.customer_id,
    c.country,
    o.order_ts,
    o.order_date,
    o.amount,
    o.status
FROM stg_orders o
JOIN stg_customers c ON c.customer_id = o.customer_id
WHERE o.order_date >= $start_date
