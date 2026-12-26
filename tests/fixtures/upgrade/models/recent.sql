-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: partition_by=day
-- pqflow: lookback="3 days"
SELECT id, ts, day, amount FROM events
