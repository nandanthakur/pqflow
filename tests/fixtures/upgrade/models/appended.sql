-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
SELECT id, ts, amount FROM events
