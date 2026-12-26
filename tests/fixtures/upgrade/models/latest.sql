-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: unique_key=id
SELECT id, ts, amount FROM events
