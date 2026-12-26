-- pqflow: materialized=incremental
-- pqflow: updated_at=ts
-- pqflow: partition_by=day
-- pqflow: refresh=[{ within = "3 days", every = "run" }, { within = "30 days", every = "7 days" }]
SELECT id, ts, day, amount FROM events
