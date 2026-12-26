-- pqflow: materialized=view
SELECT id, day, amount FROM events WHERE country = 'SE'
