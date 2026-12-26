-- pqflow: keep_snapshots=2
SELECT country, SUM(amount) AS amount FROM events GROUP BY country
