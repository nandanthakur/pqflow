-- pqflow: partition_by=country
-- Top 3 customers by revenue in each country
SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY country ORDER BY revenue DESC) AS rank_in_country
    FROM customer_revenue
) t
WHERE rank_in_country <= 3
ORDER BY country, rank_in_country
