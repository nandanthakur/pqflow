-- pqflow: materialized=view
-- Staging: one row per customer, with the country code normalised.
SELECT
    customer_id,
    name,
    UPPER(TRIM(country)) AS country
FROM customers
