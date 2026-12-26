-- pqflow: partition_by=country
SELECT id, country, amount FROM events WHERE amount >= $min_amount
