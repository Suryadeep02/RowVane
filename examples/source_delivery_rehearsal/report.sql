SELECT warehouse, SUM(amount) AS total
FROM deliveries GROUP BY warehouse
