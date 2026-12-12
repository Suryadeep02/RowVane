SELECT warehouse, COUNT(*) AS shipments
FROM shipments GROUP BY warehouse
