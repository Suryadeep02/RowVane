SELECT warehouse, COUNT(quantity) AS shipments
FROM shipments GROUP BY warehouse
