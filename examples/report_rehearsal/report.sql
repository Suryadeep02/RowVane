SELECT o.customer, c.segment
FROM orders o LEFT JOIN customers c ON o.customer = c.id
