SELECT 
    c.full_name,
    c.email,
    SUM(o.usd_amount) as total_lifetime_value
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id
ORDER BY total_lifetime_value DESC;