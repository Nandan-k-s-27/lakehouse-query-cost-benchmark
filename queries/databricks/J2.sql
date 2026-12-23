-- J2: revenue by the city the customer had at order time. Stresses a range join on validity dates.
SELECT h.city,
       COUNT(*)      AS order_count,
       SUM(o.amount) AS revenue
FROM ${schema}.orders AS o
JOIN ${schema}.customer_history AS h
  ON  h.customer_id = o.customer_id
  AND o.order_ts >= h.valid_from
  AND o.order_ts <  h.valid_to
WHERE o.status <> 'CANCELLED'
GROUP BY h.city
ORDER BY h.city;
