-- J1: revenue by segment and category. Stresses a star join.
-- Same query as ../J1.sql with one join hint added.
SELECT /*+ SHUFFLE_HASH(c), SHUFFLE_HASH(p) */
       c.segment,
       p.category,
       COUNT(*)      AS order_count,
       SUM(o.amount) AS revenue
FROM ${schema}.orders AS o
JOIN ${schema}.customers AS c ON c.customer_id = o.customer_id
JOIN ${schema}.products  AS p ON p.product_id = o.product_id
WHERE o.status <> 'CANCELLED'
GROUP BY c.segment, p.category
ORDER BY c.segment, p.category;
