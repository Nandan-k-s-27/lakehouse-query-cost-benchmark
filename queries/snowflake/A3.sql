-- A3: revenue by product for one week. Stresses file skipping.
SELECT product_id,
       COUNT(*)    AS order_count,
       SUM(amount) AS revenue
FROM ${schema}.orders
WHERE order_ts >= '2025-06-02 00:00:00'::TIMESTAMP_NTZ
  AND order_ts <  '2025-06-09 00:00:00'::TIMESTAMP_NTZ
  AND status <> 'CANCELLED'
GROUP BY product_id
ORDER BY product_id;
