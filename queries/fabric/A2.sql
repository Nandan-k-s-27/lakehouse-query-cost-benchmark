-- A2: distinct customers per month. Stresses memory for high-cardinality distinct counts.
SELECT CAST(DATETRUNC(MONTH, order_ts) AS DATE) AS order_month,
       COUNT(DISTINCT customer_id) AS customers
FROM ${schema}.orders
GROUP BY CAST(DATETRUNC(MONTH, order_ts) AS DATE)
ORDER BY order_month;
