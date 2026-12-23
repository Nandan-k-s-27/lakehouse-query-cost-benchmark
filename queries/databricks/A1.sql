-- A1: revenue by month and status. Stresses a full scan.
SELECT CAST(DATE_TRUNC('MONTH', order_ts) AS DATE) AS order_month,
       status,
       COUNT(*)    AS order_count,
       SUM(amount) AS revenue
FROM ${schema}.orders
GROUP BY CAST(DATE_TRUNC('MONTH', order_ts) AS DATE), status
ORDER BY order_month, status;
