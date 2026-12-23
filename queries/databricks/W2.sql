-- W2: days between consecutive orders per customer. Stresses a large sort and shuffle with skew.
-- order_id breaks ties, so the result does not depend on how a platform orders equal timestamps.
-- Databricks counts whole 24-hour periods between timestamps. The others count calendar days, so the
-- timestamps are cast to dates here to ask the same question.
WITH gaps AS (
    SELECT customer_id,
           order_ts,
           LAG(order_ts) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS previous_ts
    FROM ${schema}.orders
    WHERE status <> 'CANCELLED'
)
SELECT DATEDIFF(DAY, CAST(previous_ts AS DATE), CAST(order_ts AS DATE)) AS gap_days,
       COUNT(*) AS order_count
FROM gaps
WHERE previous_ts IS NOT NULL
GROUP BY DATEDIFF(DAY, CAST(previous_ts AS DATE), CAST(order_ts AS DATE))
ORDER BY gap_days;
