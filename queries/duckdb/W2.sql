-- W2: days between consecutive orders per customer. Stresses a large sort and shuffle with skew.
-- order_id breaks ties, so the result does not depend on how a platform orders equal timestamps.
WITH gaps AS (
    SELECT customer_id,
           order_ts,
           LAG(order_ts) OVER (PARTITION BY customer_id ORDER BY order_ts, order_id) AS previous_ts
    FROM ${schema}.orders
    WHERE status <> 'CANCELLED'
)
SELECT DATEDIFF('day', previous_ts, order_ts) AS gap_days,
       COUNT(*) AS order_count
FROM gaps
WHERE previous_ts IS NOT NULL
GROUP BY DATEDIFF('day', previous_ts, order_ts)
ORDER BY gap_days;
