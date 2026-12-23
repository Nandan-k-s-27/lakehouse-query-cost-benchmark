-- W1: top 10 products per month. Stresses ranking after aggregation.
WITH monthly AS (
    SELECT CAST(DATE_TRUNC('MONTH', order_ts) AS DATE) AS order_month,
           product_id,
           SUM(amount) AS revenue
    FROM ${schema}.orders
    WHERE status <> 'CANCELLED'
    GROUP BY CAST(DATE_TRUNC('MONTH', order_ts) AS DATE), product_id
),
ranked AS (
    SELECT order_month,
           product_id,
           revenue,
           ROW_NUMBER() OVER (PARTITION BY order_month ORDER BY revenue DESC, product_id) AS revenue_rank
    FROM monthly
)
SELECT order_month, revenue_rank, product_id, revenue
FROM ranked
WHERE revenue_rank <= 10
ORDER BY order_month, revenue_rank;
