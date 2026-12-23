-- Not timed. Summarises the merged table so that it can be compared with the expected answer.
SELECT status,
       COUNT(*)                         AS order_count,
       COUNT(DISTINCT order_id)         AS distinct_orders,
       SUM(order_id)                    AS order_id_sum,
       SUM(CAST(customer_id AS BIGINT)) AS customer_id_sum,
       SUM(CAST(product_id AS BIGINT))  AS product_id_sum,
       SUM(CAST(quantity AS BIGINT))    AS quantity_sum,
       SUM(amount)                      AS revenue,
       MIN(order_ts)                    AS min_order_ts,
       MAX(order_ts)                    AS max_order_ts
FROM ${schema}.orders_merge
GROUP BY status
ORDER BY status;
