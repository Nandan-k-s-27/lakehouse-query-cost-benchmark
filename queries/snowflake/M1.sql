-- M1: apply the change set. Stresses the write path and file rewriting.
-- order_ts never changes for an order. Matching on it too keeps the result the same and gives the engine a
-- chance to skip files once the table is clustered by date.
MERGE INTO ${schema}.orders_merge AS t
USING ${schema}.orders_delta AS s
   ON t.order_id = s.order_id AND t.order_ts = s.order_ts
WHEN MATCHED THEN UPDATE SET
    status = s.status, quantity = s.quantity, amount = s.amount
WHEN NOT MATCHED THEN
    INSERT (order_id, customer_id, product_id, order_ts, status, quantity, amount)
    VALUES (s.order_id, s.customer_id, s.product_id, s.order_ts, s.status, s.quantity, s.amount);
