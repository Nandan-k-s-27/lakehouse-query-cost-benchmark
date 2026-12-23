-- One change: liquid clustering on orders. It replaces partitioning and Z-ordering.
CREATE SCHEMA IF NOT EXISTS ${schema};
ALTER SCHEMA ${schema} DISABLE PREDICTIVE OPTIMIZATION;
CREATE OR REPLACE TABLE ${schema}.orders DEEP CLONE ${baseline}.orders;
CREATE OR REPLACE TABLE ${schema}.customers DEEP CLONE ${baseline}.customers;
CREATE OR REPLACE TABLE ${schema}.customer_history DEEP CLONE ${baseline}.customer_history;
CREATE OR REPLACE TABLE ${schema}.products DEEP CLONE ${baseline}.products;
CREATE OR REPLACE TABLE ${schema}.orders_delta DEEP CLONE ${baseline}.orders_delta;
ALTER TABLE ${schema}.orders CLUSTER BY (order_ts, customer_id);
OPTIMIZE ${schema}.orders FULL;
