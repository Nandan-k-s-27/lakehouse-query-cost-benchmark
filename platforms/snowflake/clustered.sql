-- One change: a clustering key on the order date. Sorting while creating the table does the work on the
-- warehouse, where it is metered with this script, instead of later in the background.
CREATE SCHEMA IF NOT EXISTS ${schema};
CREATE OR REPLACE TABLE ${schema}.orders CLUSTER BY (TO_DATE(order_ts)) AS
  SELECT * FROM ${baseline}.orders ORDER BY order_ts;
-- The table must not change between runs. Any background credits used before this line are in
-- SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY.
ALTER TABLE ${schema}.orders SUSPEND RECLUSTER;
CREATE OR REPLACE TABLE ${schema}.customers CLONE ${baseline}.customers;
CREATE OR REPLACE TABLE ${schema}.customer_history CLONE ${baseline}.customer_history;
CREATE OR REPLACE TABLE ${schema}.products CLONE ${baseline}.products;
CREATE OR REPLACE TABLE ${schema}.orders_delta CLONE ${baseline}.orders_delta;
SELECT SYSTEM$$CLUSTERING_INFORMATION('${schema}.orders');
