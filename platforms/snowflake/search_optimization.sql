-- One change: search optimization, which needs Enterprise edition. It serves point lookups and none of the
-- eight queries is one, so the expected result is no gain.
-- The index builds in the background. Wait until search_optimization_progress is 100 before running.
CREATE SCHEMA IF NOT EXISTS ${schema};
CREATE OR REPLACE TABLE ${schema}.orders CLONE ${baseline}.orders;
ALTER TABLE ${schema}.orders ADD SEARCH OPTIMIZATION ON EQUALITY(customer_id, product_id);
CREATE OR REPLACE TABLE ${schema}.customers CLONE ${baseline}.customers;
CREATE OR REPLACE TABLE ${schema}.customer_history CLONE ${baseline}.customer_history;
CREATE OR REPLACE TABLE ${schema}.products CLONE ${baseline}.products;
CREATE OR REPLACE TABLE ${schema}.orders_delta CLONE ${baseline}.orders_delta;
SHOW TABLES LIKE 'ORDERS' IN SCHEMA ${schema};
