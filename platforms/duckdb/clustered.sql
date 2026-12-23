-- One change: orders sorted by order_ts, so that each row group covers a narrow range of dates.
CREATE SCHEMA IF NOT EXISTS ${schema};
CREATE OR REPLACE TABLE ${schema}.orders AS SELECT * FROM ${baseline}.orders ORDER BY order_ts;
CREATE OR REPLACE VIEW ${schema}.customers AS SELECT * FROM ${baseline}.customers;
CREATE OR REPLACE VIEW ${schema}.customer_history AS SELECT * FROM ${baseline}.customer_history;
CREATE OR REPLACE VIEW ${schema}.products AS SELECT * FROM ${baseline}.products;
CREATE OR REPLACE VIEW ${schema}.orders_delta AS SELECT * FROM ${baseline}.orders_delta;
