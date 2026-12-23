-- Tables in file order: each file covers all 730 days. Predictive optimization is off so that Databricks does
-- not improve the baseline between runs.
CREATE SCHEMA IF NOT EXISTS ${schema};
ALTER SCHEMA ${schema} DISABLE PREDICTIVE OPTIMIZATION;
CREATE OR REPLACE TABLE ${schema}.orders AS
  SELECT order_id, customer_id, product_id, CAST(order_ts AS TIMESTAMP_NTZ) AS order_ts, status, quantity, amount
  FROM read_files('${files}/orders/', format => 'parquet');
CREATE OR REPLACE TABLE ${schema}.customers AS
  SELECT customer_id, segment, city
  FROM read_files('${files}/customers/', format => 'parquet');
CREATE OR REPLACE TABLE ${schema}.customer_history AS
  SELECT customer_id, city, CAST(valid_from AS TIMESTAMP_NTZ) AS valid_from, CAST(valid_to AS TIMESTAMP_NTZ) AS valid_to
  FROM read_files('${files}/customer_history/', format => 'parquet');
CREATE OR REPLACE TABLE ${schema}.products AS
  SELECT product_id, product_name, category
  FROM read_files('${files}/products/', format => 'parquet');
CREATE OR REPLACE TABLE ${schema}.orders_delta AS
  SELECT order_id, customer_id, product_id, CAST(order_ts AS TIMESTAMP_NTZ) AS order_ts, status, quantity, amount
  FROM read_files('${files}/orders_delta/', format => 'parquet');
