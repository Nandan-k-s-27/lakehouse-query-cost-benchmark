-- Tables in file order: each file covers all 730 days.
IF SCHEMA_ID('${schema}') IS NULL EXEC(N'CREATE SCHEMA [${schema}]');

DROP TABLE IF EXISTS ${schema}.orders;
CREATE TABLE ${schema}.orders (
  order_id BIGINT, customer_id BIGINT, product_id BIGINT, order_ts DATETIME2(6),
  status VARCHAR(20), quantity INT, amount FLOAT
);
COPY INTO ${schema}.orders FROM '${files}/orders/*.parquet' WITH (FILE_TYPE = 'PARQUET');

DROP TABLE IF EXISTS ${schema}.customers;
CREATE TABLE ${schema}.customers (
  customer_id BIGINT, segment VARCHAR(20), city VARCHAR(20)
);
COPY INTO ${schema}.customers FROM '${files}/customers/*.parquet' WITH (FILE_TYPE = 'PARQUET');

DROP TABLE IF EXISTS ${schema}.customer_history;
CREATE TABLE ${schema}.customer_history (
  customer_id BIGINT, city VARCHAR(20), valid_from DATETIME2(6), valid_to DATETIME2(6)
);
COPY INTO ${schema}.customer_history FROM '${files}/customer_history/*.parquet' WITH (FILE_TYPE = 'PARQUET');

DROP TABLE IF EXISTS ${schema}.products;
CREATE TABLE ${schema}.products (
  product_id BIGINT, product_name VARCHAR(20), category VARCHAR(20)
);
COPY INTO ${schema}.products FROM '${files}/products/*.parquet' WITH (FILE_TYPE = 'PARQUET');

DROP TABLE IF EXISTS ${schema}.orders_delta;
CREATE TABLE ${schema}.orders_delta (
  order_id BIGINT, customer_id BIGINT, product_id BIGINT, order_ts DATETIME2(6),
  status VARCHAR(20), quantity INT, amount FLOAT
);
COPY INTO ${schema}.orders_delta FROM '${files}/orders_delta/*.parquet' WITH (FILE_TYPE = 'PARQUET');
