-- Tables in file order: each file covers all 730 days.
CREATE SCHEMA IF NOT EXISTS ${schema};
CREATE OR REPLACE TABLE ${schema}.orders AS SELECT * FROM read_parquet('${files}/orders/*.parquet');
CREATE OR REPLACE TABLE ${schema}.customers AS SELECT * FROM read_parquet('${files}/customers/*.parquet');
CREATE OR REPLACE TABLE ${schema}.customer_history AS SELECT * FROM read_parquet('${files}/customer_history/*.parquet');
CREATE OR REPLACE TABLE ${schema}.products AS SELECT * FROM read_parquet('${files}/products/*.parquet');
CREATE OR REPLACE TABLE ${schema}.orders_delta AS SELECT * FROM read_parquet('${files}/orders_delta/*.parquet');
