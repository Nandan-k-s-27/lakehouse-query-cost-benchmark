-- Tables in file order: each file covers all 730 days.
CREATE SCHEMA IF NOT EXISTS ${schema};

CREATE OR REPLACE TABLE ${schema}.orders (
  order_id NUMBER(19,0), customer_id NUMBER(19,0), product_id NUMBER(19,0), order_ts TIMESTAMP_NTZ(6),
  status VARCHAR(20), quantity NUMBER(10,0), amount FLOAT
);
COPY INTO ${schema}.orders FROM @${files}/orders/
  FILE_FORMAT = (TYPE = PARQUET USE_VECTORIZED_SCANNER = TRUE)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE ${schema}.customers (
  customer_id NUMBER(19,0), segment VARCHAR(20), city VARCHAR(20)
);
COPY INTO ${schema}.customers FROM @${files}/customers/
  FILE_FORMAT = (TYPE = PARQUET USE_VECTORIZED_SCANNER = TRUE)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE ${schema}.customer_history (
  customer_id NUMBER(19,0), city VARCHAR(20), valid_from TIMESTAMP_NTZ(6), valid_to TIMESTAMP_NTZ(6)
);
COPY INTO ${schema}.customer_history FROM @${files}/customer_history/
  FILE_FORMAT = (TYPE = PARQUET USE_VECTORIZED_SCANNER = TRUE)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE ${schema}.products (
  product_id NUMBER(19,0), product_name VARCHAR(20), category VARCHAR(20)
);
COPY INTO ${schema}.products FROM @${files}/products/
  FILE_FORMAT = (TYPE = PARQUET USE_VECTORIZED_SCANNER = TRUE)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT;

CREATE OR REPLACE TABLE ${schema}.orders_delta (
  order_id NUMBER(19,0), customer_id NUMBER(19,0), product_id NUMBER(19,0), order_ts TIMESTAMP_NTZ(6),
  status VARCHAR(20), quantity NUMBER(10,0), amount FLOAT
);
COPY INTO ${schema}.orders_delta FROM @${files}/orders_delta/
  FILE_FORMAT = (TYPE = PARQUET USE_VECTORIZED_SCANNER = TRUE)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE ON_ERROR = ABORT_STATEMENT;
