-- One change: data clustering (preview). It can only be set when a table is created.
IF SCHEMA_ID('${schema}') IS NULL EXEC('CREATE SCHEMA ${schema}');
DROP TABLE IF EXISTS ${schema}.orders;
CREATE TABLE ${schema}.orders WITH (CLUSTER BY (order_ts)) AS SELECT * FROM ${baseline}.orders;
DROP TABLE IF EXISTS ${schema}.customers;
CREATE TABLE ${schema}.customers AS CLONE OF ${baseline}.customers;
DROP TABLE IF EXISTS ${schema}.customer_history;
CREATE TABLE ${schema}.customer_history AS CLONE OF ${baseline}.customer_history;
DROP TABLE IF EXISTS ${schema}.products;
CREATE TABLE ${schema}.products AS CLONE OF ${baseline}.products;
DROP TABLE IF EXISTS ${schema}.orders_delta;
CREATE TABLE ${schema}.orders_delta AS CLONE OF ${baseline}.orders_delta;
