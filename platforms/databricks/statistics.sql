-- One change: fresh optimizer statistics on every table, with the same files as the baseline.
CREATE SCHEMA IF NOT EXISTS ${schema};
ALTER SCHEMA ${schema} DISABLE PREDICTIVE OPTIMIZATION;
CREATE OR REPLACE TABLE ${schema}.orders DEEP CLONE ${baseline}.orders;
CREATE OR REPLACE TABLE ${schema}.customers DEEP CLONE ${baseline}.customers;
CREATE OR REPLACE TABLE ${schema}.customer_history DEEP CLONE ${baseline}.customer_history;
CREATE OR REPLACE TABLE ${schema}.products DEEP CLONE ${baseline}.products;
CREATE OR REPLACE TABLE ${schema}.orders_delta DEEP CLONE ${baseline}.orders_delta;
ANALYZE TABLE ${schema}.orders COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE ${schema}.customers COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE ${schema}.customer_history COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE ${schema}.products COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE ${schema}.orders_delta COMPUTE STATISTICS FOR ALL COLUMNS;
