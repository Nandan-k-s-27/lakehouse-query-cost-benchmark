-- Needs ACCOUNTADMIN because of the resource monitor. `bench load snowflake --skip-setup` leaves this file out.
CREATE RESOURCE MONITOR IF NOT EXISTS ${warehouse}_MONITOR
  WITH CREDIT_QUOTA = ${credit_quota} FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 80 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;

-- Generation and query acceleration are written out because their defaults changed. Acceleration is off so
-- that its separate charge cannot hide in the baseline.
CREATE WAREHOUSE IF NOT EXISTS ${warehouse}
  WAREHOUSE_SIZE = 'XSMALL'
  GENERATION = '2'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  MAX_CLUSTER_COUNT = 1
  ENABLE_QUERY_ACCELERATION = FALSE
  RESOURCE_MONITOR = ${warehouse}_MONITOR
  COMMENT = 'lakehouse-query-cost-benchmark';

-- Applies a changed credit_quota to a monitor from an earlier setup. The harness first checks that the
-- benchmark's own warehouse uses this monitor. Check that yourself if you run this file by hand.
ALTER RESOURCE MONITOR ${warehouse}_MONITOR SET CREDIT_QUOTA = ${credit_quota};

USE WAREHOUSE ${warehouse};

CREATE DATABASE IF NOT EXISTS ${database} DATA_RETENTION_TIME_IN_DAYS = 0
  COMMENT = 'lakehouse-query-cost-benchmark';
CREATE SCHEMA IF NOT EXISTS ${database}.files;
CREATE STAGE IF NOT EXISTS ${database}.files.parquet
  FILE_FORMAT = (TYPE = PARQUET USE_VECTORIZED_SCANNER = TRUE);
