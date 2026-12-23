-- Full teardown: removes everything the benchmark created across all scales.
-- Verify database and warehouse carry COMMENT = 'lakehouse-query-cost-benchmark' before running.
DROP DATABASE IF EXISTS ${database};
DROP WAREHOUSE IF EXISTS ${warehouse};
DROP RESOURCE MONITOR IF EXISTS ${warehouse}_MONITOR;
