CREATE SCHEMA IF NOT EXISTS ${catalog}.bench_files COMMENT 'lakehouse-query-cost-benchmark';
CREATE VOLUME IF NOT EXISTS ${catalog}.bench_files.parquet;
