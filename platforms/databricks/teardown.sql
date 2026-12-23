-- Removes only this scale's schemas. Uploaded files in bench_files are shared across scales; use teardown_all.sql to remove them too.
DROP SCHEMA IF EXISTS ${catalog}.bench_baseline_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${catalog}.bench_clustered_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${catalog}.bench_statistics_${scale} CASCADE;
