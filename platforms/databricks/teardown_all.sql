-- Full teardown: removes this scale's schemas and the shared uploaded files volume.
DROP SCHEMA IF EXISTS ${catalog}.bench_baseline_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${catalog}.bench_clustered_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${catalog}.bench_statistics_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${catalog}.bench_files CASCADE;
