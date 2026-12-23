-- Removes only this scale's schemas. Use teardown_all.sql (after verifying benchmark ownership) to drop the database, warehouse, and resource monitor.
DROP SCHEMA IF EXISTS ${database}.baseline_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${database}.clustered_${scale} CASCADE;
DROP SCHEMA IF EXISTS ${database}.search_optimization_${scale} CASCADE;
