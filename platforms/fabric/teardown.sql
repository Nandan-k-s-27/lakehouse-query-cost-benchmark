-- Removes this scale. Delete the uploaded files under Files/bench in the lakehouse yourself, and pause the capacity.
DROP TABLE IF EXISTS baseline_${scale}.orders_merge;
DROP TABLE IF EXISTS baseline_${scale}.orders;
DROP TABLE IF EXISTS baseline_${scale}.customers;
DROP TABLE IF EXISTS baseline_${scale}.customer_history;
DROP TABLE IF EXISTS baseline_${scale}.products;
DROP TABLE IF EXISTS baseline_${scale}.orders_delta;
DROP TABLE IF EXISTS clustered_${scale}.orders_merge;
DROP TABLE IF EXISTS clustered_${scale}.orders;
DROP TABLE IF EXISTS clustered_${scale}.customers;
DROP TABLE IF EXISTS clustered_${scale}.customer_history;
DROP TABLE IF EXISTS clustered_${scale}.products;
DROP TABLE IF EXISTS clustered_${scale}.orders_delta;
DROP SCHEMA IF EXISTS baseline_${scale};
DROP SCHEMA IF EXISTS clustered_${scale};
-- If this warehouse had result set caching enabled before the benchmark, restore it manually:
-- ALTER DATABASE [${warehouse}] SET RESULT_SET_CACHING ON;
