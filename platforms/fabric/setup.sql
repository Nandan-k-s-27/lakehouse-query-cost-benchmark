-- WARNING: RESULT_SET_CACHING OFF is a database-wide setting affecting ALL users and sessions.
-- Run this only on a dedicated benchmark warehouse.
ALTER DATABASE [${warehouse}] SET RESULT_SET_CACHING OFF;
