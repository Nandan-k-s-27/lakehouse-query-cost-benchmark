-- Not timed. Every merge starts from the same, unmerged copy.
DROP TABLE IF EXISTS ${schema}.orders_merge;
CREATE TABLE ${schema}.orders_merge AS CLONE OF ${schema}.orders;
