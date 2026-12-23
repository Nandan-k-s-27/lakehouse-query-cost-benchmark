-- Not timed. Every merge starts from the same, unmerged copy.
CREATE OR REPLACE TABLE ${schema}.orders_merge AS SELECT * FROM ${schema}.orders;
