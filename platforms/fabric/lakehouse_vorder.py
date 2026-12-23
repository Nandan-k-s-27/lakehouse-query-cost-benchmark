"""Fabric notebook cell: the same Delta tables without and with V-Order, for the SQL analytics endpoint.

Attach the lakehouse that `bench load fabric` uploaded to (it must have schemas enabled), set BENCH_SCALE
(or edit SCALE) and run.
"""

import os
import re

SCALE = os.environ.get("BENCH_SCALE", "1m")  # set BENCH_SCALE="100m" for final runs
if not re.fullmatch(r"[0-9]+[km]", SCALE):
    raise ValueError(f"invalid scale {SCALE!r}; expected e.g. '1m' or '100m'")
TABLES = ["orders", "customers", "customer_history", "products", "orders_delta"]

spark.conf.set("spark.sql.session.timeZone", "UTC")  # noqa: F821 - provided by the notebook

for schema, vorder, optimize in (
    (f"bench_plain_{SCALE}", "false", "OPTIMIZE {}"),
    (f"bench_vorder_{SCALE}", "true", "OPTIMIZE {} VORDER"),
):
    # Ensure writes and compaction explicitly match the intended V-Order setting;
    # disable fileLevelTarget so OPTIMIZE ... VORDER cannot skip already-sized files.
    spark.conf.set("spark.sql.parquet.vorder.default", vorder)  # noqa: F821
    spark.conf.set("spark.microsoft.delta.optimize.fileLevelTarget.enabled", "false")  # noqa: F821
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")  # noqa: F821
    for table in TABLES:
        target = f"{schema}.{table}"
        frame = spark.read.parquet(f"Files/bench/{SCALE}/{table}")  # noqa: F821
        # The SQL analytics endpoint does not show TIMESTAMP_NTZ columns.
        for name, kind in frame.dtypes:
            if kind == "timestamp_ntz":
                frame = frame.withColumn(name, frame[name].cast("timestamp"))
        source_rows = frame.count()
        (
            frame.write.format("delta")
            .option("delta.parquet.vorder.enabled", vorder)
            .mode("overwrite")
            .saveAsTable(target)
        )
        # Re-assert table property and run compaction so both sides are compacted with the intended V-Order state.
        spark.sql(f"ALTER TABLE {target} SET TBLPROPERTIES ('delta.parquet.vorder.enabled' = '{vorder}')")  # noqa: F821
        spark.sql(optimize.format(target)).show(truncate=False)  # noqa: F821
        written_rows = spark.table(target).count()  # noqa: F821
        if written_rows != source_rows:
            raise RuntimeError(f"{target}: row count {written_rows} != source {source_rows}")
        print(f"{target}: vorder={vorder}, rows={written_rows:,}")
