"""Snowflake, through the Python connector. Credentials come from a named connection, never from this repo."""

from __future__ import annotations

import re
from collections.abc import Sequence
from pathlib import Path

from harness.adapters.base import (
    BENCHMARK_COMMENT,
    Adapter,
    Metrics,
    _refuse_unexpected_files,
    _retry_idempotent,
)
from harness.sqlfiles import Variant

METRICS_BATCH_SIZE = 200
_SIMPLE_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


def _quote_ident(name: str) -> str:
    if name.startswith('"') and name.endswith('"') and len(name) >= 2:
        inner = name[1:-1].replace('""', '"')
        return '"' + inner.replace('"', '""') + '"'
    return name if _SIMPLE_IDENT.fullmatch(name) else '"' + name.replace('"', '""') + '"'


def _object_match_name(name: str) -> str:
    if name.startswith('"') and name.endswith('"') and len(name) >= 2:
        return name[1:-1].replace('""', '"')
    return name.upper()


def _monitor_name(warehouse: dict) -> str | None:
    name = str(warehouse.get("resource_monitor") or "")
    return None if name.lower() in ("", "null") else name


HISTORY_SQL = """
SELECT q.query_id, q.execution_time, q.compilation_time, q.bytes_scanned,
       q.partitions_scanned, q.partitions_total,
       COALESCE(q.bytes_spilled_to_local_storage, 0) + COALESCE(q.bytes_spilled_to_remote_storage, 0) AS bytes_spilled,
       CASE WHEN a.query_id IS NULL THEN NULL
            ELSE COALESCE(a.credits_attributed_compute, 0) + COALESCE(a.credits_used_query_acceleration, 0)
       END AS credits
FROM snowflake.account_usage.query_history AS q
LEFT JOIN snowflake.account_usage.query_attribution_history AS a ON a.query_id = q.query_id
WHERE q.start_time >= DATEADD(HOUR, -1, %s::TIMESTAMP_TZ)
  AND q.query_id IN ({placeholders})
"""


class SnowflakeAdapter(Adapter):
    metered_unit = "credit"
    metrics_lag = "up to 45 minutes for timings and up to 8 hours for credits"

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        self._db = None
        self._files = ""

    def connect(self) -> None:
        import snowflake.connector

        self._db = snowflake.connector.connect(
            connection_name=self.config["connection_name"],
            session_parameters={"USE_CACHED_RESULT": False, "TIMEZONE": "UTC"},
        )
        # On the first load the warehouse does not exist yet; Snowflake accepts the name and setup.sql creates it.
        try:
            self._warehouse = self.config["warehouse"]
            if self._find_object("WAREHOUSES", self._warehouse) is not None:
                self._query(f"USE WAREHOUSE {_quote_ident(self._warehouse)}")
        except Exception:
            self._db.close()
            raise

    def close(self) -> None:
        self._db.close()

    def _private_values(self) -> tuple[str | None, ...]:
        db = self._db
        return () if db is None else (db.host, db.account, db.user)

    def _query(self, sql: str, params: Sequence | None = None) -> tuple[list[str], list[tuple], str]:
        # On an interrupt the driver aborts the query on the server itself, before it re-raises (sf_core_python.pyi).
        with self._db.cursor() as cursor:
            if self._timeout_s is not None:
                cursor.execute(sql, params, timeout=self._timeout_s)
            else:
                cursor.execute(sql, params)
            return [c[0].lower() for c in cursor.description or []], cursor.fetchall(), cursor.sfqid

    def _find_object(self, kind: str, name: str) -> dict | None:
        columns, rows, _ = self._query(f"SHOW {kind} LIKE %s", (name,))
        if not rows:
            return None
        target = _object_match_name(name)
        name_idx = columns.index("name")
        for row in rows:
            if row[name_idx] == target:
                return dict(zip(columns, row, strict=True))
        return None

    def verify_benchmark_owned(self) -> None:
        """Refuse full teardown if the database or warehouse lacks the benchmark ownership comment."""
        for kind, name in (("DATABASES", self.config["database"]), ("WAREHOUSES", self._warehouse)):
            obj = self._find_object(kind, name)
            if obj is not None and obj.get("comment") != BENCHMARK_COMMENT:
                raise RuntimeError(
                    f"{kind[:-1].lower()} {name!r} has comment {self.redact(str(obj.get('comment')))!r}, "
                    f"expected {BENCHMARK_COMMENT!r}; refusing full teardown"
                )

    def _benchmark_warehouse(self) -> dict:
        """The warehouse, refused unless it is the X-Small one that setup.sql creates."""
        warehouse = self._find_object("WAREHOUSES", self._warehouse)
        if warehouse is None:
            raise RuntimeError(f"warehouse {self._warehouse} does not exist; run `bench load snowflake` first")
        if warehouse.get("comment") != BENCHMARK_COMMENT:
            raise RuntimeError(
                f"warehouse {self._warehouse} does not have the comment {BENCHMARK_COMMENT!r}, so the benchmark did "
                "not create it; name a new warehouse in the config, or have an admin run platforms/snowflake/setup.sql"
            )
        if warehouse.get("size") != "X-Small":
            raise RuntimeError(f"warehouse {self._warehouse} is {warehouse.get('size')}, but prices assume X-Small")
        return warehouse

    def preflight(self, variants: Sequence[Variant] = ()) -> None:
        """Only SHOW statements, so that a role without admin rights can run it after `--skip-setup`."""
        if _monitor_name(self._benchmark_warehouse()) is None:
            print(
                f"  warning: no resource monitor is visible on warehouse {self._warehouse}, so credits may have no "
                "limit. Ignore this if an admin attached one that your role cannot see."
            )
        for variant in variants:
            if variant.name != "search_optimization":
                continue
            columns, rows, _ = self._query(f"SHOW TABLES LIKE 'ORDERS' IN SCHEMA {variant.schema}")
            progress = [row[columns.index("search_optimization_progress")] for row in rows]
            if len(progress) != 1 or progress[0] is None or float(progress[0]) != 100:
                raise RuntimeError(
                    f"{variant.schema}.orders needs search_optimization_progress = 100, but Snowflake reports "
                    f"{progress[0] if progress else 'no such table'}; the index builds in the background, so try later"
                )

    def _run(self, sql: str, tag: str) -> tuple[list[str], list[tuple], str]:
        if sql.startswith("ALTER RESOURCE MONITOR"):
            # From setup.sql. CREATE ... IF NOT EXISTS leaves a monitor that was already there, and it may be
            # someone else's. It is ours only when the benchmark's own warehouse uses it.
            monitor = f"{self._warehouse}_MONITOR"
            if (_monitor_name(self._benchmark_warehouse()) or "").upper() != monitor.upper():
                print(f"  {monitor} is not the monitor of warehouse {self._warehouse}; its quota was not changed")
                return [], [], ""
        return self._query(sql)

    def result_cache_is_off(self) -> bool:
        columns, rows, _ = self._query("SHOW PARAMETERS LIKE 'USE_CACHED_RESULT' IN SESSION")
        return len(rows) == 1 and str(rows[0][columns.index("value")]).lower() == "false"

    def context(self) -> dict:
        version, region = self._query("SELECT CURRENT_VERSION(), CURRENT_REGION()")[1][0]
        warehouse = self._find_object("WAREHOUSES", self._warehouse)
        if warehouse is None:
            raise RuntimeError(f"warehouse {self._warehouse} does not exist; run `bench load snowflake` first")
        return {
            "engine_version": f"Snowflake {version}",
            "region": region,
            "compute": f"{warehouse['size']} warehouse",
            "warehouse_generation": warehouse.get("generation") or warehouse.get("resource_constraint"),
            "query_acceleration": str(warehouse.get("enable_query_acceleration")).lower(),
            "auto_suspend_seconds": warehouse.get("auto_suspend"),
        }

    def script_values(self) -> dict[str, str]:
        return {
            "database": self.config["database"],
            "warehouse": self._warehouse,
            "credit_quota": str(self.config.get("credit_quota", 10)),
            "files": self._files,
        }

    def _staged_files(self, table: str) -> dict[str, int]:
        """Size of each staged file by its path below the table's folder. COPY INTO reads subfolders as well."""
        columns, rows, _ = self._query(f"LIST @{self._files}/{table}/")
        if not rows:
            return {}
        name, size = columns.index("name"), columns.index("size")
        folder = f"{self._files.rsplit('/', 1)[1]}/{table}/"
        return {str(row[name]).split(folder, 1)[-1]: int(row[size]) for row in rows}

    def upload(self, data: Path, scale: str) -> None:
        self._files = f"{self.config['database']}.files.parquet/{scale}"
        folders = {p: sorted(p.glob("*.parquet")) for p in sorted(data.iterdir()) if p.is_dir()}
        present = {folder: self._staged_files(folder.name) for folder, files in folders.items() if files}
        _refuse_unexpected_files(folders, present)
        for folder, files in folders.items():
            stage = f"@{self._files}/{folder.name}/"
            if not files:
                source = f"{folder.resolve().as_posix()}/*.parquet".replace("'", "\\'")
                self._query(
                    f"PUT 'file://{source}' {stage} "
                    "AUTO_COMPRESS = FALSE SOURCE_COMPRESSION = NONE PARALLEL = 8 OVERWRITE = FALSE"
                )
                continue
            for file in files:
                if present[folder].get(file.name) == file.stat().st_size:
                    continue
                source = file.resolve().as_posix().replace("'", "\\'")
                self._query(
                    f"PUT 'file://{source}' {stage} "
                    "AUTO_COMPRESS = FALSE SOURCE_COMPRESSION = NONE PARALLEL = 8 OVERWRITE = TRUE"
                )

    def metrics(self, statement_ids: Sequence[str], started_at: str) -> dict[str, Metrics]:
        if not statement_ids:
            return {}
        found: dict[str, Metrics] = {}
        for first in range(0, len(statement_ids), METRICS_BATCH_SIZE):
            batch = statement_ids[first : first + METRICS_BATCH_SIZE]
            sql = HISTORY_SQL.format(placeholders=", ".join(["%s"] * len(batch)))
            rows = _retry_idempotent(lambda sql=sql, batch=batch: self._query(sql, (started_at, *batch))[1])
            for row in rows:
                query_id, execution, compilation, scanned, read, total, spilled, credits = row
                # Heuristic: a result served from cache scans nothing and executes in 0 ms;
                # metadata-only queries can also report 0 execution and 0 bytes scanned.
                from_cache = None if execution is None or scanned is None else (execution == 0 and scanned == 0)
                found[query_id] = Metrics(
                    server_ms=None if execution is None else float(execution),
                    compile_ms=None if compilation is None else float(compilation),
                    from_cache=from_cache,
                    bytes_scanned=scanned,
                    files_read=read,
                    files_skipped=None if total is None or read is None else total - read,
                    bytes_spilled=spilled,
                    metered_units=None if credits is None else float(credits),
                )
        return found

    def explain(self, sql: str) -> tuple[str, str]:
        return "\n".join(str(row[0]) for row in self._query(f"EXPLAIN USING TEXT {sql}")[1]), "txt"
