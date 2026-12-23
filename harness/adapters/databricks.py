"""Databricks SQL warehouse: the SQL connector runs queries, the SDK uploads files and reads query history."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path

from harness.adapters.base import (
    BENCHMARK_COMMENT,
    Adapter,
    Metrics,
    _refuse_unexpected_files,
    _retry_idempotent,
)

# The first needs account admin rights. The second holds the same rows for workspace admins.
COST_TABLES = ("system.billing.attributed_cost", "system.billing_by_principal.attributed_cost")
BATCH_SIZE = 50
LONGEST_TIMEOUT_SECONDS = 172_800  # the documented range of STATEMENT_TIMEOUT ends at two days
_UNKNOWN = object()
_UNREADABLE_MARKERS = (
    "permission",
    "unauthorized",
    "forbidden",
    "insufficient_permissions",
    "table_or_view_not_found",
    "schema_not_found",
    "does not exist",
    "not readable",
)
COST_SQL = """
SELECT usage_metadata.sql.statement_id AS statement_id, SUM(active_usage_quantity) AS dbu
FROM {table}
WHERE usage_unit = 'DBU'
  AND start_time >= TIMESTAMP {started_at} - INTERVAL 1 HOUR
  AND usage_metadata.sql.statement_id IN ({ids})
GROUP BY usage_metadata.sql.statement_id
"""


def _sql_literal(value: str) -> str:
    # A backslash starts an escape sequence here, so a value could otherwise end the literal early.
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


def _is_unreadable_error(error: Exception) -> bool:
    if isinstance(error, PermissionError):
        return True
    message = str(error).lower()
    return any(marker in message for marker in _UNREADABLE_MARKERS)


class DatabricksAdapter(Adapter):
    metered_unit = "DBU"
    metrics_lag = "minutes for timings and up to 24 hours for cost"

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        self._files = ""
        self._host = ""
        self._session_timeout: object = None  # what STATEMENT_TIMEOUT is set to; None is the platform's default

    def connect(self) -> None:
        from databricks import sql
        from databricks.sdk import WorkspaceClient

        self._client = WorkspaceClient(profile=self.config.get("profile"))
        host = self._client.config.host
        if not host:
            raise RuntimeError("Databricks workspace host is not configured")
        self._host = host.removeprefix("https://").rstrip("/")
        self._warehouse_id = self.config["warehouse_id"]
        self._db = sql.connect(
            server_hostname=self._host,
            http_path=f"/sql/1.0/warehouses/{self._warehouse_id}",
            credentials_provider=lambda: self._client.config.authenticate,
        )
        try:
            self._query("SET use_cached_result = false")
            self._query("SET TIME ZONE 'UTC'")
        except Exception:
            self._db.close()
            raise

    def close(self) -> None:
        self._db.close()

    def _private_values(self) -> tuple[str | None, ...]:
        return self._host, self._host.split(".")[0], self.config.get("warehouse_id")

    def _query(self, sql: str) -> tuple[list[str], list[tuple], str]:
        with self._db.cursor() as cursor:
            try:
                cursor.execute(sql)
                columns = [column[0] for column in cursor.description or []]
                rows = [tuple(row) for row in cursor.fetchall()] if columns else []
                return columns, rows, cursor.query_id
            except Exception:
                raise
            except BaseException:
                # An interrupt leaves the statement running. Cancel here and not in a signal handler, which could
                # start this request in the middle of another one on the same connection.
                with suppress(Exception):
                    cursor.cancel()
                raise

    def _set_session_timeout(self, timeout_s: int | None) -> None:
        if timeout_s == self._session_timeout:
            return
        self._session_timeout = _UNKNOWN  # until the statement below succeeds
        self._query("RESET STATEMENT_TIMEOUT" if timeout_s is None else f"SET STATEMENT_TIMEOUT = {timeout_s}")
        self._session_timeout = timeout_s

    @contextmanager
    def _statement_timeout(self, timeout_s: int | None) -> Iterator[None]:
        """The limit is a session setting, so set it before the measured time starts and reset it afterwards."""
        if timeout_s is not None and (type(timeout_s) is not int or not 1 <= timeout_s <= LONGEST_TIMEOUT_SECONDS):
            raise ValueError(f"a Databricks timeout must be 1 to {LONGEST_TIMEOUT_SECONDS} whole seconds")
        self._set_session_timeout(timeout_s)
        try:
            yield
        finally:
            # A failed reset must not discard the measurement. The next statement tries it again.
            with suppress(Exception):
                self._set_session_timeout(None)

    def verify_benchmark_owned(self) -> None:
        """Refuse full teardown if somebody else's bench_files schema would be dropped. A missing one is fine."""
        catalog = self.config["catalog"]
        rows = self._query(
            f"SELECT comment FROM {catalog}.information_schema.schemata WHERE schema_name = 'bench_files'"
        )[1]
        if rows and rows[0][0] != BENCHMARK_COMMENT:
            raise RuntimeError(
                f"schema {catalog}.bench_files has comment {self.redact(str(rows[0][0]))!r}, "
                f"expected {BENCHMARK_COMMENT!r}; refusing full teardown"
            )

    def _run(self, sql: str, tag: str) -> tuple[list[str], list[tuple], str]:
        return self._query(sql)

    def result_cache_is_off(self) -> bool:
        rows = self._query("SET use_cached_result")[1]
        return len(rows) == 1 and str(rows[0][-1]).lower() == "false"

    def context(self) -> dict:
        warehouse = self._client.warehouses.get(self._warehouse_id)
        version = self._query("SELECT current_version().dbsql_version")[1][0][0]
        kind = "serverless" if warehouse.enable_serverless_compute else "classic"
        return {
            "engine_version": f"Databricks SQL {version}",
            "region": self.config.get("region"),
            "compute": f"{warehouse.cluster_size} {kind} SQL warehouse",
            "photon": warehouse.enable_photon,
            "max_clusters": warehouse.max_num_clusters,
            "auto_stop_minutes": warehouse.auto_stop_mins,
        }

    def script_values(self) -> dict[str, str]:
        return {"catalog": self.config["catalog"], "files": self._files}

    def upload(self, data: Path, scale: str) -> None:
        self._files = f"/Volumes/{self.config['catalog']}/bench_files/parquet/{scale}"
        folders = {p: sorted(p.glob("*.parquet")) for p in sorted(data.iterdir()) if p.is_dir()}
        present = {}
        for folder in folders:
            target = f"{self._files}/{folder.name}"
            self._client.files.create_directory(target)
            entries = _retry_idempotent(lambda target=target: list(self._client.files.list_directory_contents(target)))
            present[folder] = {f.name: f.file_size for f in entries}
        _refuse_unexpected_files(folders, present)
        for folder, files in folders.items():
            for file in files:
                if present[folder].get(file.name) != file.stat().st_size:
                    self._client.files.upload_from(
                        f"{self._files}/{folder.name}/{file.name}", str(file), overwrite=True
                    )

    def _dbu(self, statement_ids: Sequence[str], started_at: str) -> dict[str, float]:
        """Attributed DBU per statement, or nothing when this user can read neither table."""
        if not statement_ids:
            return {}
        started_literal = _sql_literal(started_at)
        for table in COST_TABLES:
            totals: dict[str, float] = {}
            try:
                for first in range(0, len(statement_ids), BATCH_SIZE):
                    batch = statement_ids[first : first + BATCH_SIZE]
                    ids = ", ".join(_sql_literal(statement_id) for statement_id in batch)
                    query_sql = COST_SQL.format(table=table, started_at=started_literal, ids=ids)
                    rows = _retry_idempotent(lambda query_sql=query_sql: self._query(query_sql)[1])
                    for statement_id, dbu in rows:
                        if dbu is not None:
                            totals[statement_id] = totals.get(statement_id, 0.0) + float(dbu)
            except Exception as error:
                if _is_unreadable_error(error):
                    print(f"  {table} is not readable: {self.redact(str(error)).splitlines()[0][:160]}")
                    continue
                raise
            # Table was readable; return immediately even if empty (e.g., billing lag) to skip redundant fallback.
            return totals
        return {}

    def metrics(self, statement_ids: Sequence[str], started_at: str) -> dict[str, Metrics]:
        if not statement_ids:
            return {}
        from databricks.sdk.service.sql import QueryFilter

        found: dict[str, Metrics] = {}
        for first in range(0, len(statement_ids), BATCH_SIZE):
            batch = list(statement_ids[first : first + BATCH_SIZE])
            token = None
            while True:
                page = _retry_idempotent(
                    lambda batch=batch, token=token: self._client.query_history.list(
                        filter_by=QueryFilter(statement_ids=batch),
                        include_metrics=True,
                        max_results=100,
                        page_token=token,
                    )
                )
                for query in page.res or []:
                    m = query.metrics
                    if m is None or not query.is_final:
                        continue
                    found[query.query_id] = Metrics(
                        server_ms=m.execution_time_ms,
                        compile_ms=m.compilation_time_ms,
                        from_cache=None if m.result_from_cache is None else bool(m.result_from_cache),
                        bytes_scanned=m.read_bytes,
                        files_read=m.read_files_count,
                        files_skipped=m.pruned_files_count,
                        bytes_spilled=m.spill_to_disk_bytes,
                    )
                token = page.next_page_token
                if not page.has_next_page or not token:
                    break
        for statement_id, dbu in self._dbu(statement_ids, started_at).items():
            if statement_id in found:
                found[statement_id].metered_units = dbu
        return found

    def explain(self, sql: str) -> tuple[str, str]:
        return "\n".join(str(row[0]) for row in self._query(f"EXPLAIN FORMATTED {sql}")[1]), "txt"
