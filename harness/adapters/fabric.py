"""Microsoft Fabric Warehouse over ODBC, with the files staged in a lakehouse in the same workspace."""

from __future__ import annotations

import re
import struct
import threading
import time
from collections.abc import Callable, Sequence
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path

from harness.adapters.base import Adapter, Metrics, _refuse_unexpected_files, _retry_idempotent

SQL_COPT_SS_ACCESS_TOKEN = 1256
DRIVER = "ODBC Driver 18 for SQL Server"
ONELAKE = "https://onelake.dfs.fabric.microsoft.com"
TOKEN_SCOPE = "https://database.windows.net/.default"
TOKEN_REFRESH_MARGIN_SECONDS = 300
JOIN_SECONDS = 0.1  # how long an interrupt may wait to be noticed; a finished statement returns at once
CANCEL_WAIT_SECONDS = 15
# "One Fabric Data Warehouse core is equivalent to 0.538 Fabric Capacity Units", from
# https://learn.microsoft.com/en-us/fabric/enterprise/fabric-operations, read on 24 December 2026.
# With query acceleration it is 3.446, for every query in the workspace, accelerated or not.
CU_PER_VCORE = 0.538
_CREATE_TABLE_AS_SELECT = re.compile(r"^\s*CREATE\s+TABLE\b.*\bAS\s+SELECT\b", re.IGNORECASE | re.DOTALL)
HISTORY_SQL = """
SELECT label, total_elapsed_time_ms, allocated_cpu_time_ms, result_cache_hit, is_accelerated,
       COALESCE(data_scanned_remote_storage_mb, 0)
         + COALESCE(data_scanned_memory_mb, 0)
         + COALESCE(data_scanned_disk_mb, 0) AS scanned_mb
FROM queryinsights.exec_requests_history
WHERE status = 'Succeeded' {time_filter}AND label IN ({placeholders})
ORDER BY submit_time DESC
"""


def _odbc_escape(value: str) -> str:
    return "{" + value.replace("}", "}}") + "}"


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _strip_comments_and_literals(sql: str) -> str:
    """Drop SQL comments and single-quoted string contents for statement classification."""
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        if sql.startswith("--", i):
            end = sql.find("\n", i)
            i = n if end < 0 else end
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end < 0 else end + 2
            out.append(" ")
        elif sql[i] == "'":
            i += 1
            while i < n:
                if sql[i] == "'":
                    if i + 1 < n and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            out.append(" '' ")
        else:
            out.append(sql[i])
            i += 1
    return "".join(out)


def _is_labellable(sql: str) -> tuple[bool, bool]:
    """Return (accepts_label, is_merge) after stripping comments and string literals."""
    cleaned = _strip_comments_and_literals(sql).strip()
    if not cleaned:
        return False, False
    first_word = cleaned.split(None, 1)[0].upper()
    is_merge = first_word == "MERGE"
    accepts_label = first_word in {"SELECT", "WITH", "MERGE"} or bool(_CREATE_TABLE_AS_SELECT.match(cleaned))
    return accepts_label, is_merge


def _utc_cutoff(started_at: str) -> str:
    """Convert an ISO 8601 timestamp (including Z/+00:00) to a naive UTC DATETIME2(6) literal minus 1 hour."""
    dt = datetime.fromisoformat(started_at)
    if dt.tzinfo is not None:
        dt = dt.astimezone(UTC)
    return (dt - timedelta(hours=1)).replace(tzinfo=None).strftime("%Y-%m-%d %H:%M:%S")


class FabricAdapter(Adapter):
    """Statements are found again through their label, because ODBC does not return the statement id."""

    metered_unit = "CU-hour"
    metrics_lag = "a few minutes; check the total against the Capacity Metrics app within 14 days"
    setup_warning = (
        "setup.sql turns result set caching off for the whole warehouse {warehouse}, which affects every user of it. "
        "Use a dedicated benchmark warehouse."
    )
    teardown_reminders = (
        "delete the uploaded files yourself: Files/bench/<scale> in the lakehouse {lakehouse}",
        "pause the capacity, which costs money while it runs",
        "if result set caching was on before the benchmark, turn it on again: "
        "ALTER DATABASE [{warehouse}] SET RESULT_SET_CACHING ON;",
    )

    def __init__(self, config: dict) -> None:
        super().__init__(config)
        self._db = None
        self._credential = None
        self._token_expires_on = 0
        self._files = ""
        self._abandoned = False  # a statement did not stop, and its thread still uses the connection

    def _open_connection(self, token_str: str) -> object:
        import pyodbc

        token = token_str.encode("utf-16-le")
        server = _odbc_escape(f"{self.config['server']},1433")
        database = _odbc_escape(self.config["warehouse"])
        return pyodbc.connect(
            f"Driver={{{DRIVER}}};Server={server};Database={database};Encrypt=yes;TrustServerCertificate=no",
            attrs_before={SQL_COPT_SS_ACCESS_TOKEN: struct.pack(f"<I{len(token)}s", len(token), token)},
            autocommit=True,
        )

    def _ensure_token(self) -> None:
        if self._credential is None:
            return
        if time.time() < self._token_expires_on - TOKEN_REFRESH_MARGIN_SECONDS:
            return
        access_token = self._credential.get_token(TOKEN_SCOPE)
        new_db = self._open_connection(access_token.token)
        old_db, self._db = self._db, new_db
        self._token_expires_on = access_token.expires_on
        if old_db is not None:
            old_db.close()

    def connect(self) -> None:
        import pyodbc
        from azure.identity import DefaultAzureCredential

        if DRIVER not in pyodbc.drivers():
            raise RuntimeError(f"install '{DRIVER}'; found: {', '.join(pyodbc.drivers()) or 'none'}")
        self._credential = DefaultAzureCredential(exclude_interactive_browser_credential=False)
        access_token = self._credential.get_token(TOKEN_SCOPE)
        self._db = self._open_connection(access_token.token)
        self._token_expires_on = access_token.expires_on

    def close(self) -> None:
        if not self._abandoned:
            self._db.close()

    def _private_values(self) -> tuple[str | None, ...]:
        server = self.config.get("server", "")
        return server, server.split(".")[0], self.config.get("workspace_id"), self.config.get("lakehouse_id")

    def _in_thread[T](self, cursor: object, work: Callable[[], T]) -> T:
        """Run a blocking ODBC call so that an interrupt can stop it.

        Python handles a signal only between two instructions of the main thread, and an ODBC call is one
        instruction. So the call runs in a thread while the main thread waits in short steps.
        """
        results: list[T] = []
        errors: list[BaseException] = []

        def run() -> None:
            try:
                results.append(work())
            except BaseException as error:
                errors.append(error)

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        try:
            while thread.is_alive():
                thread.join(JOIN_SECONDS)
        except BaseException:
            self._abandoned = True  # until the thread has ended, whatever interrupts the wait
            deadline = time.monotonic() + CANCEL_WAIT_SECONDS
            while thread.is_alive() and time.monotonic() < deadline:
                with suppress(Exception):
                    cursor.cancel()  # repeated, because it does nothing before the statement has reached the driver
                thread.join(min(1.0, CANCEL_WAIT_SECONDS))
            self._abandoned = thread.is_alive()
            raise
        if errors:
            raise errors[0]
        return results[0]

    def _query(self, sql: str, params: Sequence = ()) -> tuple[list[str], list[tuple]]:
        self._ensure_token()
        return self._query_on(self._db, sql, params)

    def _query_on(self, db: object, sql: str, params: Sequence = ()) -> tuple[list[str], list[tuple]]:
        restore_timeout = self._timeout_s is not None and hasattr(db, "timeout")
        old_timeout = db.timeout if restore_timeout else None
        if restore_timeout:
            db.timeout = self._timeout_s
        cursor = db.cursor()

        def work() -> tuple[list[str], list[tuple]]:
            cursor.execute(sql, *params)
            columns, rows = [], []
            while True:  # MERGE and COPY INTO send row counts before or instead of a result set
                if cursor.description:
                    columns = [column[0] for column in cursor.description]
                    rows = [tuple(row) for row in cursor.fetchall()]
                if not cursor.nextset():
                    return columns, rows

        try:
            return self._in_thread(cursor, work)
        except Exception as error:
            redacted = self.redact(str(error))
            if redacted != str(error):
                try:
                    replacement = type(error)(redacted)
                except Exception:
                    replacement = RuntimeError(redacted)
                raise replacement from None
            raise
        finally:
            if not self._abandoned:  # closing a handle that a thread still uses can crash the driver
                if restore_timeout:
                    db.timeout = old_timeout
                cursor.close()

    def _run(self, sql: str, tag: str) -> tuple[list[str], list[tuple], str]:
        # Only queries, MERGE and CREATE TABLE AS SELECT accept a label.
        accepts_label, is_merge = _is_labellable(sql)
        labelled = bool(tag) and accepts_label
        if labelled:
            body = sql.rstrip().rstrip(";").rstrip()
            sql = f"{body}\nOPTION (LABEL = {_sql_literal(tag)});"
        elif is_merge and not sql.rstrip().endswith(";"):
            sql += ";"
        return *self._query(sql), tag if labelled else ""

    def result_cache_is_off(self) -> bool:
        rows = self._query("SELECT is_result_set_caching_on FROM sys.databases WHERE database_id = DB_ID()")[1]
        return len(rows) == 1 and not rows[0][0]

    def context(self) -> dict:
        return {
            "engine_version": self._query("SELECT @@VERSION")[1][0][0].splitlines()[0].strip(),
            "region": self.config.get("region"),
            "compute": f"{self.config['capacity']} capacity",
        }

    def script_values(self) -> dict[str, str]:
        return {"warehouse": self.config["warehouse"], "files": self._files}

    def upload(self, data: Path, scale: str) -> None:
        from azure.core.exceptions import ResourceNotFoundError
        from azure.storage.filedatalake import DataLakeServiceClient

        workspace, lakehouse = self.config["workspace_id"], self.config["lakehouse_id"]
        root = f"{lakehouse}/Files/bench/{scale}"
        self._files = f"{ONELAKE}/{workspace}/{root}"
        with DataLakeServiceClient(ONELAKE, credential=self._credential) as service:
            files = service.get_file_system_client(workspace)
            folders = {p: sorted(p.glob("*.parquet")) for p in sorted(data.iterdir()) if p.is_dir()}
            present = {}
            for folder in folders:
                folder_path = f"{root}/{folder.name}"
                try:
                    paths = _retry_idempotent(
                        lambda folder_path=folder_path: list(files.get_paths(path=folder_path, recursive=False))
                    )
                    present[folder] = {Path(p.name).name: p.content_length for p in paths if not p.is_directory}
                except ResourceNotFoundError:
                    present[folder] = {}
            _refuse_unexpected_files(folders, present)
            for folder, local in folders.items():
                for file in local:
                    if present[folder].get(file.name) == file.stat().st_size:
                        continue
                    client = files.get_file_client(f"{root}/{folder.name}/{file.name}")
                    with file.open("rb") as stream:
                        client.upload_data(stream, overwrite=True, max_concurrency=4)

    def metrics(self, statement_ids: Sequence[str], started_at: str) -> dict[str, Metrics]:
        if not statement_ids:
            return {}
        found: dict[str, Metrics] = {}
        accelerated = False
        cutoff = _utc_cutoff(started_at) if started_at else None
        time_filter = "AND submit_time >= CAST(? AS DATETIME2(6)) " if cutoff else ""
        for first in range(0, len(statement_ids), 500):
            batch = list(statement_ids[first : first + 500])
            sql = HISTORY_SQL.format(time_filter=time_filter, placeholders=", ".join("?" * len(batch)))
            params = [cutoff, *batch] if cutoff else batch
            for label, elapsed, cpu_ms, cache_hit, is_accelerated, scanned_mb in self._query(sql, params)[1]:
                accelerated = accelerated or is_accelerated == 1
                # ORDER BY submit_time DESC ensures setdefault keeps the latest execution for duplicate labels.
                # Note: Fabric docs describe *_mb as megabytes without specifying MB (1e6) vs MiB (2**20, ~4.9%).
                found.setdefault(
                    label,
                    Metrics(
                        server_ms=None if elapsed is None else float(elapsed),
                        from_cache=None if cache_hit is None else cache_hit == 2,
                        bytes_scanned=None if scanned_mb is None else int(float(scanned_mb) * 1_000_000),
                        metered_units=None if cpu_ms is None else float(cpu_ms) / 3_600_000 * CU_PER_VCORE,
                    ),
                )
        reason = None
        if self.config.get("query_acceleration") is not False:
            reason = "[fabric] in the config does not state query_acceleration = false"
        elif accelerated:
            reason = "Fabric reports accelerated statements, although the config states query_acceleration = false"
        if reason:
            print(f"  no metered CU-hours: {reason}, and {CU_PER_VCORE} CU per vCore is wrong with acceleration")
            for metrics in found.values():
                metrics.metered_units = None
        return found

    def explain(self, sql: str) -> tuple[str, str]:
        # A token refresh opens a new connection, where SHOWPLAN is off and the statement would really run. So
        # refresh once and stay on one connection.
        self._ensure_token()
        db = self._db
        self._query_on(db, "SET SHOWPLAN_XML ON")
        failed = False
        try:
            return "\n".join(str(row[0]) for row in self._query_on(db, sql)[1]), "sqlplan"
        except BaseException:
            failed = True
            raise
        finally:
            try:
                if not self._abandoned:
                    self._query_on(db, "SET SHOWPLAN_XML OFF")
            except Exception:
                if not failed:
                    raise
