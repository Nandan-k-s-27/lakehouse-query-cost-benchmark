"""DuckDB: the reference for correct answers, and a local target that proves the harness end to end."""

from __future__ import annotations

import contextlib
import os
import platform
import threading
from collections.abc import Iterator, Sequence
from itertools import count
from pathlib import Path

import duckdb

from harness.adapters.base import Adapter, Metrics


class DuckDBAdapter(Adapter):
    def __init__(self, config: dict) -> None:
        super().__init__(config)
        self._data: Path | None = None
        self._timed_out = threading.Event()

    def connect(self) -> None:
        path = Path(self.config["database"])
        path.parent.mkdir(parents=True, exist_ok=True)
        self._db = duckdb.connect(str(path))
        try:
            self._db.execute("SET memory_limit = ?", [self.config.get("memory_limit", "2GB")])
            self._db.execute("SET threads = ?", [int(self.config.get("threads", 4))])
            self._db.execute("SET temp_directory = ?", [str(path.parent / "spill")])
            self._db.execute("SET preserve_insertion_order = false")
            with contextlib.suppress(duckdb.Error):
                # ICU extension may not be installed in minimal local environments.
                self._db.execute("SET TimeZone = 'UTC'")
        except Exception:
            self._db.close()
            raise
        self._ids = count(1)

    def close(self) -> None:
        if not self._abandoned:
            self._db.close()

    @contextlib.contextmanager
    def _statement_timeout(self, timeout_s: int | None) -> Iterator[None]:
        """DuckDB has no limit of its own, so a timer interrupts the statement."""
        if timeout_s is None:
            yield
            return

        def stop() -> None:
            self._timed_out.set()
            self._db.interrupt()

        timer = threading.Timer(timeout_s, stop)
        timer.daemon = True
        self._timed_out.clear()
        timer.start()
        try:
            yield
        except duckdb.InterruptException as error:
            if self._timed_out.is_set():
                raise TimeoutError(f"the statement timed out after {timeout_s} s") from error
            raise
        finally:
            # Joined, so that a late interrupt cannot reach the next statement.
            timer.cancel()
            timer.join()

    def _run(self, sql: str, tag: str) -> tuple[list[str], list[tuple], str]:
        columns, rows = self._query(sql)
        return columns, rows, f"local-{next(self._ids)}"

    def _query(self, sql: str) -> tuple[list[str], list[tuple]]:
        def work() -> tuple[list[str], list[tuple]]:
            cursor = self._db.execute(sql)
            return [column[0] for column in cursor.description or []], cursor.fetchall()

        # In the main thread DuckDB often drops the KeyboardInterrupt and finishes the query.
        return self._interruptible(work, lambda: self._db.interrupt())

    def result_cache_is_off(self) -> bool:
        return True  # DuckDB has no result cache

    def context(self) -> dict:
        return {
            "engine_version": f"DuckDB {duckdb.__version__}",
            "region": "local machine",
            "compute": f"{self.config.get('threads', 4)} threads, "
            f"{self.config.get('memory_limit', '2GB')} memory limit",
            "host": f"{platform.system()} {platform.machine()}, {os.cpu_count()} logical CPUs",
        }

    def upload(self, data: Path, scale: str) -> None:
        self._data = data

    def script_values(self) -> dict[str, str]:
        return {} if self._data is None else {"files": self._data.resolve().as_posix().replace("'", "''")}

    def metrics(self, statement_ids: Sequence[str], started_at: str) -> dict[str, Metrics]:
        return {}  # In-process: the client time is the engine time.

    def explain(self, sql: str) -> tuple[str, str]:
        stripped = sql.lstrip()
        while stripped.startswith(("--", "/*")):
            if stripped.startswith("--"):
                newline = stripped.find("\n")
                stripped = "" if newline < 0 else stripped[newline + 1 :].lstrip()
            else:
                end = stripped.find("*/", 2)
                stripped = "" if end < 0 else stripped[end + 2 :].lstrip()
        first_word = stripped.split(None, 1)[0].upper() if stripped else ""
        # Never execute mutating DML during explain().
        prefix = "EXPLAIN" if first_word in {"MERGE", "INSERT", "UPDATE", "DELETE"} else "EXPLAIN ANALYZE"
        rows = self._query(f"{prefix} {sql}")[1]
        return "\n".join(row[1] for row in rows), "txt"
