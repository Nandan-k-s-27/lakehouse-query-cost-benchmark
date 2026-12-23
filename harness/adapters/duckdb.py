"""DuckDB: the reference for correct answers, and a local target that proves the harness end to end."""

from __future__ import annotations

import contextlib
import os
import platform
from collections.abc import Sequence
from itertools import count
from pathlib import Path

import duckdb

from harness.adapters.base import Adapter, Metrics


class DuckDBAdapter(Adapter):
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
        self._db.close()

    def cancel(self, statement_id: str | None = None) -> None:
        with contextlib.suppress(Exception):
            self._db.interrupt()

    def _run(self, sql: str, tag: str) -> tuple[list[str], list[tuple], str]:
        cursor = self._db.execute(sql)
        columns = [column[0] for column in cursor.description or []]
        return columns, cursor.fetchall(), f"local-{next(self._ids)}"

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
        return {"files": self._data.resolve().as_posix().replace("'", "''")} if hasattr(self, "_data") else {}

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
        rows = self._db.execute(f"{prefix} {sql}").fetchall()
        return "\n".join(row[1] for row in rows), "txt"
