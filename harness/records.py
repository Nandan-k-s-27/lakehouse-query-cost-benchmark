"""The files of a session: a context.json, a runs.csv and a metrics.csv, which share the session's name."""

from __future__ import annotations

import csv
import json
import os
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from pathlib import Path
from typing import IO

CONTEXT_SUFFIX = ".context.json"


@dataclass(frozen=True)
class Run:
    """One row of results/raw/<session>.runs.csv."""

    run_id: str
    variant: str
    query_id: str
    phase: str  # warmup or measured
    round: int
    started_at: str
    statement_id: str
    client_ms: float | None
    row_count: int | None
    answer: str  # ok, wrong or error
    detail: str


@dataclass(frozen=True)
class Metric:
    """One row of results/raw/<session>.metrics.csv, read from the platform's own history."""

    run_id: str
    server_ms: float | None = None
    compile_ms: float | None = None
    from_cache: bool | None = None
    bytes_scanned: int | None = None
    files_read: int | None = None
    files_skipped: int | None = None
    bytes_spilled: int | None = None
    metered_units: float | None = None


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


@contextmanager
def atomic_open(path: Path, *, binary: bool = False) -> Iterator[IO]:
    """Write a file completely or not at all: a crash leaves the old one, never half of a new one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".partial")
    temporary = Path(name)
    options = {"mode": "wb"} if binary else {"mode": "w", "encoding": "utf-8", "newline": "\n"}
    try:
        with os.fdopen(descriptor, **options) as file:
            yield file
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def write_text(path: Path, text: str) -> None:
    with atomic_open(path) as file:
        file.write(text)


def write_json(path: Path, data: dict) -> None:
    write_text(path, json.dumps(data, indent=2) + "\n")


def read_json(path: Path) -> dict:
    return json.loads(path.read_text("utf-8"))


def context_paths(folder: Path) -> list[Path]:
    """In name order, so that nothing depends on the file system."""
    return sorted(folder.glob(f"*{CONTEXT_SUFFIX}"))


def session_name(context_path: Path) -> str:
    return context_path.name.removesuffix(CONTEXT_SUFFIX)


def runs_path(context_path: Path) -> Path:
    return context_path.with_name(f"{session_name(context_path)}.runs.csv")


def metrics_path(context_path: Path) -> Path:
    return context_path.with_name(f"{session_name(context_path)}.metrics.csv")


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


class CsvLog:
    """Creates (or appends to) a CSV log, flushing after every row and fsyncing on close."""

    def __init__(self, path: Path, row_type: type, *, mode: str = "x") -> None:
        write_header = mode != "a" or not path.exists() or path.stat().st_size == 0
        self._file = path.open(mode, encoding="utf-8", newline="")
        self._writer = csv.DictWriter(self._file, [f.name for f in fields(row_type)], lineterminator="\n")
        if write_header:
            self._writer.writeheader()
            self._file.flush()

    def write(self, row: object) -> None:
        self._writer.writerow(asdict(row))
        self._file.flush()

    def close(self) -> None:
        if not self._file.closed:
            self._file.flush()
            with suppress(OSError):  # the rows are written; some file systems cannot sync
                os.fsync(self._file.fileno())
            self._file.close()

    def __enter__(self) -> CsvLog:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
