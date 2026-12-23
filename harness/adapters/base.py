"""What the harness needs from a platform. Each adapter only translates; no measuring logic lives there."""

from __future__ import annotations

import re
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

_SECRET_PATTERNS = (
    (re.compile(r"(?i)(bearer\s+)[^\s,;\"']+"), r"\1[REDACTED]"),
    (
        re.compile(
            r"(?i)(?<![A-Za-z0-9_])"
            r"(sig|accountkey|sharedaccesssignature|pwd|password|access_token|token)"
            r"(\s*=\s*)([^\s;&\"']+)"
        ),
        r"\1\2[REDACTED]",
    ),
    (re.compile(r"dapi[A-Za-z0-9]{16,}"), "[REDACTED]"),
)
_TRANSIENT_MARKERS = (
    "429",
    "503",
    "too many requests",
    "service unavailable",
    "throttl",
    "temporarily unavailable",
    "connection reset",
    "timed out",
    "timeout",
)


def redact_secrets(text: str) -> str:
    """Mask common credential/token patterns in error strings before logging or persisting."""
    result = text
    for pattern, replacement in _SECRET_PATTERNS:
        result = pattern.sub(replacement, result)
    return result


def _is_transient(error: Exception) -> bool:
    if isinstance(error, (TimeoutError, ConnectionError)):
        return True
    message = str(error).lower()
    return any(marker in message for marker in _TRANSIENT_MARKERS)


def _retry_idempotent[T](fn: Callable[[], T], *, attempts: int = 3, base_delay: float = 0.5) -> T:
    """Retry genuinely transient failures on idempotent read/metadata calls only.

    Never wrap non-idempotent DDL or DML (such as M1 MERGE) in this helper.
    """
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as error:
            if attempt >= attempts or not _is_transient(error):
                raise
            time.sleep(base_delay * (2 ** (attempt - 1)))
    raise AssertionError("unreachable")


@dataclass(frozen=True)
class Result:
    columns: list[str]
    rows: list[tuple]
    statement_id: str
    client_ms: float


@dataclass
class Metrics:
    """Server-side facts about one statement. None means the platform did not report it.

    Comparability notes:
    - `server_ms` is execution-only on Snowflake and Databricks (`compile_ms` is separate),
      whereas Fabric reports `total_elapsed_time_ms` (which includes compilation and queueing).
    - `from_cache` must stay `None` when unreported; do not coerce unknown values to `False`.
    - `metered_units` reflects active query compute attribution on all three cloud platforms
      (excluding idle warehouse / capacity smoothing time).
    """

    server_ms: float | None = None
    compile_ms: float | None = None
    from_cache: bool | None = None
    bytes_scanned: int | None = None
    files_read: int | None = None  # micro-partitions on Snowflake
    files_skipped: int | None = None
    bytes_spilled: int | None = None
    metered_units: float | None = None  # credits, DBU or CU-hours


class Adapter(ABC):
    """Use as a context manager. `config` is this platform's section of bench.toml."""

    metered_unit: str | None = None
    metrics_lag = "none"
    setup_warning: str | None = None
    teardown_reminders: tuple[str, ...] = ()

    def __init__(self, config: dict) -> None:
        self.config = config

    def __enter__(self) -> Adapter:
        self.connect()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @abstractmethod
    def connect(self) -> None:
        """Open a session with the result cache off and the time zone set to UTC."""

    @abstractmethod
    def close(self) -> None: ...

    @abstractmethod
    def _run(self, sql: str, tag: str) -> tuple[list[str], list[tuple], str]:
        """Execute, fetch every row, and return the columns, the rows and the platform's statement id."""

    @abstractmethod
    def result_cache_is_off(self) -> bool:
        """Ask the platform, rather than trusting the setting we sent."""

    @abstractmethod
    def context(self) -> dict:
        """Engine version, region and compute size, as reported by the platform. No account identifiers."""

    @abstractmethod
    def upload(self, data: Path, scale: str) -> None:
        """Copy the generated Parquet files to where load.sql expects them."""

    @abstractmethod
    def metrics(self, statement_ids: Sequence[str], started_at: str) -> dict[str, Metrics]:
        """Server-side history for these statements. `started_at` is the session start, ISO 8601 in UTC."""

    @abstractmethod
    def explain(self, sql: str) -> tuple[str, str]:
        """The query plan and a file extension for it."""

    def script_values(self) -> dict[str, str]:
        """Placeholders available to the platform's SQL scripts."""
        return {}

    def execute(self, sql: str, tag: str = "", *, timeout_s: int | None = None) -> Result:
        started = time.perf_counter()
        previous = getattr(self, "_timeout_s", None)
        self._timeout_s = timeout_s
        try:
            columns, rows, statement_id = self._run(sql, tag)
        finally:
            self._timeout_s = previous
        return Result(columns, rows, statement_id, (time.perf_counter() - started) * 1000)

    def preflight(self, variants: Sequence = ()) -> None:
        """Raise RuntimeError when the platform is not in the state that billable work assumes."""
        return None

    def verify_benchmark_owned(self) -> None:
        raise RuntimeError("cannot confirm that the benchmark created these objects; refusing full teardown")

    def redact(self, text: str) -> str:
        return redact_secrets(text)
