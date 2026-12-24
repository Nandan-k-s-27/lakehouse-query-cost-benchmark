"""What the harness needs from a platform. Each adapter only translates; no measuring logic lives there."""

from __future__ import annotations

import re
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path

from harness.sqlfiles import Variant

BENCHMARK_COMMENT = "lakehouse-query-cost-benchmark"  # setup.sql puts it on what the benchmark creates

# A secret's value: in ODBC braces, in quotes (also JSON inside JSON), or up to the next separator.
# A value that a shortened message cuts off is masked to the end.
_SECRET_VALUE = (
    r"(?:\[REDACTED\]"  # already masked, and an error text may pass through here twice
    r"|\{(?:[^}]|\}\})*(?:\}|$)"
    r"|\\\"[^\"]*(?:\"|$)"
    r"|\"(?:[^\"\\]|\\(?:[\s\S]|$))*(?:\"|$)"
    r"|'[^']*(?:'|$)"
    r"|[^\s;&\"']+)"
)
_SECRET_PATTERNS = (
    (re.compile(r"(?i)(bearer\s+)[^\s,;\"']+"), r"\1[REDACTED]"),
    (re.compile(r"(?i)(authorization\\?[\"']?\s*[:=]\s*\\?[\"']?basic\s+)[^\s,;\"'\\]+"), r"\1[REDACTED]"),
    # Without the header name, only text that looks like Base64 counts: "basic authentication" is not a secret.
    (
        re.compile(r"\b([Bb]asic\s+)(?=[A-Za-z+/]*(?:[0-9=]|[a-z][A-Z]))[A-Za-z0-9+/]{8,}={0,2}(?![\w-])"),
        r"\1[REDACTED]",
    ),
    (
        re.compile(
            r"(?i)(?<![A-Za-z0-9_])"
            r"(accountkey|sharedaccesssignature|pwd|password|client_secret|(?:access|refresh|id)_token)"
            r"(\\?[\"']?\s*[:=]\s*)" + _SECRET_VALUE
        ),
        r"\1\2[REDACTED]",
    ),
    # "unexpected token: 'FROM'" is an ordinary SQL error, so these need an equals sign or a quoted JSON name.
    # The longer names are the parts of a signed storage URL, which a failed download can quote.
    (
        re.compile(
            r"(?i)(?<![A-Za-z0-9_])(sig|signature|credential|token|awsaccesskeyid|googleaccessid)(\s*=\s*)"
            + _SECRET_VALUE
        ),
        r"\1\2[REDACTED]",
    ),
    (re.compile(r"\beyJ[\w-]{8,}(?:\.[\w-]*)*"), "[REDACTED]"),  # a JSON web token
    (re.compile(r"(?i)(\"(?:token|signature|credential)\\?\"\s*:\s*)" + _SECRET_VALUE), r"\1[REDACTED]"),
    (re.compile(r"dapi[A-Za-z0-9]{16,}"), "[REDACTED]"),
    (re.compile(r"(?<![\w.+%-])[\w.+%-]{1,64}@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}"), "[REDACTED]"),
    (re.compile(r"(?i)(?<![0-9a-z])[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}(?![0-9a-z])"), "[REDACTED]"),
)
JOIN_SECONDS = 0.1  # how long an interrupt may wait to be noticed; a finished statement returns at once
CANCEL_WAIT_SECONDS = 15
_SHORTEST_PRIVATE_VALUE = 6  # masking a shorter one, such as "wh", would damage ordinary words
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


def refuse_unexpected_files(local: Mapping[Path, list[Path]], remote: Mapping[Path, Mapping[str, int]]) -> None:
    """The load reads whole folders, so a Parquet file left by an earlier data set would be loaded as well."""
    found = [
        f"{folder.name}/{name}"
        for folder, names in remote.items()
        for name in sorted(set(names) - {file.name for file in local[folder]})
        if name.lower().endswith(".parquet")
    ]
    if found:
        raise RuntimeError(
            f"the upload folder holds {len(found)} Parquet file(s) that this data set does not have, and they would "
            f"be loaded too. Nothing was uploaded or deleted. Remove them and load again: {', '.join(found)}"
        )


def _is_transient(error: Exception) -> bool:
    if isinstance(error, (TimeoutError, ConnectionError)):
        return True
    message = str(error).lower()
    return any(marker in message for marker in _TRANSIENT_MARKERS)


def retry_idempotent[T](fn: Callable[[], T], *, attempts: int = 3, base_delay: float = 0.5) -> T:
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

    metrics_lag = "none"
    longest_timeout_s: int | None = None
    # Printed before setup.sql runs and after the teardown statements. {warehouse} and so on come from the config.
    setup_warning: str | None = None
    teardown_reminders: tuple[str, ...] = ()

    def __init__(self, config: dict) -> None:
        self.config = config
        self._timeout_s: int | None = None
        self._work_ms: float | None = None  # how long the last interruptible call took inside its thread
        # Set by metrics(): costs of this session, saved ones too, are not valid. Final means that no change in the
        # config can make them valid.
        self.metering_rejected = False
        self.metering_rejection_is_final = False
        self._abandoned = False  # a statement did not stop, and its thread still uses the connection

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
        """Execute, fetch every row, and return the columns, the rows and the platform's statement id.

        When an interrupt (KeyboardInterrupt) unwinds through this call, the statement must stop on the platform too.
        """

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

    def preflight(self, variants: Sequence[Variant] = ()) -> None:
        """Raise RuntimeError when the platform is not in the state that billable work assumes. May print warnings."""
        return None

    def verify_benchmark_owned(self) -> None:
        """Raise RuntimeError unless the shared objects that a full teardown drops belong to the benchmark."""
        raise RuntimeError("cannot confirm that the benchmark created these objects; refusing full teardown")

    def _private_values(self) -> Iterable[str | None]:
        """Hosts, ids and account names that must not reach a results file."""
        return ()

    def redact(self, text: str) -> str:
        """Mask secrets and this adapter's private values. Longest first, because a host may contain an account."""
        values = {str(value) for value in self._private_values() if value}
        for value in sorted(values, key=len, reverse=True):
            if len(value) >= _SHORTEST_PRIVATE_VALUE:
                text = re.sub(rf"(?<!\w){re.escape(value)}(?!\w)", "[REDACTED]", text, flags=re.IGNORECASE)
        return redact_secrets(text)

    def describe(self, error: Exception) -> str:
        """An error in one short line that may be published."""
        return self.redact(" ".join(str(error).split()))[:300]

    def _interruptible[T](self, work: Callable[[], T], cancel: Callable[[], object]) -> T:
        """Run a blocking driver call so that an interrupt can stop it.

        Python handles a signal only between two instructions of the main thread, and a driver call is one
        instruction. So the call runs in a thread while the main thread waits in short steps.
        """
        results: list[T] = []
        errors: list[BaseException] = []
        stopped = threading.Event()

        def run() -> None:
            if stopped.is_set():  # the interrupt came before this thread had really started
                return
            started = time.perf_counter()  # in here, so that a busy machine's thread switches are not measured
            try:
                results.append(work())
            except BaseException as error:
                errors.append(error)
            self._work_ms = (time.perf_counter() - started) * 1000

        thread = threading.Thread(target=run, daemon=True)
        try:
            thread.start()  # inside, because an interrupt can arrive as soon as the thread runs
            while thread.is_alive():
                thread.join(JOIN_SECONDS)
        except BaseException:
            stopped.set()
            self._abandoned = True  # until the thread has ended, whatever interrupts the wait
            deadline = time.monotonic() + CANCEL_WAIT_SECONDS
            while thread.is_alive() and time.monotonic() < deadline:
                with suppress(Exception):
                    cancel()  # repeated, because it does nothing before the statement has reached the driver
                thread.join(min(1.0, CANCEL_WAIT_SECONDS))
            self._abandoned = thread.is_alive()
            raise
        if errors:
            raise errors[0]
        return results[0]

    @contextmanager
    def _statement_timeout(self, timeout_s: int | None) -> Iterator[None]:
        """Hold the limit for one statement. This runs outside the measured time."""
        previous, self._timeout_s = self._timeout_s, timeout_s
        try:
            yield
        finally:
            self._timeout_s = previous

    def execute(self, sql: str, tag: str = "", *, timeout_s: int | None = None) -> Result:
        with self._statement_timeout(timeout_s):
            self._work_ms = None
            started = time.perf_counter()
            columns, rows, statement_id = self._run(sql, tag)
            client_ms = (time.perf_counter() - started) * 1000
            if self._work_ms is not None:
                client_ms = self._work_ms
        return Result(columns, rows, statement_id, client_ms)
