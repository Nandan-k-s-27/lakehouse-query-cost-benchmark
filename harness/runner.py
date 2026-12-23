"""Runs the queries and writes one CSV row per run, flushed as it goes so that a crash loses nothing."""

from __future__ import annotations

import csv
import json
import math
import os
import random
import signal
import tempfile
import threading
from collections.abc import Iterable
from contextlib import ExitStack, suppress
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from pathlib import Path

from harness.adapters.base import Adapter, Metrics, redact_secrets
from harness.answers import ExpectedAnswers
from harness.sqlfiles import QUERY_IDS, ROOT, Platform, Variant, query_sql, render

MEASURED_RUNS = 7
MAX_CONSECUTIVE_FAILURES = 3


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
    server_ms: float | None
    compile_ms: float | None
    from_cache: bool | None
    bytes_scanned: int | None
    files_read: int | None
    files_skipped: int | None
    bytes_spilled: int | None
    metered_units: float | None


def utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def schedule(
    variants: Iterable[Variant], measured: int, seed: int, only: Iterable[str] = QUERY_IDS
) -> list[tuple[str, int, str, str]]:
    """(phase, round, variant, query): one warm-up round, then `measured` rounds, each in its own random order.

    Before and after run in the same rounds, so slow drift in the service affects both equally.
    """
    wanted = set(only)
    cells = [(v.name, q) for v in variants for q in QUERY_IDS if q in wanted and q not in v.skip]
    rng = random.Random(seed)
    plan = []
    for number in range(measured + 1):
        order = cells[:]
        rng.shuffle(order)
        plan += [("measured" if number else "warmup", number, *cell) for cell in order]
    return plan


def _write_json_atomic(path: Path, data: dict) -> None:
    """Write JSON via a sibling temp file with fsync + os.replace so crashes never corrupt it."""
    tmp_name = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            dir=path.parent,
            prefix=f"{path.stem}.",
            suffix=".partial",
            delete=False,
        ) as tmp:
            tmp_name = tmp.name
            tmp.write(json.dumps(data, indent=2) + "\n")
            tmp.flush()
            os.fsync(tmp.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        if tmp_name:
            Path(tmp_name).unlink(missing_ok=True)
        raise


def _sync_file(file) -> None:
    file.flush()
    with suppress(OSError):
        os.fsync(file.fileno())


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
            _sync_file(self._file)
            self._file.close()

    def __enter__(self) -> CsvLog:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


def _exec(adapter: Adapter, sql: str, tag: str = "", timeout_s: int | None = None):
    if timeout_s is None:
        return adapter.execute(sql, tag)
    return adapter.execute(sql, tag, timeout_s=timeout_s)


def timed_run(
    adapter: Adapter,
    platform: str,
    variant: Variant,
    query_id: str,
    run_id: str,
    answers: ExpectedAnswers,
    *,
    timeout_s: int | None = None,
    captured: dict | None = None,
) -> tuple[str, float, int, str | None]:
    """Run one query, and return its statement id, client time, row count and answer difference."""
    folder = ROOT / "queries" / platform
    sql = query_sql(platform, query_id, variant.schema, variant.name)
    if query_id != "M1":
        result = _exec(adapter, sql, run_id, timeout_s)
        if captured is not None:
            captured.update(statement_id=result.statement_id, client_ms=result.client_ms, row_count=len(result.rows))
        return (
            result.statement_id,
            result.client_ms,
            len(result.rows),
            answers.check(query_id, result.columns, result.rows),
        )
    for statement in render(folder / "M1.setup.sql", schema=variant.schema, platform=platform):
        _exec(adapter, statement, "", timeout_s)
    result = _exec(adapter, sql, run_id, timeout_s)
    if captured is not None:
        captured.update(statement_id=result.statement_id, client_ms=result.client_ms, row_count=0)
    check = _exec(adapter, query_sql(platform, "M1.verify", variant.schema), "", timeout_s)
    return result.statement_id, result.client_ms, 0, answers.check("M1", check.columns, check.rows)


def run_session(
    adapter: Adapter,
    platform: Platform,
    variants: list[Variant],
    orders: int,
    answers: ExpectedAnswers,
    out: Path,
    context: dict,
    measured: int = MEASURED_RUNS,
    seed: int | None = None,
    only: Iterable[str] = QUERY_IDS,
    *,
    timeout_s: int | None = None,
    resume_from: Path | None = None,
) -> Path:
    """Measure, and return the path of the session's context file."""
    if platform.name != "duckdb" and os.environ.get("CI"):
        raise RuntimeError("cloud benchmarks never run in CI")
    if not adapter.result_cache_is_off():
        raise RuntimeError("the platform reports that its result cache is on; the timings would be meaningless")

    completed: set[tuple[int, str, str]] = set()
    next_number = 1
    if resume_from is not None:
        ctx_data = json.loads(resume_from.read_text("utf-8"))
        if ctx_data["platform"] != platform.name:
            raise ValueError(f"cannot resume {ctx_data['platform']} session on {platform.name}")
        if ctx_data["orders"] != orders:
            raise ValueError(f"cannot resume {ctx_data['orders']:,}-order session with {orders:,} orders")
        if ctx_data["measured_runs"] != measured:
            raise ValueError(f"cannot resume {ctx_data['measured_runs']}-run session with {measured} runs")
        if set(ctx_data["variants"]) != {v.name for v in variants}:
            raise ValueError("cannot resume session with different variants")
        session = ctx_data["session"]
        seed = ctx_data["order_seed"]
        out = resume_from.parent
        context_path = resume_from
        runs_path = out / f"{session}.runs.csv"
        if runs_path.exists():
            existing = read_csv(runs_path)
            completed = {(int(r["round"]), r["variant"], r["query_id"]) for r in existing}
            next_number = len(existing) + 1
        ctx_data["status"] = "running"
    else:
        started = datetime.now(UTC)
        session = f"{platform.name}-{started:%Y%m%dT%H%M%SZ}"
        seed = started.microsecond if seed is None else seed
        out.mkdir(parents=True, exist_ok=True)
        context_path = out / f"{session}.context.json"
        runs_path = out / f"{session}.runs.csv"
        ctx_data = {
            "session": session,
            "platform": platform.name,
            "started_at": started.isoformat(timespec="seconds"),
            "orders": orders,
            "measured_runs": measured,
            "order_seed": seed,
            "baseline": platform.baseline,
            "tuned": platform.tuned,
            "variants": {v.name: v.compare_to for v in variants},
            "queries": [q for q in QUERY_IDS if q in set(only)],
            "status": "running",
            **adapter.context(),
            **context,
        }

    plan = schedule(variants, measured, seed, only)
    by_name = {v.name: v for v in variants}
    mode = "a" if resume_from is not None and runs_path.exists() else "x"
    active_statement_id: list[str | None] = [None]
    previous_handlers: dict[int, object] = {}

    def _cancel_active() -> None:
        sid = active_statement_id[0]
        active_statement_id[0] = None
        if sid is not None and hasattr(adapter, "cancel"):
            with suppress(Exception):
                adapter.cancel(sid)

    def _on_signal(signum: int, _frame: object) -> None:
        _cancel_active()
        raise KeyboardInterrupt(f"interrupted by signal {signum}")

    if threading.current_thread() is threading.main_thread():
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, _on_signal)

    status = "failed"
    failures = 0
    try:
        with ExitStack() as stack:
            log = stack.enter_context(CsvLog(runs_path, Run, mode=mode))
            metrics_path = out / f"{session}.metrics.csv"
            metrics_mode = "a" if resume_from is not None and metrics_path.exists() else "x"
            local = (
                stack.enter_context(CsvLog(metrics_path, Metric, mode=metrics_mode))
                if platform.name == "duckdb"
                else None
            )
            _write_json_atomic(context_path, ctx_data)
            number = next_number - 1
            for phase, round_number, variant_name, query_id in plan:
                if (round_number, variant_name, query_id) in completed:
                    continue
                number += 1
                run_id = f"{session}-{number:04d}"
                active_statement_id[0] = run_id
                began = utc_now()
                captured: dict = {}
                statement_id, client_ms, row_count, detail = "", None, None, ""
                try:
                    statement_id, client_ms, row_count, wrong = timed_run(
                        adapter,
                        platform.name,
                        by_name[variant_name],
                        query_id,
                        run_id,
                        answers,
                        timeout_s=timeout_s,
                        captured=captured,
                    )
                    answer, detail = ("wrong", wrong) if wrong else ("ok", "")
                    failures = 0
                except FileNotFoundError:
                    raise
                except KeyboardInterrupt:
                    _cancel_active()
                    raise
                except Exception as error:
                    statement_id = captured.get("statement_id", "")
                    client_ms = captured.get("client_ms")
                    row_count = captured.get("row_count")
                    answer, detail = "error", redact_secrets(" ".join(str(error).split()))[:300]
                    failures += 1
                finally:
                    active_statement_id[0] = None
                log.write(
                    Run(
                        run_id,
                        variant_name,
                        query_id,
                        phase,
                        round_number,
                        began,
                        statement_id,
                        None if client_ms is None else round(client_ms, 3),
                        row_count,
                        answer,
                        detail,
                    )
                )
                if local and client_ms is not None:  # in-process, so client time is engine time
                    local.write(Metric(run_id, round(client_ms, 3), None, False, None, None, None, None, None))
                shown = "failed" if client_ms is None else f"{client_ms / 1000:8.2f} s"
                print(
                    f"[{number:>3}/{len(plan)}] {phase:<8} {variant_name:<12} {query_id} {shown} {answer} {detail}",
                    flush=True,
                )
                if failures >= MAX_CONSECUTIVE_FAILURES:
                    raise RuntimeError(f"stopped after {failures} failures in a row; the last was: {detail}")
        status = "ok"
    except KeyboardInterrupt:
        status = "interrupted"
        raise
    finally:
        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)
        if context_path.exists():
            ctx_data["status"] = status
            ctx_data["completed_at"] = utc_now()
            _write_json_atomic(context_path, ctx_data)
    return context_path


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


def _parse_metric_value(name: str, raw: str):
    if raw == "":
        return None
    if name == "from_cache":
        if raw == "True":
            return True
        if raw == "False":
            return False
        raise ValueError(f"invalid from_cache value {raw!r}")
    if name in {"bytes_scanned", "files_read", "files_skipped", "bytes_spilled"}:
        return int(float(raw))
    return float(raw)


def _validate_metric(row: Metric) -> None:
    for name in (
        "server_ms",
        "compile_ms",
        "bytes_scanned",
        "files_read",
        "files_skipped",
        "bytes_spilled",
        "metered_units",
    ):
        value = getattr(row, name)
        if value is not None and (not math.isfinite(value) or value < 0):
            raise ValueError(f"{row.run_id}: invalid {name} value {value!r}")


def _merge_metric(new_row: Metric, old_row: dict[str, str] | None) -> Metric:
    if old_row is None:
        return new_row
    merged = {}
    for f in fields(Metric):
        if f.name == "run_id":
            merged[f.name] = new_row.run_id
            continue
        value = getattr(new_row, f.name)
        if value is None and old_row.get(f.name, "") != "":
            value = _parse_metric_value(f.name, old_row[f.name])
        merged[f.name] = value
    return Metric(**merged)


def collect(adapter: Adapter, context_path: Path) -> tuple[int, int, int]:
    """Write the metrics file from the platform's history. Returns statements, found timings, found costs.

    History lags behind the run, so this may be repeated: it refuses to replace a file with less data
    and merges per `run_id` so existing fields are preserved when history omits them.
    """
    context = json.loads(context_path.read_text("utf-8"))
    stem = context_path.name.removesuffix(".context.json")
    all_runs = read_csv(context_path.with_name(f"{stem}.runs.csv"))
    runs = [r for r in all_runs if r["statement_id"]]
    skipped = len(all_runs) - len(runs)
    if skipped:
        print(f"  skipped {skipped} run(s) without a statement_id", flush=True)
    if not runs:
        return 0, 0, 0
    found = adapter.metrics([r["statement_id"] for r in runs], context["started_at"])

    rows = [Metric(run["run_id"], **asdict(found.get(run["statement_id"], Metrics()))) for run in runs]
    timed = sum(row.server_ms is not None for row in rows)
    metered = sum(row.metered_units is not None for row in rows)
    path = context_path.with_name(f"{stem}.metrics.csv")
    old_by_id: dict[str, dict[str, str]] = {}
    if path.exists():
        old = read_csv(path)
        had = sum(bool(r["server_ms"]) for r in old), sum(bool(r["metered_units"]) for r in old)
        if timed < had[0] or metered < had[1]:
            raise RuntimeError(f"history now returns less than {path.name} already holds; the file was kept")
        old_by_id = {r["run_id"]: r for r in old}
    merged_rows = [_merge_metric(row, old_by_id.get(row.run_id)) for row in rows]
    for row in merged_rows:
        _validate_metric(row)
    timed = sum(row.server_ms is not None for row in merged_rows)
    metered = sum(row.metered_units is not None for row in merged_rows)

    tmp_name = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="",
            dir=path.parent,
            prefix=f"{path.stem}.",
            suffix=".partial",
            delete=False,
        ) as tmp:
            tmp_name = tmp.name
            writer = csv.DictWriter(tmp, [f.name for f in fields(Metric)], lineterminator="\n")
            writer.writeheader()
            for row in merged_rows:
                writer.writerow(asdict(row))
            _sync_file(tmp)
        os.replace(tmp_name, path)
    except BaseException:
        if tmp_name:
            Path(tmp_name).unlink(missing_ok=True)
        raise
    return len(merged_rows), timed, metered
