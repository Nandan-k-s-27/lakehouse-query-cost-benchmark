"""Runs the queries and writes one CSV row per run, flushed as it goes so that a crash loses nothing."""

from __future__ import annotations

import csv
import io
import json
import math
import os
import random
import re
import signal
import tempfile
import threading
from collections.abc import Iterable
from contextlib import ExitStack, suppress
from dataclasses import asdict, dataclass, fields, replace
from datetime import UTC, datetime
from pathlib import Path

from harness.adapters.base import Adapter, Metrics
from harness.answers import ExpectedAnswers
from harness.config import PUBLIC_KEYS
from harness.sqlfiles import QUERY_IDS, ROOT, Platform, Variant, queries_hash, query_sql, render

MEASURED_RUNS = 7
MAX_CONSECUTIVE_FAILURES = 3

type Step = tuple[str, int, str, str]  # phase, round, variant, query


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


def schedule(variants: Iterable[Variant], measured: int, seed: int, only: Iterable[str] = QUERY_IDS) -> list[Step]:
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


class SessionStopped(RuntimeError):
    """Too many failures in a row. The runs so far are saved."""


class ResumeError(ValueError):
    """The stored session cannot be continued as asked. The message is written for the user."""


@dataclass(frozen=True)
class StoredSession:
    """What the files of an unfinished session say."""

    path: Path
    context: dict
    runs: list[dict[str, str]]
    metrics: list[dict[str, str]]


def _read_log_to_extend(path: Path, row_type: type, session: str) -> list[dict[str, str]]:
    """Refuse a log that a crash or an edit has damaged, because new rows would hide the damage."""
    text = path.read_text("utf-8", newline="")
    if not text.endswith("\n"):
        raise ResumeError(f"{path.name} has no final newline, so its last row may be cut short")
    names = [f.name for f in fields(row_type)]
    header, *rows = csv.reader(io.StringIO(text, newline=""))
    if header != names or any(len(row) != len(names) for row in rows):
        raise ResumeError(f"{path.name} has a row with the wrong number of columns")
    ids = [row[0] for row in rows]
    foreign = [i for i in ids if not re.fullmatch(rf"{re.escape(session)}(-r\d+)?-\d{{4,}}", i)]
    if foreign:
        raise ResumeError(f"{path.name} holds run {foreign[0]!r}, which is not from this session")
    if len(set(ids)) != len(ids):
        raise ResumeError(f"{path.name} holds the same run_id twice")
    return [dict(zip(names, row, strict=True)) for row in rows]


def load_resume(path: Path) -> StoredSession:
    """Read an unfinished session. Needs no connection, so a mistake costs nothing."""
    if not path.is_file():
        raise ResumeError(f"{path} is not a file")
    try:
        context = json.loads(path.read_text("utf-8"))
    except ValueError:
        context = None
    if not isinstance(context, dict) or "session" not in context:
        raise ResumeError(f"{path} is not a session's context.json")
    session = context["session"]
    if path.name != f"{session}.context.json":  # the name also decides where the other files are written
        raise ResumeError(f"{path.name} names another session inside: {session!r}")
    if context.get("kind") == "build":
        raise ResumeError(f"{session} is a build, which cannot be resumed; run `bench load` again")
    runs_path, metrics_path = (path.with_name(f"{session}.{kind}.csv") for kind in ("runs", "metrics"))
    if not runs_path.exists():
        raise ResumeError(f"{runs_path.name} is missing")
    return StoredSession(
        path,
        context,
        _read_log_to_extend(runs_path, Run, session),
        _read_log_to_extend(metrics_path, Metric, session) if metrics_path.exists() else [],
    )


def _require_recorded(stored: dict, keys: Iterable[str]) -> None:
    missing = [key for key in keys if key not in stored]
    if missing:
        raise ResumeError(f"the session does not record {', '.join(missing)}, so nobody can tell if it is the same now")


def settle(stored: dict | None, key: str, given, default):
    """An option's value: a resumed session keeps its own, and an option that is given must be equal to it."""
    if stored is None:
        return default if given is None else given
    _require_recorded(stored, [key])
    if given is not None and given != stored[key]:
        raise ResumeError(f"the session was started with {key} {stored[key]}, not {given}")
    return stored[key]


def check_same(stored: dict, current: dict) -> None:
    """Runs belong to one session only when everything that can change a time or a cost is the same."""
    current = json.loads(json.dumps(current))
    _require_recorded(stored, current)
    changed = [
        f"{key} was {stored[key]!r} and is now {value!r}" for key, value in current.items() if stored[key] != value
    ]
    if changed:
        raise ResumeError("the session cannot be resumed: " + "; ".join(changed))


def session_settings(
    platform: Platform,
    variants: list[Variant],
    orders: int,
    measured: int,
    seed: int,
    only: Iterable[str],
    timeout_s: int | None,
) -> dict:
    """The part of a session's context that is known before connecting."""
    wanted = set(only)
    queries = [q for q in QUERY_IDS if q in wanted]
    return {
        "platform": platform.name,
        "orders": orders,
        "measured_runs": measured,
        "order_seed": seed,
        "baseline": platform.baseline,
        "tuned": platform.tuned,
        "variants": {v.name: v.compare_to for v in variants},
        "queries": queries,
        "queries_sha256": queries_hash(platform.name, variants, queries),
        "timeout_s": timeout_s,
    }


def remaining_steps(plan: list[Step], runs: list[dict[str, str]]) -> list[Step]:
    """The runs without a row, after a new warm-up of every cell that still has measured runs to do.

    A failed run has a row and is never repeated: trying again until it works would hide timeouts.
    """
    done = {(r["phase"], r["round"], r["variant"], r["query_id"]) for r in runs}
    known = {(phase, str(number), variant, query) for phase, number, variant, query in plan}
    if done - known:
        raise ResumeError(f"the log holds a run that is not in the plan: {' '.join(min(done - known))}")
    pending = [step for step in plan if (step[0], str(step[1]), *step[2:]) not in done]
    cold = {step[2:] for step in pending if step[0] == "measured"}
    warmups = [step for step in plan if step[0] == "warmup" and (step in pending or step[2:] in cold)]
    return warmups + [step for step in pending if step[0] == "measured"]


def _local_metric(run_id: str, client_ms: float) -> Metric:
    """DuckDB runs in this process, so client time is engine time."""
    return Metric(run_id, round(client_ms, 3), None, False, None, None, None, None, None)


def _metrics_to_backfill(stored: StoredSession) -> list[Metric]:
    """DuckDB writes a run row and then a metric row; an interrupt in between leaves only the first."""
    if stored.context["platform"] != "duckdb":
        return []
    present = {row["run_id"] for row in stored.metrics}
    return [
        _local_metric(row["run_id"], float(row["client_ms"]))
        for row in stored.runs
        if row["client_ms"] and row["run_id"] not in present
    ]


def steps_to_resume(stored: StoredSession, settings: dict, config_context: dict, plan: list[Step]) -> list[Step]:
    """Check everything that needs no connection, and return what is left to run."""
    public = [key for key in PUBLIC_KEYS if key in config_context or key in stored.context]
    check_same(stored.context, settings | {key: config_context.get(key) for key in public})
    steps = remaining_steps(plan, stored.runs)
    if not steps and not _metrics_to_backfill(stored):
        raise ResumeError(f"nothing is pending in {stored.context['session']}")
    return steps


def _announce_resume(stored: StoredSession, steps: list[Step]) -> None:
    warmed = {(r["variant"], r["query_id"]) for r in stored.runs if r["phase"] == "warmup"}
    extra = sum(phase == "warmup" and (variant, query) in warmed for phase, _, variant, query in steps)
    print(f"resuming {stored.context['session']}: {len(steps)} runs, {extra} of them extra warm-ups", flush=True)
    failed = {
        f"{r['variant']} {r['query_id']} ({r['answer']})"
        for r in stored.runs
        if r["answer"] == "wrong" or (r["phase"] == "measured" and r["answer"] != "ok")
    }
    if failed:
        print(f"these cells stay failed, because no run is repeated: {', '.join(sorted(failed))}", flush=True)


def _resumed_context(stored: StoredSession, steps: list[Step], note: str | None) -> tuple[dict, str, int]:
    """The context to write, the prefix of the new run ids and the first new number."""
    context = stored.context | {"status": "running"}
    if note:
        context["note"] = f"{context['note']}; {note}" if context.get("note") else note
    resumes = context.get("resumes", [])
    prefix = f"{context['session']}-r{len(resumes) + 1}"
    number = 1 + max((int(r["run_id"].rpartition("-")[2]) for r in stored.runs), default=0)
    if steps:
        warmups = sum(step[0] == "warmup" for step in steps)
        entry = {"resumed_at": utc_now(), "first_run_id": f"{prefix}-{number:04d}", "warmups": warmups}
        context["resumes"] = [*resumes, entry]
    return context, prefix, number


class _Interrupts:
    """Turns SIGINT and SIGTERM into KeyboardInterrupt, and remembers it in case a driver replaces the exception."""

    def __init__(self) -> None:
        self.received = False
        self._previous: dict[int, object] = {}

    def _on_signal(self, signum: int, _frame: object) -> None:
        self.received = True
        raise KeyboardInterrupt(f"interrupted by signal {signum}")

    def __enter__(self) -> _Interrupts:
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGINT, signal.SIGTERM):
                self._previous[sig] = signal.signal(sig, self._on_signal)
        return self

    def __exit__(self, *_: object) -> None:
        for sig, handler in self._previous.items():
            signal.signal(sig, handler)


def _measure(
    adapter: Adapter,
    platform: str,
    variant: Variant,
    step: Step,
    run_id: str,
    answers: ExpectedAnswers,
    timeout_s: int | None,
    interrupts: _Interrupts,
) -> Run:
    """Do one run. A failure becomes a row; only an interrupt or a missing expected answer goes further."""
    phase, round_number, _, query_id = step
    began = utc_now()
    captured: dict = {}
    try:
        wrong = timed_run(
            adapter, platform, variant, query_id, run_id, answers, timeout_s=timeout_s, captured=captured
        )[3]
        answer, detail = ("wrong", wrong) if wrong else ("ok", "")
    except Exception as error:
        if interrupts.received:
            raise KeyboardInterrupt("interrupted by a signal") from error
        if isinstance(error, FileNotFoundError):
            raise
        answer, detail = "error", adapter.redact(" ".join(str(error).split()))[:300]
    client_ms = captured.get("client_ms")
    return Run(
        run_id,
        variant.name,
        query_id,
        phase,
        round_number,
        began,
        captured.get("statement_id", ""),
        None if client_ms is None else round(client_ms, 3),
        captured.get("row_count"),
        answer,
        detail,
    )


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
    """Measure, and return the path of the session's context file.

    A resumed session writes next to `resume_from` and must be asked for exactly what it was started with.
    """
    if platform.name != "duckdb" and os.environ.get("CI"):
        raise RuntimeError("cloud benchmarks never run in CI")
    if not adapter.result_cache_is_off():
        raise RuntimeError("the platform reports that its result cache is on; the timings would be meaningless")

    stored = load_resume(resume_from) if resume_from is not None else None
    started = datetime.now(UTC)
    seed = settle(stored.context if stored else None, "order_seed", seed, started.microsecond)
    plan = schedule(variants, measured, seed, only)
    settings = session_settings(platform, variants, orders, measured, seed, only, timeout_s)
    if stored:
        steps = steps_to_resume(stored, settings, context, plan)
        check_same(stored.context, adapter.context())
        _announce_resume(stored, steps)
        ctx_data, id_prefix, number = _resumed_context(stored, steps, context.get("note"))
        session, out = ctx_data["session"], stored.path.parent
        backfill = _metrics_to_backfill(stored)
        finished = {
            (r["phase"], int(r["round"]), r["variant"], r["query_id"]) for r in stored.runs if r["answer"] == "ok"
        }
    else:
        steps, number, backfill, finished = plan, 1, [], set()
        session = id_prefix = f"{platform.name}-{started:%Y%m%dT%H%M%SZ}"
        ctx_data = {
            "session": session,
            "platform": platform.name,
            "started_at": started.isoformat(timespec="seconds"),
            **settings,
            "status": "running",
            **adapter.context(),
            **context,
        }
        out.mkdir(parents=True, exist_ok=True)

    context_path, runs_path, metrics_path = (
        out / f"{session}.{suffix}" for suffix in ("context.json", "runs.csv", "metrics.csv")
    )
    by_name = {v.name: v for v in variants}
    status, failures = "failed", 0
    log_is_ours = False
    try:
        with _Interrupts() as interrupts, ExitStack() as stack:
            log = stack.enter_context(CsvLog(runs_path, Run, mode="a" if stored else "x"))
            log_is_ours = True  # until here the context file may belong to another process
            _write_json_atomic(context_path, ctx_data)
            local = None
            if platform.name == "duckdb":
                local = stack.enter_context(
                    CsvLog(metrics_path, Metric, mode="a" if stored and metrics_path.exists() else "x")
                )
                for metric in backfill:
                    local.write(metric)
            for position, step in enumerate(steps, start=1):
                if interrupts.received:  # a driver swallowed the interrupt completely
                    raise KeyboardInterrupt("interrupted by a signal")
                run_id = f"{id_prefix}-{number:04d}"
                number += 1
                run = _measure(adapter, platform.name, by_name[step[2]], step, run_id, answers, timeout_s, interrupts)
                log.write(run)
                if local and run.client_ms is not None:
                    local.write(_local_metric(run_id, run.client_ms))
                shown = "failed" if run.client_ms is None else f"{run.client_ms / 1000:8.2f} s"
                print(
                    f"[{position:>3}/{len(steps)}] {run.phase:<8} {run.variant:<12} {run.query_id} {shown} "
                    f"{run.answer} {run.detail}",
                    flush=True,
                )
                failures = failures + 1 if run.answer == "error" else 0
                if failures >= MAX_CONSECUTIVE_FAILURES:
                    raise SessionStopped(f"stopped after {failures} failures in a row; the last was: {run.detail}")
                if run.answer == "ok":
                    finished.add(step)
        status = "ok" if finished >= set(plan) else "incomplete"
    except KeyboardInterrupt:
        status = "interrupted"
        raise
    finally:
        if log_is_ours:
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

    History lags behind the run and later expires, so this may be repeated: values are merged per `run_id`, and
    what the file already holds is kept when history omits it. The exception is a cost that the adapter now knows
    to be wrong: it is removed.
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
    path = context_path.with_name(f"{stem}.metrics.csv")
    old_by_id: dict[str, dict[str, str]] = {}
    if path.exists():
        old_by_id = {r["run_id"]: r for r in read_csv(path)}
        # Merging keeps every value of a run that is still in the log, so only a run missing from it can be lost.
        measured = {run_id for run_id, r in old_by_id.items() if r["server_ms"] or r["metered_units"]}
        lost = measured - {row.run_id for row in rows}
        if lost:
            raise RuntimeError(
                f"{path.name} holds {len(lost)} run(s) that the log no longer has, such as {min(lost)}; "
                "the file was kept"
            )
    merged_rows = [_merge_metric(row, old_by_id.get(row.run_id)) for row in rows]
    if adapter.metering_rejected:
        merged_rows = [replace(row, metered_units=None) for row in merged_rows]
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
