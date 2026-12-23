"""Runs the queries and writes one CSV row per run, flushed as it goes so that a crash loses nothing."""

from __future__ import annotations

import os
import random
import signal
import threading
from collections.abc import Iterable
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path

from harness.adapters.base import Adapter
from harness.answers import ExpectedAnswers
from harness.records import CsvLog, Metric, Run, metrics_path, runs_path, utc_now, write_json
from harness.resume import (
    Step,
    announce_resume,
    check_same,
    load_resume,
    local_metric,
    metrics_to_backfill,
    resumed_context,
    session_settings,
    settle,
    steps_to_resume,
)
from harness.sqlfiles import QUERY_IDS, ROOT, Platform, Variant, query_sql, render

MEASURED_RUNS = 7
MAX_CONSECUTIVE_FAILURES = 3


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


class SessionStopped(RuntimeError):
    """Too many failures in a row. The runs so far are saved."""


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
    began, result = utc_now(), None
    try:
        sql = query_sql(platform, query_id, variant.schema, variant.name)
        if query_id == "M1":
            for statement in render(ROOT / "queries" / platform / "M1.setup.sql", schema=variant.schema):
                adapter.execute(statement, timeout_s=timeout_s)
        result = adapter.execute(sql, run_id, timeout_s=timeout_s)
        returned = result
        if query_id == "M1":  # the merge returns nothing to compare, so ask for the state of the table
            returned = adapter.execute(query_sql(platform, "M1.verify", variant.schema), timeout_s=timeout_s)
        wrong = answers.check(query_id, returned.columns, returned.rows)
        answer, detail = ("wrong", wrong) if wrong else ("ok", "")
    except Exception as error:
        if interrupts.received:
            raise KeyboardInterrupt("interrupted by a signal") from error
        if isinstance(error, FileNotFoundError):
            raise
        answer, detail = "error", adapter.describe(error)
    row_count = None
    if result:
        row_count = 0 if query_id == "M1" else len(result.rows)
    return Run(
        run_id=run_id,
        variant=variant.name,
        query_id=query_id,
        phase=phase,
        round=round_number,
        started_at=began,
        statement_id=result.statement_id if result else "",
        client_ms=round(result.client_ms, 3) if result else None,
        row_count=row_count,
        answer=answer,
        detail=detail,
    )


def _print_run(run: Run, position: str) -> None:
    shown = "failed" if run.client_ms is None else f"{run.client_ms / 1000:8.2f} s"
    print(f"{position} {run.phase:<8} {run.variant:<12} {run.query_id} {shown} {run.answer} {run.detail}", flush=True)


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
        announce_resume(stored, steps)
        session_context, id_prefix, number = resumed_context(stored, steps, context.get("note"))
        context_path, backfill = stored.path, metrics_to_backfill(stored)
        finished = {
            (r["phase"], int(r["round"]), r["variant"], r["query_id"]) for r in stored.runs if r["answer"] == "ok"
        }
    else:
        steps, number, backfill, finished = plan, 1, [], set()
        id_prefix = f"{platform.name}-{started:%Y%m%dT%H%M%SZ}"
        session_context = {
            "session": id_prefix,
            "platform": platform.name,
            "started_at": started.isoformat(timespec="seconds"),
            **settings,
            "status": "running",
            **adapter.context(),
            **context,
        }
        out.mkdir(parents=True, exist_ok=True)
        context_path = out / f"{id_prefix}.context.json"

    by_name = {v.name: v for v in variants}
    status, failures = "failed", 0
    log_is_ours = False
    try:
        with _Interrupts() as interrupts, ExitStack() as stack:
            log = stack.enter_context(CsvLog(runs_path(context_path), Run, mode="a" if stored else "x"))
            log_is_ours = True  # until here the context file may belong to another process
            write_json(context_path, session_context)
            local = None
            if platform.name == "duckdb":
                path = metrics_path(context_path)
                local = stack.enter_context(CsvLog(path, Metric, mode="a" if stored and path.exists() else "x"))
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
                    local.write(local_metric(run_id, run.client_ms))
                _print_run(run, f"[{position:>3}/{len(steps)}]")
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
            write_json(context_path, session_context | {"status": status, "completed_at": utc_now()})
    return context_path
