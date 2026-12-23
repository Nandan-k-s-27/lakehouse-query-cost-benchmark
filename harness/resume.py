"""Decides whether an unfinished session can be continued, and what is left to run."""

from __future__ import annotations

import csv
import io
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass, fields
from pathlib import Path

from harness.config import PUBLIC_KEYS
from harness.records import CONTEXT_SUFFIX, Metric, Run, metrics_path, read_json, runs_path, utc_now
from harness.sqlfiles import QUERY_IDS, Platform, Variant, queries_hash

type Step = tuple[str, int, str, str]  # phase, round, variant, query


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
        context = read_json(path)
    except ValueError:
        context = None
    if not isinstance(context, dict) or "session" not in context:
        raise ResumeError(f"{path} is not a session's context.json")
    session = context["session"]
    if path.name != session + CONTEXT_SUFFIX:  # the name also decides where the other files are written
        raise ResumeError(f"{path.name} names another session inside: {session!r}")
    if context.get("kind") == "build":
        raise ResumeError(f"{session} is a build, which cannot be resumed; run `bench load` again")
    runs, metrics = runs_path(path), metrics_path(path)
    if not runs.exists():
        raise ResumeError(f"{runs.name} is missing")
    return StoredSession(
        path,
        context,
        _read_log_to_extend(runs, Run, session),
        _read_log_to_extend(metrics, Metric, session) if metrics.exists() else [],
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


def local_metric(run_id: str, client_ms: float) -> Metric:
    """DuckDB runs in this process, so client time is engine time."""
    return Metric(run_id, server_ms=round(client_ms, 3), from_cache=False)


def metrics_to_backfill(stored: StoredSession) -> list[Metric]:
    """DuckDB writes a run row and then a metric row; an interrupt in between leaves only the first."""
    if stored.context["platform"] != "duckdb":
        return []
    present = {row["run_id"] for row in stored.metrics}
    return [
        local_metric(row["run_id"], float(row["client_ms"]))
        for row in stored.runs
        if row["client_ms"] and row["run_id"] not in present
    ]


def steps_to_resume(stored: StoredSession, settings: dict, config_context: dict, plan: list[Step]) -> list[Step]:
    """Check everything that needs no connection, and return what is left to run."""
    public = [key for key in PUBLIC_KEYS if key in config_context or key in stored.context]
    check_same(stored.context, settings | {key: config_context.get(key) for key in public})
    steps = remaining_steps(plan, stored.runs)
    if not steps and not metrics_to_backfill(stored):
        raise ResumeError(f"nothing is pending in {stored.context['session']}")
    return steps


def announce_resume(stored: StoredSession, steps: list[Step]) -> None:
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


def resumed_context(stored: StoredSession, steps: list[Step], note: str | None) -> tuple[dict, str, int]:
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
