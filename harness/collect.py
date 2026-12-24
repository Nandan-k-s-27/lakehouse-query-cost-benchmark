"""Reads the server-side timings and costs of a session from the platform's own history."""

from __future__ import annotations

import csv
import math
from dataclasses import asdict, fields, replace
from pathlib import Path

from harness.adapters.base import Adapter, Metrics
from harness.records import Metric, atomic_open, metrics_path, read_csv, read_json, runs_path, write_json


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
    for name, value in asdict(row).items():
        if name in ("run_id", "from_cache") or value is None:
            continue
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"{row.run_id}: invalid {name} value {value!r}")


def _merge_metric(new: Metric, old: dict[str, str] | None) -> Metric:
    """What the platform reports now, and the saved value of everything it left out."""
    if old is None:
        return new
    kept = {
        f.name: _parse_metric_value(f.name, old[f.name])
        for f in fields(Metric)
        if getattr(new, f.name) is None and old.get(f.name)
    }
    return replace(new, **kept)


def collect(adapter: Adapter, context_path: Path) -> tuple[int, int, int]:
    """Write the metrics file from the platform's history. Returns statements, found timings, found costs.

    History lags behind the run and later expires, so this may be repeated: values are merged per `run_id`, and
    what the file already holds is kept when history omits it. The exception is a cost that the adapter now knows
    to be wrong: it is removed.
    """
    context = read_json(context_path)
    all_runs = read_csv(runs_path(context_path))
    runs = [r for r in all_runs if r["statement_id"]]
    skipped = len(all_runs) - len(runs)
    if skipped:
        print(f"  skipped {skipped} run(s) without a statement_id", flush=True)
    if not runs:
        return 0, 0, 0
    found = adapter.metrics([r["statement_id"] for r in runs], context["started_at"])

    rows = [Metric(run["run_id"], **asdict(found.get(run["statement_id"], Metrics()))) for run in runs]
    path = metrics_path(context_path)
    old_by_id: dict[str, dict[str, str]] = {}
    if path.exists():
        old = read_csv(path)
        damaged = [r["run_id"] for r in old if None in r or None in r.values()]  # too many or too few columns
        if damaged:
            raise RuntimeError(f"{path.name} has a damaged row, {damaged[0]}; the file was kept")
        old_by_id = {r["run_id"]: r for r in old}
        # Merging keeps every value of a run that is still in the log, so only a run missing from it can be lost.
        measured = {run_id for run_id, r in old_by_id.items() if r["server_ms"] or r["metered_units"]}
        lost = measured - {row.run_id for row in rows}
        if lost:
            raise RuntimeError(
                f"{path.name} holds {len(lost)} run(s) that the log no longer has, such as {min(lost)}; "
                "the file was kept"
            )
    merged_rows = [_merge_metric(row, old_by_id.get(row.run_id)) for row in rows]
    if adapter.metering_rejection_is_final and not context.get("metering_rejected"):
        # Remembered, because the statement that proves it leaves the platform's history before later ones do.
        write_json(context_path, context | {"metering_rejected": True})
    if adapter.metering_rejected or context.get("metering_rejected"):
        merged_rows = [replace(row, metered_units=None) for row in merged_rows]
    for row in merged_rows:
        _validate_metric(row)
    timed = sum(row.server_ms is not None for row in merged_rows)
    metered = sum(row.metered_units is not None for row in merged_rows)

    with atomic_open(path) as file:
        writer = csv.DictWriter(file, [f.name for f in fields(Metric)], lineterminator="\n")
        writer.writeheader()
        writer.writerows(asdict(row) for row in merged_rows)
    return len(merged_rows), timed, metered
