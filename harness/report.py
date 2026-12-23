"""Builds results/summary.md from results/raw/ and nothing else. No number in it is typed by hand."""

from __future__ import annotations

import json
import math
import warnings
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

from harness.runner import MEASURED_RUNS, read_csv
from harness.sqlfiles import QUERY_IDS
from harness.stats import Spread, median_ratio_interval, spread, verdict

HEADLINE_ORDERS = 100_000_000
CLOUD = {"snowflake": "Snowflake", "databricks": "Databricks", "fabric": "Fabric"}
MISSING = "–"


@dataclass
class Cell:
    """The measured runs of one query on one physical design."""

    seconds: list[float] = field(default_factory=list)
    units: list[float] = field(default_factory=list)
    files_read: str = MISSING
    spilled: float | None = None
    problem: str | None = None
    times_by_round: dict[int, float] = field(default_factory=dict)

    @property
    def time(self) -> Spread | None:
        if self.problem or not self.seconds:
            return None
        if len(self.seconds) == 1:
            value = self.seconds[0]
            return Spread(value, value, value, 1)
        return spread(self.seconds)


@dataclass
class Session:
    context: dict
    cells: dict[tuple[str, str], Cell]  # (variant, query)

    @property
    def name(self) -> str:
        return self.context["session"]

    @property
    def platform(self) -> str:
        return self.context["platform"]

    def cell(self, variant: str, query: str) -> Cell:
        return self.cells.get((variant, query)) or Cell(problem=MISSING)

    def held_cost(self, cell: Cell) -> float | None:
        """USD for 1,000 back-to-back runs from mean run time on compute billed only while running."""
        rate, price = self.context.get("units_per_hour"), self.context.get("unit_price_usd")
        if cell.time is None or rate is None or price is None:
            return None
        return (sum(cell.seconds) / len(cell.seconds)) / 3600 * rate * price * 1000

    def metered_cost(self, cell: Cell) -> float | None:
        """USD for 1,000 runs from mean metered units per run."""
        price = self.context.get("unit_price_usd")
        if cell.time is None or price is None or len(cell.units) != len(cell.seconds):
            return None
        return (sum(cell.units) / len(cell.units)) * price * 1000


def _typical(rows: list[dict], name: str) -> float | None:
    values = [float(row[name]) for row in rows if row[name]]
    return spread(values).median if len(values) > 1 else None


def _cell(runs: list[dict], metrics: dict[str, dict], expected_runs: int) -> Cell:
    """A cell is published only when every measured run is present, correct, uncached and timed by the server."""
    if any(run["answer"] == "wrong" for run in runs):
        return Cell(problem="wrong answer")
    measured = [run for run in runs if run["phase"] == "measured"]
    if any(run["answer"] == "error" for run in measured):
        return Cell(problem="failed")
    if any(run["answer"] != "ok" for run in measured):  # such as a row cut short by a crash
        return Cell(problem="damaged row")
    if len(measured) != expected_runs:
        return Cell(problem="incomplete")
    rounds = [int(run["round"]) for run in measured]
    if len(rounds) != len(set(rounds)):
        return Cell(problem="duplicate round")
    rows = [metrics.get(run["run_id"]) for run in measured]
    if any(row is None or not row["server_ms"] for row in rows):
        return Cell(problem="not collected")
    if any(row["from_cache"] == "True" for row in rows):
        return Cell(problem="cached")
    if any(row["from_cache"] != "False" for row in rows):
        return Cell(problem="cache unknown")
    seconds = [float(row["server_ms"]) / 1000 for row in rows]
    if any(not math.isfinite(s) or s <= 0 for s in seconds):
        return Cell(problem="invalid timing")
    times_by_round = {int(run["round"]): sec for run, sec in zip(measured, seconds, strict=True)}
    cell = Cell(
        seconds, [float(row["metered_units"]) for row in rows if row["metered_units"]], times_by_round=times_by_round
    )
    paired_files = [
        (float(row["files_read"]), float(row["files_skipped"]))
        for row in rows
        if row["files_read"] and row["files_skipped"]
    ]
    if len(paired_files) > 1:
        read = spread([r for r, _ in paired_files]).median
        total = spread([r + s for r, s in paired_files]).median
        cell.files_read = f"{read:,.0f} of {total:,.0f}"
    cell.spilled = _typical(rows, "bytes_spilled")
    return cell


def _unique_by_run_id(rows: list[dict[str, str]], path: Path) -> dict[str, dict[str, str]]:
    indexed: dict[str, dict[str, str]] = {}
    for row in rows:
        run_id = row["run_id"]
        if run_id in indexed:
            raise ValueError(f"duplicate run_id {run_id!r} in {path.name}")
        indexed[run_id] = row
    return indexed


def load_sessions(raw: Path) -> list[Session]:
    """Benchmark sessions in name order, so the report does not depend on the file system."""
    sessions = []
    for path in sorted(raw.glob("*.context.json")):
        context = json.loads(path.read_text("utf-8"))
        if context.get("kind") == "build":
            continue
        stem = path.name.removesuffix(".context.json")
        runs_path = path.with_name(f"{stem}.runs.csv")
        if not runs_path.exists():
            warnings.warn(f"skipping orphan context file {path.name}: missing {runs_path.name}", stacklevel=2)
            continue
        metrics_path = path.with_name(f"{stem}.metrics.csv")
        metrics = _unique_by_run_id(read_csv(metrics_path), metrics_path) if metrics_path.exists() else {}
        runs = read_csv(runs_path)
        _unique_by_run_id(runs, runs_path)
        groups = defaultdict(list)
        for run in runs:
            groups[run["variant"], run["query_id"]].append(run)
        sessions.append(
            Session(context, {key: _cell(runs, metrics, context["measured_runs"]) for key, runs in groups.items()})
        )
    return sessions


def _is_headline_candidate(session: Session) -> bool:
    c = session.context
    return (
        session.platform in CLOUD
        and c["orders"] == HEADLINE_ORDERS
        and c["measured_runs"] >= MEASURED_RUNS
        and {c["baseline"], c["tuned"]} <= set(c["variants"])
    )


def _is_headline_complete(session: Session) -> bool:
    c = session.context
    designs = (c["baseline"], c["tuned"])
    if not all((d, q) in session.cells for d in designs for q in QUERY_IDS):
        return False
    return any(session.cell(d, q).time is not None for d in designs for q in QUERY_IDS)


def _is_fully_published(session: Session) -> bool:
    designs = (session.context["baseline"], session.context["tuned"])
    return all(session.cell(d, q).time is not None for d in designs for q in QUERY_IDS)


def headline(sessions: list[Session]) -> dict[str, Session]:
    """For each cloud platform, the newest full-size session with both designs, at least seven runs and every cell
    published. Without one, the newest complete session is shown with its problems.
    """
    chosen = {}
    candidates = sorted(filter(_is_headline_candidate, sessions), key=lambda s: s.context["started_at"])
    for good_enough in (_is_headline_complete, _is_fully_published):  # the stricter rule wins
        chosen |= {s.platform: s for s in candidates if good_enough(s)}
    return chosen


def _skipped_headline_sessions(sessions: list[Session], chosen: dict[str, Session]) -> list[Session]:
    """Newer 100M candidate sessions passed over by `headline()` because a cell of theirs is not published."""
    skipped = []
    for session in sorted(sessions, key=lambda s: s.context["started_at"]):
        selected = chosen.get(session.platform)
        if not _is_headline_candidate(session) or session is selected:
            continue
        if selected is None or session.context["started_at"] >= selected.context["started_at"]:
            skipped.append(session)
    return skipped


def _table(header: list[str], rows: list[list[str]]) -> list[str]:
    text = {"Query", "Design", "Change", "Finding", "Platform", "Date"}
    align = ["---" if name in text else "---:" for name in header]
    return ["| " + " | ".join(line) + " |" for line in (header, align, *rows)] + [""]


def _seconds(value: float) -> str:
    return f"{value:.3f}" if value < 1 else f"{value:.2f}" if value < 100 else f"{value:.0f}"


def _usd(value: float | None) -> str:
    return MISSING if value is None else f"{value:,.4f}" if value < 0.1 else f"{value:,.2f}"


def _headline_table(chosen: dict[str, Session], show) -> list[str]:
    header = ["Query"] + [f"{label} {side}" for label in CLOUD.values() for side in ("before", "after")]
    rows = []
    for query in QUERY_IDS:
        row = [query]
        for platform in CLOUD:
            session = chosen.get(platform)
            for side in ("baseline", "tuned"):
                row.append(show(session, session.cell(session.context[side], query)) if session else MISSING)
        rows.append(row)
    return _table(header, rows)


def _context_line(context: dict) -> str:
    keys = (
        "engine_version",
        "region",
        "edition",
        "compute",
        "warehouse_generation",
        "query_acceleration",
        "host",
        "note",
    )
    parts = [f"{key.replace('_', ' ')}: {context[key]}" for key in keys if context.get(key) not in (None, "")]
    if resumes := len(context.get("resumes", ())):
        parts.append(f"resumed {resumes} time{'s' if resumes > 1 else ''}")
    return f"{context['started_at'][:10]}; {context['orders']:,} orders; " + "; ".join(parts)


def _compare(before: Cell, after: Cell) -> tuple[float, float, float, bool]:
    """Compare two cells, pairing by benchmark round when round numbers align."""
    paired = (
        bool(before.times_by_round)
        and len(before.times_by_round) == len(before.seconds)
        and len(after.times_by_round) == len(after.seconds)
        and set(before.times_by_round) == set(after.times_by_round)
    )
    if paired:
        rounds = sorted(before.times_by_round)
        ratio, low, high = median_ratio_interval(
            [before.times_by_round[r] for r in rounds],
            [after.times_by_round[r] for r in rounds],
            paired=True,
        )
        return ratio, low, high, True
    ratio, low, high = median_ratio_interval(before.seconds, after.seconds, paired=False)
    return ratio, low, high, False


def _session_section(session: Session) -> list[str]:
    context = session.context
    lines = [f"### {session.name}", "", _context_line(context) + ".", ""]
    rows = []
    for query in QUERY_IDS:
        for variant in context["variants"]:
            if (variant, query) not in session.cells:
                continue
            cell = session.cell(variant, query)
            if cell.time is None:
                rows.append([query, variant, cell.problem, *[MISSING] * 5])
                continue
            spilled = MISSING if cell.spilled is None else f"{cell.spilled / 1e9:,.2f}"
            rows.append(
                [
                    query,
                    variant,
                    _seconds(cell.time.median),
                    f"{_seconds(cell.time.q1)} to {_seconds(cell.time.q3)}",
                    cell.files_read,
                    spilled,
                    _usd(session.held_cost(cell)),
                    _usd(session.metered_cost(cell)),
                ]
            )
    lines += _table(
        [
            "Query",
            "Design",
            "Median (s)",
            "Middle half of runs (s)",
            "Files read",
            "Spilled (GB)",
            "Held cost, USD per 1,000",
            "Metered cost, USD per 1,000",
        ],
        rows,
    )

    rows = []
    any_paired = False
    any_unpaired = False
    intervals = 0
    for variant, base in context["variants"].items():
        if base not in context["variants"]:
            continue
        for query in QUERY_IDS:
            before, after = session.cell(base, query), session.cell(variant, query)
            if before.time is None or after.time is None:
                continue
            if min(before.time.n, after.time.n) < MEASURED_RUNS:  # an interval from so few runs means nothing
                ratio = after.time.median / before.time.median
                rows.append([query, f"{base} → {variant}", f"{ratio:.2f}", MISSING, "too few runs"])
                continue
            intervals += 1
            ratio, low, high, is_paired = _compare(before, after)
            any_paired = any_paired or is_paired
            any_unpaired = any_unpaired or not is_paired
            rows.append([query, f"{base} → {variant}", f"{ratio:.2f}", f"{low:.2f} to {high:.2f}", verdict(low, high)])
    if rows:
        if any_paired and any_unpaired:
            note = " (round-paired where rounds align; unpaired fallback otherwise)"
        elif any_paired:
            note = " (round-paired bootstrap)"
        elif any_unpaired:
            note = " (unpaired bootstrap)"
        else:
            note = ""
        lines += [f"Time after ÷ time before, {context['measured_runs']} runs each{note}. Below 1 is faster.", ""]
        lines += _table(["Query", "Change", "Ratio", "95% bootstrap interval", "Finding"], rows)
        if intervals > 1:
            fwer = (1 - 0.95**intervals) * 100
            lines += [
                f"Note: 95% intervals are unadjusted across {intervals} comparisons "
                f"({fwer:.1f}% family-wise false-positive rate under a global null).",
                "",
            ]
    return lines


def _build_section(raw: Path) -> list[str]:
    rows = []
    for path in sorted(raw.glob("*.context.json")):
        context = json.loads(path.read_text("utf-8"))
        if context.get("kind") != "build":
            continue
        stem = path.name.removesuffix(".context.json")
        metrics_path = path.with_name(f"{stem}.metrics.csv")
        metrics = {r["run_id"]: r for r in read_csv(metrics_path)} if metrics_path.exists() else {}
        steps = read_csv(path.with_name(f"{stem}.runs.csv"))
        step_metrics = [metrics.get(s["run_id"]) for s in steps]
        units = [float(m["metered_units"]) for m in step_metrics if m and m["metered_units"]]
        price = context.get("unit_price_usd")
        design = ", ".join(context["variants"]) or MISSING
        # Files from before `status` was recorded hold finished builds only.
        if context.get("status", "ok") != "ok" or any(s.get("answer") != "ok" for s in steps):
            cost = "failed"
        elif not steps or price is None:
            cost = MISSING
        elif len(units) == len(steps):
            cost = _usd(sum(units) * price)
        elif units:
            cost = f"{_usd(sum(units) * price)} ({len(units)} of {len(steps)} metered)"
        else:
            cost = "not collected"
        rows.append(
            [
                context["platform"],
                design,
                f"{context['orders']:,}",
                context["started_at"][:10],
                _seconds(sum(float(s["client_ms"] or 0) for s in steps) / 1000),
                cost,
            ]
        )
    if not rows:
        return []
    return [
        "## Cost of building each design",
        "",
        "Client time for the whole script, and the metered cost of its statements. Upload time is not included.",
        "",
        *_table(["Platform", "Design", "Orders", "Date", "Time (s)", "Metered cost (USD)"], rows),
    ]


def build_summary(raw: Path) -> str:
    sessions = load_sessions(raw)
    chosen = headline(sessions)
    absent = [label for platform, label in CLOUD.items() if platform not in chosen]
    lines = [
        "# Results",
        "",
        "Generated by `bench report` from `results/raw/`. Do not edit: CI rebuilds this file and fails if it differs.",
        "",
        "## Cloud platforms at 100 million orders",
        "",
    ]
    if absent:
        lines += [f"**Not measured yet: {', '.join(absent)}.** A dash means that no measurement exists.", ""]
    skipped = _skipped_headline_sessions(sessions, chosen)
    if skipped:
        names = ", ".join(s.name for s in skipped)
        lines += [
            "*Newer 100M session(s) not used above, because a result failed, was wrong, is incomplete or is not "
            f"collected: {names}.*",
            "",
        ]
    lines += [
        "Prices are list prices. Compute sizes differ between platforms, so compare cost before runtime. "
        "Runtime tables show median (typical run); cost per 1,000 queries uses arithmetic mean compute/time "
        "across the measured runs.",
        "",
    ]
    tables = {
        "Runtime (server-side median, seconds)": lambda s, c: _seconds(c.time.median) if c.time else c.problem,
        "Held cost per 1,000 queries (USD)": lambda s, c: _usd(s.held_cost(c)),
        "Metered cost per 1,000 queries (USD)": lambda s, c: _usd(s.metered_cost(c)),
    }
    for title, show in tables.items():
        lines += [f"### {title}", "", *_headline_table(chosen, show)]
        lines += [f"- {CLOUD[p]}: {_context_line(s.context)}." for p, s in chosen.items()]
        lines += [""] if chosen else []
    if sessions:
        lines += ["## Every session", ""]
        if any(s.platform == "duckdb" for s in sessions):
            lines += [
                "DuckDB sessions ran on a laptop. They test the harness and the queries, and say nothing about "
                "the cloud platforms.",
                "",
            ]
        for session in sessions:
            lines += _session_section(session)
    lines += _build_section(raw)
    return "\n".join(lines).rstrip() + "\n"
