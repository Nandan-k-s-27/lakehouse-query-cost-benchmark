from __future__ import annotations

import json

import pytest

from harness.report import MISSING, build_summary, headline, load_sessions
from harness.runner import CsvLog, Metric, Run
from harness.sqlfiles import QUERY_IDS, ROOT


def write_session(
    raw,
    name="snowflake-1",
    platform="snowflake",
    orders=100_000_000,
    measured=7,
    before=2000.0,
    after=1000.0,
    units=0.001,
    price=2.0,
    day=1,
    change=None,
    skip_metrics=False,
):
    """A session with known times. `change(run, metric)` may damage individual rows."""
    context = {
        "session": name,
        "platform": platform,
        "started_at": f"2026-12-{day:02d}T10:00:00+00:00",
        "orders": orders,
        "measured_runs": measured,
        "baseline": "baseline",
        "tuned": "clustered",
        "variants": {"baseline": None, "clustered": "baseline"},
        "engine_version": "Test 1",
        "region": "R",
        "compute": "X-Small",
        "units_per_hour": 1.5,
        "unit_price_usd": price,
    }
    (raw / f"{name}.context.json").write_text(json.dumps(context), encoding="utf-8")
    runs, metrics = CsvLog(raw / f"{name}.runs.csv", Run), CsvLog(raw / f"{name}.metrics.csv", Metric)
    number = 0
    for variant, base in (("baseline", before), ("clustered", after)):
        for query in QUERY_IDS:
            for repeat in range(measured + 1):
                number += 1
                phase = "measured" if repeat else "warmup"
                run = dict(
                    run_id=f"{name}-{number}",
                    variant=variant,
                    query_id=query,
                    phase=phase,
                    round=repeat,
                    started_at="",
                    statement_id=str(number),
                    client_ms=9e9,
                    row_count=1,
                    answer="ok",
                    detail="",
                )
                # The warm-up is very slow, so it would be noticed if it leaked into the median.
                metric = dict(
                    run_id=run["run_id"],
                    server_ms=base + repeat if repeat else 1e9,
                    compile_ms=1,
                    from_cache=False,
                    bytes_scanned=1,
                    files_read=3,
                    files_skipped=7,
                    bytes_spilled=0,
                    metered_units=units,
                )
                if change:
                    change(run, metric)
                runs.write(Run(**run))
                metrics.write(Metric(**metric))
    runs.close()
    metrics.close()
    if skip_metrics:
        (raw / f"{name}.metrics.csv").unlink()


def cell(raw, query="A3", variant="baseline"):
    [session] = load_sessions(raw)
    return session, session.cell(variant, query)


def test_nothing_measured_is_said_plainly(tmp_path):
    text = build_summary(tmp_path)
    assert "Not measured yet: Snowflake, Databricks, Fabric" in text
    assert f"| A1 | {' | '.join([MISSING] * 6)} |" in text


def test_costs_match_a_hand_calculation(tmp_path):
    write_session(tmp_path)
    session, value = cell(tmp_path)
    assert value.time.median == pytest.approx(2.004)  # 2,001 to 2,007 ms
    assert session.held_cost(value) == pytest.approx(2.004 / 3600 * 1.5 * 2.0 * 1000)
    assert session.metered_cost(value) == pytest.approx(0.001 * 2.0 * 1000)
    text = build_summary(tmp_path)
    assert "| A3 | 2.00 | 1.00 | – | – | – | – |" in text
    assert "3 of 10" in text and "| faster |" in text


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        (lambda r, m: r.update(answer="wrong"), "wrong answer"),
        (lambda r, m: r.update(answer="error"), "failed"),
        (lambda r, m: m.update(from_cache=True), "cached"),
        (lambda r, m: m.update(from_cache=None), "cache unknown"),
        (lambda r, m: m.update(server_ms=None), "not collected"),
        (lambda r, m: m.update(server_ms=0.0), "invalid timing"),
        (lambda r, m: m.update(server_ms=float("nan")), "invalid timing"),
    ],
)
def test_one_bad_run_blocks_the_cell(tmp_path, change, problem):
    def damage(run, metric):
        if (run["query_id"], run["variant"], run["round"]) == ("A3", "baseline", 4):
            change(run, metric)

    write_session(tmp_path, change=damage)
    session, value = cell(tmp_path)
    assert value.problem == problem and session.held_cost(value) is None
    assert cell(tmp_path, "A1")[1].problem is None
    assert f"| A3 | {problem} | 1.00 |" in build_summary(tmp_path)


def test_an_interrupted_session_is_incomplete(tmp_path):
    write_session(tmp_path)
    path = tmp_path / "snowflake-1.runs.csv"
    path.write_text("\n".join(path.read_text("utf-8").splitlines()[:-1]) + "\n", encoding="utf-8")
    assert cell(tmp_path, "M1", "clustered")[1].problem == "incomplete"


def test_missing_metering_leaves_only_held_cost(tmp_path):
    write_session(tmp_path, units=None)
    session, value = cell(tmp_path)
    assert session.held_cost(value) and session.metered_cost(value) is None


def test_uncollected_session_shows_no_client_times(tmp_path):
    write_session(tmp_path, skip_metrics=True)
    assert cell(tmp_path)[1].problem == "not collected"


def test_headline_takes_the_newest_full_session_only(tmp_path):
    write_session(tmp_path, "snowflake-old", day=1)
    write_session(tmp_path, "snowflake-new", day=2)
    write_session(tmp_path, "snowflake-small", day=3, orders=1_000_000)
    write_session(tmp_path, "snowflake-short", day=4, measured=3)
    write_session(tmp_path, "duckdb-1", platform="duckdb", day=5)
    assert {p: s.name for p, s in headline(load_sessions(tmp_path)).items()} == {"snowflake": "snowflake-new"}


def test_costs_use_arithmetic_mean_not_median(tmp_path):
    # Skewed runs [1, 1, 1, 1, 1, 1, 10] seconds -> median=1.0, mean=16/7.
    skewed = {r: (10_000.0 if r == 7 else 1_000.0) for r in range(1, 8)}
    skewed_units = {r: (10.0 if r == 7 else 1.0) for r in range(1, 8)}

    def skew(run, metric):
        if run["phase"] == "measured" and run["variant"] == "baseline" and run["query_id"] == "A3":
            metric["server_ms"] = skewed[run["round"]]
            metric["metered_units"] = skewed_units[run["round"]]

    write_session(tmp_path, change=skew)
    session, value = cell(tmp_path)
    assert value.time.median == pytest.approx(1.0)
    assert session.held_cost(value) == pytest.approx((16 / 7) / 3600 * 1.5 * 2.0 * 1000)
    assert session.metered_cost(value) == pytest.approx((16 / 7) * 2.0 * 1000)


def test_headline_skips_newer_uncollected_or_partial_session(tmp_path):
    write_session(tmp_path, "snowflake-complete", day=1)
    write_session(tmp_path, "snowflake-uncollected", day=2, skip_metrics=True)
    write_session(tmp_path, "snowflake-partial", day=3)
    partial_runs = tmp_path / "snowflake-partial.runs.csv"
    lines = partial_runs.read_text("utf-8").splitlines()
    partial_runs.write_text("\n".join(line for line in lines if ",M1," not in line) + "\n", encoding="utf-8")

    assert {p: s.name for p, s in headline(load_sessions(tmp_path)).items()} == {"snowflake": "snowflake-complete"}
    summary = build_summary(tmp_path)
    assert "Skipped incomplete or uncollected 100M session(s)" in summary
    assert "snowflake-uncollected" in summary and "snowflake-partial" in summary


def test_build_section_reports_partial_failed_uncollected_and_empty_variants(tmp_path):
    def write_build(name, variants, steps, metric_rows):
        context = {
            "session": name,
            "kind": "build",
            "platform": "snowflake",
            "started_at": "2026-12-01T10:00:00+00:00",
            "orders": 1_000_000,
            "variants": variants,
            "unit_price_usd": 2.0,
        }
        (tmp_path / f"{name}.context.json").write_text(json.dumps(context), encoding="utf-8")
        runs = CsvLog(tmp_path / f"{name}.runs.csv", Run)
        for i, ans in enumerate(steps, start=1):
            runs.write(Run(f"{name}-{i}", "v", f"S{i:02d}", "build", 0, "", str(i), 1000.0, None, ans, ""))
        runs.close()
        if metric_rows is not None:
            metrics = CsvLog(tmp_path / f"{name}.metrics.csv", Metric)
            for i, units in metric_rows:
                metrics.write(Metric(f"{name}-{i}", 1000.0, None, False, None, None, None, None, units))
            metrics.close()

    write_build("build-1-partial", {"v": None}, ["ok", "ok"], [(1, 0.5)])
    write_build("build-2-failed", {"v": None}, ["ok", "error"], [(1, 0.5), (2, 0.5)])
    write_build("build-3-uncollected", {"v": None}, ["ok"], None)
    write_build("build-4-empty-variants", {}, ["ok"], [(1, 0.25)])

    text = build_summary(tmp_path)
    assert "| 1.00 (1 of 2 metered) |" in text  # the known part, never shown as the whole cost
    assert "| failed |" in text
    assert "| not collected |" in text
    assert "| 0.50 |" in text


def test_committed_summary_matches_the_raw_files():
    assert (ROOT / "results/summary.md").read_text("utf-8") == build_summary(ROOT / "results/raw")


def test_warmup_only_error_keeps_measured_cell_valid(tmp_path):
    def damage(run, _metric):
        if run["phase"] == "warmup" and run["query_id"] == "A3" and run["variant"] == "baseline":
            run["answer"] = "error"

    write_session(tmp_path, change=damage)
    assert cell(tmp_path, "A3", "baseline")[1].problem is None


def test_duplicate_round_and_single_measured_run(tmp_path):
    def dup_round(run, _metric):
        if (run["phase"], run["query_id"], run["variant"], run["round"]) == ("measured", "A3", "baseline", 2):
            run["round"] = 1

    write_session(tmp_path, change=dup_round)
    assert cell(tmp_path, "A3", "baseline")[1].problem == "duplicate round"

    single = tmp_path / "single"
    single.mkdir()
    write_session(single, measured=1)
    assert cell(single, "A3", "baseline")[1].time.n == 1


def test_orphan_context_warns_and_duplicate_run_id_raises(tmp_path):
    (tmp_path / "orphan.context.json").write_text(
        json.dumps(
            {
                "session": "orphan",
                "platform": "duckdb",
                "started_at": "2026-12-01T10:00:00+00:00",
                "orders": 1_000_000,
                "measured_runs": 1,
                "baseline": "b",
                "tuned": "c",
                "variants": {"b": None},
            }
        ),
        encoding="utf-8",
    )
    with pytest.warns(UserWarning, match="skipping orphan context file"):
        assert load_sessions(tmp_path) == []

    dup = tmp_path / "dup"
    dup.mkdir()
    write_session(dup, measured=1)
    runs_path = dup / "snowflake-1.runs.csv"
    lines = runs_path.read_text("utf-8").splitlines()
    runs_path.write_text("\n".join([*lines, lines[1]]) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicate run_id"):
        load_sessions(dup)


def test_files_read_uses_per_row_total_median(tmp_path):
    by_round = {1: (1, 9), 2: (2, 18), 3: (100, 900)}

    def vary(run, metric):
        if run["phase"] == "measured" and run["query_id"] == "A3" and run["variant"] == "baseline":
            read, skipped = by_round.get(run["round"], (2, 18))
            metric["files_read"], metric["files_skipped"] = read, skipped

    write_session(tmp_path, change=vary)
    assert cell(tmp_path, "A3", "baseline")[1].files_read == "2 of 20"


def test_cloud_only_summary_omits_duckdb_caveat_and_includes_fwer_footnote(tmp_path):
    write_session(tmp_path, name="snowflake-1", platform="snowflake")
    text = build_summary(tmp_path)
    assert "DuckDB sessions ran on a laptop" not in text
    assert "33.7%" in text


@pytest.mark.parametrize("status", ["running", "failed"])
def test_an_unfinished_build_never_shows_a_cost(tmp_path, status):
    context = {
        "session": "build-1",
        "kind": "build",
        "platform": "snowflake",
        "status": status,
        "started_at": "2026-12-01T10:00:00+00:00",
        "orders": 1_000_000,
        "variants": {"v": None},
        "unit_price_usd": 2.0,
    }
    (tmp_path / "build-1.context.json").write_text(json.dumps(context), encoding="utf-8")
    with (
        CsvLog(tmp_path / "build-1.runs.csv", Run) as runs,
        CsvLog(tmp_path / "build-1.metrics.csv", Metric) as metrics,
    ):
        runs.write(Run("build-1-0001", "v", "S01", "build", 0, "", "1", 1000.0, None, "ok", ""))
        metrics.write(Metric("build-1-0001", 1000.0, None, False, None, None, None, None, 0.5))
    assert "| 1.00 | failed |" in build_summary(tmp_path)


@pytest.mark.parametrize("answer", ["", "o", "oksnowflake-1-99"])
def test_a_damaged_answer_blocks_the_cell(tmp_path, answer):
    def damage(run, _metric):
        if (run["query_id"], run["variant"], run["round"]) == ("A3", "baseline", 4):
            run["answer"] = answer

    write_session(tmp_path, change=damage)
    assert cell(tmp_path)[1].problem == "damaged row"


@pytest.mark.parametrize("measured", [1, 6])
def test_too_few_runs_get_no_interval_and_no_verdict(tmp_path, measured):
    write_session(tmp_path, measured=measured)
    text = build_summary(tmp_path)
    assert f"| A3 | baseline → clustered | 0.50 | {MISSING} | too few runs |" in text
    assert "| faster |" not in text and "bootstrap)" not in text and "family-wise" not in text


def test_headline_prefers_a_fully_published_session(tmp_path):
    def fail_one(run, _metric):
        if (run["query_id"], run["variant"], run["round"]) == ("A3", "baseline", 4):
            run["answer"] = "error"

    write_session(tmp_path, "snowflake-good", day=1)
    write_session(tmp_path, "snowflake-one-failure", day=2, change=fail_one)
    assert headline(load_sessions(tmp_path))["snowflake"].name == "snowflake-good"
    [line] = [line for line in build_summary(tmp_path).splitlines() if line.startswith("*Skipped")]
    assert "snowflake-one-failure" in line and "snowflake-good" not in line


def test_headline_falls_back_to_the_newest_session_with_a_published_cell(tmp_path):
    def fail_one(run, _metric):
        if (run["query_id"], run["round"]) == ("A3", 4):
            run["answer"] = "error"

    write_session(tmp_path, "snowflake-a", day=1, change=fail_one)
    write_session(tmp_path, "snowflake-b", day=2, change=fail_one)
    assert headline(load_sessions(tmp_path))["snowflake"].name == "snowflake-b"
    assert "*Skipped" not in build_summary(tmp_path)


@pytest.mark.parametrize(("count", "shown"), [(1, "resumed 1 time."), (2, "resumed 2 times.")])
def test_a_resumed_session_says_so(tmp_path, count, shown):
    write_session(tmp_path)
    assert "resumed" not in build_summary(tmp_path)
    path = tmp_path / "snowflake-1.context.json"
    context = json.loads(path.read_text("utf-8")) | {"resumes": [{"warmups": 16}] * count}
    path.write_text(json.dumps(context), encoding="utf-8")
    assert shown in build_summary(tmp_path)
