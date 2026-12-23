from __future__ import annotations

import json
from collections import Counter

import pytest
from conftest import answer

from harness.adapters.base import Adapter, Metrics
from harness.answers import ExpectedAnswers
from harness.runner import collect, read_csv, run_session, schedule
from harness.sqlfiles import QUERY_IDS, Variant, load_platform


class FakeCloud(Adapter):
    """Answers every query from the expected results, so that the runner's own behaviour is what is tested."""

    def __init__(self, answers, cache_off=True, break_query=None, wrong_query=None):
        super().__init__({})
        self.answers, self.cache_off, self.statements = answers, cache_off, []
        self.break_query, self.wrong_query = break_query, wrong_query
        self.history: dict[str, Metrics] = {}

    def connect(self): ...
    def close(self): ...
    def upload(self, data, scale): ...
    def explain(self, sql):
        return "plan", "txt"

    def context(self):
        return {"engine_version": "Fake 1"}

    def result_cache_is_off(self):
        return self.cache_off

    def metrics(self, statement_ids, started_at):
        return self.history

    def _query_id(self, sql):
        marks = {
            "CLONE": "setup",
            "MERGE INTO": "M1",
            "quantity_sum": "M1.verify",
            "ROW_NUMBER": "W1",
            "LAG(": "W2",
            "DISTINCT": "A2",
            "segment": "J1",
            "valid_from": "J2",
            "2025-06-02": "A3",
            "order_month": "A1",
        }
        return next(query for mark, query in marks.items() if mark in sql)

    def _run(self, sql, tag):
        query = self._query_id(sql)
        self.statements.append(query)
        if self.break_query in (query, "all"):
            raise RuntimeError("warehouse\nis gone")
        if query in ("setup", "M1"):
            return [], [], tag
        columns, rows = self.answers.load(query.split(".")[0])
        return columns, rows[1:] if query == self.wrong_query else rows, tag


@pytest.fixture(scope="module")
def answers(duck, expected, tmp_path_factory):
    import pyarrow as pa

    saved = ExpectedAnswers(tmp_path_factory.mktemp("expected"))
    for query, (columns, rows) in expected.items():
        saved.save(query, pa.table([pa.array(v) for v in zip(*rows, strict=True)], names=columns))
    return saved


def session(adapter, answers, tmp_path, **options):
    platform = load_platform("snowflake", 100_000, {"database": "DB"})
    variants = [platform.variants["baseline"], platform.variants["clustered"]]
    return run_session(adapter, platform, variants, 100_000, answers, tmp_path, {"unit_price_usd": 2.0}, **options)


def test_schedule_is_balanced_shuffled_and_repeatable():
    variants = [Variant("before", "a"), Variant("after", "b", skip=("M1",))]
    plan = schedule(variants, 7, seed=1)
    assert plan == schedule(variants, 7, seed=1) != schedule(variants, 7, seed=2)
    assert set(Counter(p[2:] for p in plan if p[0] == "measured").values()) == {7}
    assert set(Counter(p[2:] for p in plan if p[0] == "warmup").values()) == {1}
    assert ("after", "M1") not in {p[2:] for p in plan}
    assert [p[1] for p in plan] == sorted(p[1] for p in plan)  # warm-up first, then round by round
    assert len({tuple(p[2:] for p in plan if p[1] == n) for n in range(8)}) == 8


def test_a_clean_session(answers, tmp_path):
    adapter = FakeCloud(answers)
    path = session(adapter, answers, tmp_path, measured=2, seed=3)
    runs = read_csv(path.with_name(path.name.replace("context.json", "runs.csv")))
    assert len(runs) == 2 * len(QUERY_IDS) * 3
    assert {r["answer"] for r in runs} == {"ok"}
    assert len({r["run_id"] for r in runs}) == len(runs)
    context = json.loads(path.read_text("utf-8"))
    assert context["order_seed"] == 3 and context["engine_version"] == "Fake 1"
    # Each merge starts from a fresh copy and is checked afterwards.
    merges = [i for i, q in enumerate(adapter.statements) if q == "M1"]
    assert all(adapter.statements[i - 1 : i + 2] == ["setup", "M1", "M1.verify"] for i in merges)


@pytest.mark.parametrize("query", ["A3", "M1.verify"])
def test_wrong_answers_are_recorded(answers, tmp_path, query):
    path = session(FakeCloud(answers, wrong_query=query), answers, tmp_path, measured=1)
    runs = read_csv(path.with_name(path.name.replace("context.json", "runs.csv")))
    assert {r["query_id"] for r in runs if r["answer"] == "wrong"} == {query.split(".")[0]}


def test_a_failing_query_is_logged_and_the_rest_continue(answers, tmp_path):
    path = session(FakeCloud(answers, break_query="J2"), answers, tmp_path, measured=1, seed=0)
    failed = [
        r for r in read_csv(path.with_name(path.name.replace("context.json", "runs.csv"))) if r["answer"] == "error"
    ]
    assert {r["query_id"] for r in failed} == {"J2"} and failed[0]["detail"] == "warehouse is gone"


def test_repeated_failures_stop_the_session_but_keep_the_log(answers, tmp_path):
    with pytest.raises(RuntimeError, match="3 failures in a row"):
        session(FakeCloud(answers, break_query="all"), answers, tmp_path)
    [log] = tmp_path.glob("*.runs.csv")
    assert len(read_csv(log)) == 3


def test_refuses_to_measure_with_the_cache_on(answers, tmp_path):
    with pytest.raises(RuntimeError, match="cache is on"):
        session(FakeCloud(answers, cache_off=False), answers, tmp_path)


def test_refuses_to_spend_money_in_ci(answers, tmp_path, monkeypatch):
    monkeypatch.setenv("CI", "true")
    adapter = FakeCloud(answers)
    with pytest.raises(RuntimeError, match="never run in CI"):
        session(adapter, answers, tmp_path)
    assert not adapter.statements


def test_collect_fills_in_later_and_never_loses_data(answers, tmp_path):
    adapter = FakeCloud(answers)
    path = session(adapter, answers, tmp_path, measured=1)
    ids = [r["statement_id"] for r in read_csv(path.with_name(path.name.replace("context.json", "runs.csv")))]
    adapter.history = {i: Metrics(server_ms=5.0) for i in ids}
    assert collect(adapter, path) == (32, 32, 0)
    adapter.history = {i: Metrics(server_ms=5.0, metered_units=0.1) for i in ids}
    assert collect(adapter, path) == (32, 32, 32)
    adapter.history = {}
    with pytest.raises(RuntimeError, match="the file was kept"):
        collect(adapter, path)
    [metrics] = tmp_path.glob("*.metrics.csv")
    assert all(r["metered_units"] == "0.1" for r in read_csv(metrics))


def test_local_session_end_to_end(duck, expected, answers, tmp_path):
    platform = load_platform("duckdb", 100_000, {})
    path = run_session(duck, platform, list(platform.variants.values()), 100_000, answers, tmp_path, {}, measured=2)
    from harness.report import build_summary, load_sessions

    [loaded] = load_sessions(tmp_path)
    assert all(cell.problem is None for cell in loaded.cells.values()) and len(loaded.cells) == 16
    assert path.name.removesuffix(".context.json") in build_summary(tmp_path)
    assert answer(duck, "A1")[1] == expected["A1"][1]


def test_m1_verify_failure_preserves_statement_id_and_client_ms(answers, tmp_path):
    adapter = FakeCloud(answers, break_query="M1.verify")
    path = session(adapter, answers, tmp_path, measured=0, only=["M1"])
    rows = read_csv(path.with_name(path.name.replace("context.json", "runs.csv")))
    assert len(rows) == 2 and all(r["answer"] == "error" for r in rows)
    assert all(r["statement_id"] and r["client_ms"] for r in rows)


def test_timeout_forwarded_and_errors_redacted(answers, tmp_path):
    seen = []

    class TimeoutFake(FakeCloud):
        def execute(self, sql, tag="", *, timeout_s=None):
            seen.append(timeout_s)
            raise RuntimeError("failed Authorization: Bearer super_secret_token_xyz")

    path = session(TimeoutFake(answers), answers, tmp_path, measured=0, only=["A1"], timeout_s=15)
    rows = read_csv(path.with_name(path.name.replace("context.json", "runs.csv")))
    assert seen and all(t == 15 for t in seen)
    assert "super_secret_token_xyz" not in rows[0]["detail"] and "[REDACTED]" in rows[0]["detail"]


def test_interrupt_cancels_and_resume_completes_without_duplicates(answers, tmp_path):
    cancelled = []

    class InterruptFake(FakeCloud):
        def __init__(self, *a, **k):
            super().__init__(*a, **k)
            self.calls = 0

        def _run(self, sql, tag):
            self.calls += 1
            if self.calls == 2:
                raise KeyboardInterrupt()
            return super()._run(sql, tag)

        def cancel(self, statement_id=None):
            cancelled.append(statement_id)

    interrupter = InterruptFake(answers)
    with pytest.raises(KeyboardInterrupt):
        session(interrupter, answers, tmp_path, measured=1, seed=5, only=["A1"])
    [ctx_path] = list(tmp_path.glob("*.context.json"))
    ctx = json.loads(ctx_path.read_text("utf-8"))
    assert ctx["status"] == "interrupted" and len(cancelled) == 1
    assert len(read_csv(ctx_path.with_name(ctx_path.name.replace("context.json", "runs.csv")))) == 1

    resumed_path = session(FakeCloud(answers), answers, tmp_path, measured=1, seed=5, only=["A1"], resume_from=ctx_path)
    assert resumed_path == ctx_path
    rows = read_csv(ctx_path.with_name(ctx_path.name.replace("context.json", "runs.csv")))
    keys = [(int(r["round"]), r["variant"], r["query_id"]) for r in rows]
    assert len(rows) == 4 and len(set(keys)) == 4


def test_collect_empty_merge_and_rejects_invalid_metrics(answers, tmp_path):
    ctx_path = session(FakeCloud(answers, break_query="all"), answers, tmp_path, measured=0, only=["A1"])
    # Create a session with only errored rows (empty statement_id)
    assert collect(FakeCloud(answers), ctx_path) == (0, 0, 0)

    clean_dir = tmp_path / "clean"
    adapter = FakeCloud(answers)
    path = session(adapter, answers, clean_dir, measured=0, only=["A1"])
    ids = [r["statement_id"] for r in read_csv(path.with_name(path.name.replace("context.json", "runs.csv")))]
    adapter.history = {ids[0]: Metrics(server_ms=5.0, compile_ms=2.0)}
    assert collect(adapter, path) == (2, 1, 0)
    # Disjoint update preserves compile_ms on ids[0] while adding ids[1]
    adapter.history = {ids[0]: Metrics(server_ms=5.0, compile_ms=None), ids[1]: Metrics(server_ms=6.0, compile_ms=3.0)}
    assert collect(adapter, path) == (2, 2, 0)
    metrics_rows = {
        sid: r
        for sid, r in zip(ids, read_csv(path.with_name(path.name.replace("context.json", "metrics.csv"))), strict=True)
    }
    assert metrics_rows[ids[0]]["compile_ms"] == "2.0"

    for bad in (-1.0, float("nan")):
        adapter.history = {ids[0]: Metrics(server_ms=bad), ids[1]: Metrics(server_ms=6.0)}
        with pytest.raises(ValueError):
            collect(adapter, path)
