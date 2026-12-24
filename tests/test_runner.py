from __future__ import annotations

import json
import signal
import threading
from collections import Counter

import pytest
from conftest import answer

from harness.adapters.base import Adapter, Metrics
from harness.answers import ExpectedAnswers
from harness.collect import collect
from harness.records import read_csv
from harness.resume import ResumeError
from harness.runner import run_session, schedule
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
    adapter.history = {}  # expired: nothing is lost, because the values already saved are merged back in
    assert collect(adapter, path) == (32, 32, 32)
    [metrics] = tmp_path.glob("*.metrics.csv")
    assert all(r["metered_units"] == "0.1" for r in read_csv(metrics))
    adapter.history = {ids[0]: Metrics(server_ms=6.0)}
    assert collect(adapter, path) == (32, 32, 32)

    whole = metrics.read_bytes()
    metrics.write_bytes(whole.replace(b"\n", b"\nx,1\n", 1))  # a row that was cut short
    cut = metrics.read_bytes()
    with pytest.raises(RuntimeError, match="damaged row, x"):
        collect(adapter, path)
    assert metrics.read_bytes() == cut
    metrics.write_bytes(whole)

    log = path.with_name(path.name.replace("context.json", "runs.csv"))
    log.write_text("".join(log.read_text("utf-8").splitlines(keepends=True)[:-1]), encoding="utf-8")
    before = metrics.read_bytes()
    with pytest.raises(RuntimeError, match="the file was kept"):
        collect(adapter, path)
    assert metrics.read_bytes() == before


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


# --- Interrupts and resuming ----------------------------------------------------------------------------


class StopsAt(FakeCloud):
    """Is interrupted while it runs its nth statement. `convert` imitates a driver that hides the interrupt."""

    def __init__(self, answers, stop_at, convert=False, signum=None, **options):
        super().__init__(answers, **options)
        self.stop_at, self.convert, self.signum = stop_at, convert, signum

    def _run(self, sql, tag):
        if len(self.statements) + 1 == self.stop_at:
            try:
                if self.signum is None:
                    raise KeyboardInterrupt
                signal.raise_signal(self.signum)
            except KeyboardInterrupt:
                if self.convert == "swallow":
                    return super()._run(sql, tag)
                if self.convert:
                    raise RuntimeError("operation was cancelled") from None
                raise
        return super()._run(sql, tag)


def log_of(path, kind="runs"):
    return path.with_name(path.name.replace("context.json", f"{kind}.csv"))


def interrupted(answers, folder, stop_at, only=("A1", "A2"), measured=2, **options):
    with pytest.raises(KeyboardInterrupt):
        session(StopsAt(answers, stop_at, **options), answers, folder, measured=measured, seed=5, only=only)
    [path] = folder.glob("*.context.json")
    assert json.loads(path.read_text("utf-8"))["status"] == "interrupted"
    return path


def resume(adapter, answers, path, only=("A1", "A2"), measured=2, **options):
    return session(adapter, answers, path.parent, measured=measured, seed=5, only=only, resume_from=path, **options)


def edit_context(path, **changes):
    context = json.loads(path.read_text("utf-8")) | changes
    path.write_text(json.dumps({k: v for k, v in context.items() if v != "REMOVE"}), encoding="utf-8")


@pytest.mark.parametrize("signum", [signal.SIGINT, signal.SIGTERM])
@pytest.mark.parametrize("convert", [False, True])
def test_a_signal_interrupts_even_when_the_driver_converts_it(answers, tmp_path, signum, convert):
    handler = signal.getsignal(signum)
    path = interrupted(answers, tmp_path, 3, signum=signum, convert=convert)
    assert [r["answer"] for r in read_csv(log_of(path))] == ["ok", "ok"]  # the interrupted statement is no failure
    assert signal.getsignal(signum) == handler


def test_a_signal_that_the_driver_swallows_stops_the_session_after_the_statement(answers, tmp_path):
    path = interrupted(answers, tmp_path, 3, signum=signal.SIGINT, convert="swallow")
    assert [r["answer"] for r in read_csv(log_of(path))] == ["ok"] * 3


def test_a_signal_during_a_real_duckdb_query_ends_the_session_as_interrupted(duck, answers, tmp_path):
    """DuckDB either raises RuntimeError or drops the KeyboardInterrupt and finishes the query."""

    sent = threading.Event()

    def interrupt():
        signal.raise_signal(signal.SIGINT)
        sent.set()

    class Slow(FakeCloud):
        def _run(self, sql, tag):
            if not self.statements:
                threading.Timer(0.3, interrupt).start()
            while not sent.is_set():  # so the signal always finds a query, however fast the machine is
                duck.execute("SELECT COUNT(*) FROM range(1000000) a, range(60) b WHERE hash(a.range + b.range) % 7 = 1")
            return super()._run(sql, tag)

    with pytest.raises(KeyboardInterrupt):
        local_session(Slow(answers), answers, tmp_path)
    [path] = tmp_path.glob("*.context.json")
    assert json.loads(path.read_text("utf-8"))["status"] == "interrupted"
    rows = read_csv(log_of(path))
    assert len(rows) <= 1 and all(r["answer"] == "ok" for r in rows)
    assert duck.execute("SELECT 1").rows == [(1,)]


def test_an_ordinary_error_without_a_signal_is_still_a_row(answers, tmp_path):
    path = session(StopsAt(answers, 3, convert=True), answers, tmp_path, measured=1, only=["A1"])
    assert [r["answer"] for r in read_csv(log_of(path))] == ["ok", "ok", "error", "error"]


def test_resume_warms_up_again_and_finishes_the_plan(answers, tmp_path, capsys):
    # Four warm-ups and two of the eight measured runs finish before the interrupt.
    path = interrupted(answers, tmp_path, 7)
    first = read_csv(log_of(path))
    assert resume(FakeCloud(answers), answers, path) == path
    rows = read_csv(log_of(path))
    assert rows[:6] == first and len(rows) == 6 + 4 + 6
    assert [(r["phase"], r["round"]) for r in rows[6:10]] == [("warmup", "0")] * 4
    measured = [(r["round"], r["variant"], r["query_id"]) for r in rows if r["phase"] == "measured"]
    assert len(measured) == len(set(measured)) == 8
    name = path.name.removesuffix(".context.json")
    assert [r["run_id"] for r in rows[6:]] == [f"{name}-r1-{n:04d}" for n in range(7, 17)]
    context = json.loads(path.read_text("utf-8"))
    [entry] = context["resumes"]
    assert context["status"] == "ok" and entry["first_run_id"] == f"{name}-r1-0007" and entry["warmups"] == 4
    assert "10 runs, 4 of them extra warm-ups" in capsys.readouterr().out


def test_resume_warms_up_only_cells_with_runs_to_do_and_counts_resumes(answers, tmp_path):
    path = interrupted(answers, tmp_path, 12)  # one measured run is left
    with pytest.raises(KeyboardInterrupt):
        resume(StopsAt(answers, 2), answers, path)  # stopped after its warm-up
    resume(FakeCloud(answers), answers, path)
    rows = read_csv(log_of(path))
    assert [r["phase"] for r in rows[11:]] == ["warmup", "warmup", "measured"]
    assert len({(r["variant"], r["query_id"]) for r in rows[11:]}) == 1
    assert [r["run_id"].split("-", 2)[2] for r in rows[11:]] == ["r1-0012", "r2-0013", "r2-0014"]
    assert len(json.loads(path.read_text("utf-8"))["resumes"]) == 2


def test_failed_runs_are_final_and_the_session_ends_incomplete(answers, tmp_path, capsys):
    path = interrupted(answers, tmp_path, 7, wrong_query="A2")
    failed = [r for r in read_csv(log_of(path)) if r["answer"] == "wrong"]
    resume(FakeCloud(answers), answers, path)
    rows = read_csv(log_of(path))
    assert [r for r in rows if r["answer"] == "wrong"] == failed
    output = capsys.readouterr().out
    assert "stay failed" in output and "baseline A2 (wrong)" in output
    assert json.loads(path.read_text("utf-8"))["status"] == "incomplete"
    with pytest.raises(ResumeError, match="nothing is pending"):
        resume(FakeCloud(answers), answers, path)


@pytest.mark.parametrize(("options", "status"), [({}, "ok"), ({"break_query": "A2"}, "incomplete")])
def test_a_session_is_ok_only_when_every_run_is(answers, tmp_path, options, status):
    path = session(FakeCloud(answers, **options), answers, tmp_path, measured=1, seed=0, only=["A1", "A2", "A3"])
    assert json.loads(path.read_text("utf-8"))["status"] == status


@pytest.mark.parametrize(
    ("changes", "match"),
    [
        ({"orders": 1}, "orders was 1 "),
        ({"platform": "fabric"}, "platform was"),
        ({"measured_runs": 7}, "measured_runs was 7"),
        ({"queries": ["A1"]}, "queries was"),
        ({"queries_sha256": "0"}, "queries_sha256 was"),
        ({"timeout_s": 9}, "timeout_s was 9"),
        ({"order_seed": 1}, "order_seed 1, not 5"),
        ({"variants": {"baseline": None, "clustered": None}}, "variants was"),
        ({"unit_price_usd": 3.0}, "unit_price_usd was 3.0"),
        ({"price_source": "old page"}, "price_source was 'old page' and is now None"),
        ({"edition": "Standard"}, "edition was"),
        ({"engine_version": "Fake 0"}, "engine_version was 'Fake 0'"),
        ({"engine_version": "REMOVE"}, "does not record engine_version"),
        ({"queries_sha256": "REMOVE"}, "does not record queries_sha256"),
        ({"timeout_s": "REMOVE"}, "does not record timeout_s"),
        ({"session": "../elsewhere"}, "names another session"),
        ({"kind": "build"}, "is a build"),
    ],
)
def test_resume_refuses_anything_that_is_not_the_same(answers, tmp_path, changes, match):
    path = interrupted(answers, tmp_path, 7)
    edit_context(path, **changes)
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    adapter = FakeCloud(answers)
    with pytest.raises(ResumeError, match=match):
        resume(adapter, answers, path)
    assert not adapter.statements and {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before


@pytest.mark.parametrize(
    ("damage", "match"),
    [
        (lambda lines: [*lines[:-1], lines[-1].rstrip("\n")], "no final newline"),
        (lambda lines: [*lines, lines[-1]], "same run_id twice"),
        (lambda lines: [*lines, "other-session-0009" + lines[-1][lines[-1].index(",") :]], "not from this session"),
        (lambda lines: [*lines[:-1], lines[-1][:30] + "\n"], "wrong number of columns"),
        (lambda lines: [*lines[:-1], lines[-1].replace(",measured,1,", ",measured,9,")], "not in the plan"),
    ],
)
def test_resume_refuses_a_damaged_log(answers, tmp_path, damage, match):
    path = interrupted(answers, tmp_path, 7)
    lines = log_of(path).read_text("utf-8").splitlines(keepends=True)
    log_of(path).write_text("".join(damage(lines)), encoding="utf-8", newline="\n")
    with pytest.raises(ResumeError, match=match):
        resume(FakeCloud(answers), answers, path)


def test_new_ids_continue_after_the_highest_number(answers, tmp_path):
    path = interrupted(answers, tmp_path, 7)
    lines = log_of(path).read_text("utf-8").splitlines(keepends=True)
    log_of(path).write_text("".join(lines[:1] + lines[2:]), encoding="utf-8", newline="\n")  # one row removed by hand
    resume(FakeCloud(answers), answers, path)
    ids = [r["run_id"] for r in read_csv(log_of(path))]
    assert ids[5].endswith("-r1-0007") and len(ids) == len(set(ids))


def test_a_note_given_on_resume_is_appended(answers, tmp_path):
    path = interrupted(answers, tmp_path, 7)
    edit_context(path, note="busy laptop")
    platform = load_platform("snowflake", 100_000, {"database": "DB"})
    variants = [platform.variants["baseline"], platform.variants["clustered"]]
    context = {"unit_price_usd": 2.0, "note": "power cut"}
    run_session(
        FakeCloud(answers),
        platform,
        variants,
        100_000,
        answers,
        tmp_path,
        context,
        2,
        5,
        ["A1", "A2"],
        resume_from=path,
    )
    assert json.loads(path.read_text("utf-8"))["note"] == "busy laptop; power cut"


def local_session(adapter, answers, folder, **options):
    platform = load_platform("duckdb", 100_000, {})
    variants = list(platform.variants.values())
    return run_session(adapter, platform, variants, 100_000, answers, folder, {}, 1, 5, ["A1"], **options)


@pytest.mark.parametrize("stop_at", [4, 5])  # 5: every run is done, and only a metric row is missing
def test_duckdb_resume_adds_missing_metric_rows(answers, tmp_path, stop_at):
    if stop_at == 5:
        path = local_session(FakeCloud(answers), answers, tmp_path)
    else:
        with pytest.raises(KeyboardInterrupt):
            local_session(StopsAt(answers, stop_at), answers, tmp_path)
        [path] = tmp_path.glob("*.context.json")
    lines = log_of(path, "metrics").read_text("utf-8").splitlines(keepends=True)
    log_of(path, "metrics").write_text("".join(lines[:-1]), encoding="utf-8", newline="\n")
    local_session(FakeCloud(answers), answers, tmp_path, resume_from=path)
    runs, metrics = read_csv(log_of(path)), read_csv(log_of(path, "metrics"))
    assert {r["run_id"]: r["client_ms"] for r in runs} == {m["run_id"]: m["server_ms"] for m in metrics}
    assert len(metrics) == len(runs) and {m["from_cache"] for m in metrics} == {"False"}
    assert json.loads(path.read_text("utf-8"))["status"] == "ok"


def test_a_session_of_another_process_keeps_its_context(answers, tmp_path, monkeypatch):
    from harness import runner

    class Frozen(runner.datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 24, 10, 0, 0, tzinfo=tz)

    monkeypatch.setattr(runner, "datetime", Frozen)
    path = session(FakeCloud(answers), answers, tmp_path, measured=1, seed=5, only=["A1"])
    before = path.read_bytes()
    with pytest.raises(FileExistsError):
        session(FakeCloud(answers), answers, tmp_path, measured=1, seed=6, only=["A1"])
    assert path.read_bytes() == before


def test_error_details_go_through_the_adapter(answers, tmp_path):
    class Private(FakeCloud):
        def redact(self, text):
            return text.replace("warehouse", "[REDACTED]")

    path = session(Private(answers, break_query="A1"), answers, tmp_path, measured=0, only=["A1"])
    assert {r["detail"] for r in read_csv(log_of(path))} == {"[REDACTED] is gone"}
