from __future__ import annotations

import argparse
import copy
import io
import json
import os
import sys
import tomllib
from types import SimpleNamespace

import pytest

from harness import cli
from harness.adapters.base import Adapter, Metrics
from harness.config import load_config, public_context
from harness.records import CsvLog, Run, read_csv
from harness.sqlfiles import ROOT, Platform, Variant, load_platform, render

VALID_SNOWFLAKE_TOML = (
    '[snowflake]\nconnection_name = "c"\ndatabase = "D"\nwarehouse = "W"\n'
    'units_per_hour = 1\nunit_price_usd = 2\nprice_source = "p"\n'
)


VALID_DATABRICKS_TOML = (
    '[databricks]\nwarehouse_id = "w"\ncatalog = "c"\nunits_per_hour = 4\nunit_price_usd = 0.2\nprice_source = "p"\n'
)
VALID_FABRIC_TOML = (
    '[fabric]\nserver = "s"\nwarehouse = "w"\nlakehouse = "l"\n'
    'workspace_id = "i"\nlakehouse_id = "j"\ncapacity = "F4"\n'
    'units_per_hour = 4\nunit_price_usd = 0.2\nprice_source = "p"\n'
)


def _write_config(monkeypatch, tmp_path, text: str) -> None:
    config = tmp_path / "bench.toml"
    config.write_text(text, encoding="utf-8")
    monkeypatch.setenv("BENCH_CONFIG", str(config))


class _NoConnectAdapter:
    label = "Fake"
    setup_warning = None
    teardown_reminders = ()
    longest_timeout_s = None

    def __enter__(self):
        raise AssertionError("adapter.connect() must not be called")

    def __exit__(self, *_):
        return None


@pytest.mark.parametrize(("text", "rows"), [("1m", 1_000_000), ("100M", 100_000_000), ("250k", 250_000)])
def test_order_counts(text, rows):
    assert cli.parse_orders(text) == rows


def test_bad_order_count():
    with pytest.raises(argparse.ArgumentTypeError):
        cli.parse_orders("lots")


def test_loaded_data_is_checked_against_the_manifest(duck, data):
    manifest = json.loads((data / "manifest.json").read_text("utf-8"))
    assert cli.verify(duck, "baseline", manifest) == cli.verify(duck, "clustered", manifest) == []
    damaged = copy.deepcopy(manifest)
    damaged["tables"]["orders"]["max_ts"] = "2025-12-30 05:29:59.000000"
    damaged["tables"]["customers"]["rows"] += 1
    assert len(cli.verify(duck, "baseline", damaged)) == 2


def test_a_different_data_set_is_noticed(data):
    ours = json.loads((data / "manifest.json").read_text("utf-8"))
    other = copy.deepcopy(ours)
    other["tables"]["orders"]["bytes"] += 1
    assert cli.manifest_differences(ours, other) == []
    other["tables"]["orders"]["fingerprint"] = "0"
    assert len(cli.manifest_differences(ours, other)) == 1
    assert "chunks" in cli.manifest_differences(ours, {**other, "chunks": 5})[0]


def test_cloud_run_needs_confirmation(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    with pytest.raises(SystemExit, match="add --yes"):
        cli.cmd_run(cli.parser().parse_args(["run", "snowflake"]))


@pytest.mark.parametrize("argv", [["load", "snowflake"], ["plans", "snowflake"]])
def test_cloud_load_and_plans_need_confirmation(monkeypatch, tmp_path, argv):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="add --yes"):
        args = cli.parser().parse_args(argv)
        args.function(args)


@pytest.mark.parametrize(
    "argv",
    [
        ["load", "snowflake", "--yes"],
        ["run", "snowflake", "--yes"],
        ["collect", "snowflake"],
        ["plans", "snowflake", "--yes"],
        ["teardown", "snowflake", "--yes"],
    ],
)
def test_ci_refuses_all_cloud_commands_before_connect(monkeypatch, tmp_path, argv):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    monkeypatch.setenv("CI", "1")
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="while CI is set"):
        args = cli.parser().parse_args(argv)
        args.function(args)


def test_run_rejects_path_traversal_in_queries(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    with pytest.raises(SystemExit, match="unknown query"):
        cli.cmd_run(cli.parser().parse_args(["run", "snowflake", "--yes", "--queries", "../../bad"]))


def test_teardown_scripts_are_scale_scoped_unless_all():
    sf = "\n".join(render(ROOT / "platforms/snowflake/teardown.sql", database="D", warehouse="W", scale="1m"))
    sf_all = "\n".join(render(ROOT / "platforms/snowflake/teardown_all.sql", database="D", warehouse="W", scale="1m"))
    for forbidden in ("DROP DATABASE", "DROP WAREHOUSE", "DROP RESOURCE MONITOR"):
        assert forbidden not in sf
        assert forbidden in sf_all

    dbx = "\n".join(render(ROOT / "platforms/databricks/teardown.sql", catalog="C", scale="1m"))
    dbx_all = "\n".join(render(ROOT / "platforms/databricks/teardown_all.sql", catalog="C", scale="1m"))
    assert "bench_files" not in dbx
    assert "bench_files" in dbx_all


@pytest.mark.parametrize("extra", [[], ["--all"]])
def test_teardown_dry_run_renders_offline_without_connect(monkeypatch, tmp_path, capsys, extra):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="nothing was removed"):
        cli.cmd_teardown(cli.parser().parse_args(["teardown", "snowflake", "--orders", "1m", *extra]))
    output = capsys.readouterr().out
    if extra:
        assert "WARNING: --all" in output and "DROP DATABASE" in output
    else:
        assert "DROP SCHEMA IF EXISTS D.baseline_1m CASCADE" in output
        assert "DROP DATABASE" not in output


def test_teardown_all_refused_cleanly_on_fabric(monkeypatch, tmp_path):
    _write_config(
        monkeypatch,
        tmp_path,
        VALID_FABRIC_TOML,
    )
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="--all is not supported"):
        cli.cmd_teardown(cli.parser().parse_args(["teardown", "fabric", "--all"]))


def test_teardown_all_calls_verify_benchmark_owned_before_execute(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    events = []

    class FakeAdapter:
        teardown_reminders = ()

        def __enter__(self):
            events.append("connect")
            return self

        def __exit__(self, *_):
            events.append("close")

        def verify_benchmark_owned(self):
            events.append("verify")

        def execute(self, sql):
            events.append(sql)
            return SimpleNamespace(statement_id="s1", client_ms=1.0, columns=[], rows=[])

    monkeypatch.setattr(cli.adapters, "create", lambda *_: FakeAdapter())
    cli.cmd_teardown(cli.parser().parse_args(["teardown", "snowflake", "--all", "--yes"]))
    assert events[:2] == ["connect", "verify"]
    assert any("DROP DATABASE" in e for e in events[2:])


def test_prices_are_required_and_identifiers_stay_private(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, '[fabric]\nserver = "secret-host"\nunits_per_hour = 4\n')
    with pytest.raises(SystemExit, match="unit_price_usd, price_source"):
        load_config("fabric")
    assert public_context({"server": "secret-host", "units_per_hour": 4}) == {"units_per_hour": 4}


@pytest.mark.parametrize(
    ("toml", "match"),
    [
        ("[snowflake\n", "not valid TOML"),
        ("[other]\na = 1\n", "section is missing"),
        (VALID_SNOWFLAKE_TOML + "bogus = 1\n", "unknown key"),
        (VALID_SNOWFLAKE_TOML.replace("units_per_hour = 1", "units_per_hour = nan"), "finite number greater than 0"),
        (VALID_SNOWFLAKE_TOML.replace("units_per_hour = 1", "units_per_hour = inf"), "finite number greater than 0"),
        (VALID_SNOWFLAKE_TOML.replace("units_per_hour = 1", "units_per_hour = -1"), "finite number greater than 0"),
        (VALID_SNOWFLAKE_TOML.replace("units_per_hour = 1", "units_per_hour = 0"), "finite number greater than 0"),
        (VALID_SNOWFLAKE_TOML.replace("unit_price_usd = 2", "unit_price_usd = true"), "finite number greater than 0"),
        (VALID_SNOWFLAKE_TOML.replace("unit_price_usd = 2", 'unit_price_usd = "2"'), "finite number greater than 0"),
        (VALID_SNOWFLAKE_TOML.replace('price_source = "p"', 'price_source = "   "'), "non-empty string"),
    ],
)
def test_load_config_rejects_invalid_configs(monkeypatch, tmp_path, toml, match):
    _write_config(monkeypatch, tmp_path, toml)
    with pytest.raises(SystemExit, match=match):
        load_config("snowflake")


def test_load_config_accepts_valid_config(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    cfg = load_config("snowflake")
    assert cfg["units_per_hour"] == 1 and cfg["unit_price_usd"] == 2 and cfg["price_source"] == "p"


def test_example_config_parses_with_cloud_prices_commented_out():
    parsed = tomllib.loads((ROOT / "config/bench.example.toml").read_text("utf-8"))
    for platform in ("snowflake", "databricks", "fabric"):
        assert platform in parsed
        for key in ("units_per_hour", "unit_price_usd", "price_source"):
            assert key not in parsed[platform]


@pytest.mark.parametrize(("value", "ok"), [("false", True), ("true", True), ('"false"', False), ("0", False)])
def test_fabric_query_acceleration_must_be_a_boolean(monkeypatch, tmp_path, value, ok):
    _write_config(monkeypatch, tmp_path, f"{VALID_FABRIC_TOML}query_acceleration = {value}\n")
    if ok:
        assert load_config("fabric")["query_acceleration"] is (value == "true")
    else:
        with pytest.raises(SystemExit, match="query_acceleration"):
            load_config("fabric")


def test_unknown_design_is_refused():
    platform, _, _ = cli.open_platform("duckdb", 1_000_000)
    with pytest.raises(SystemExit, match="unknown design"):
        cli.pick_variants(platform, "baseline,typo")


@pytest.mark.parametrize("bad", ["0", "-1m", "-100", "100500", "1"])
def test_parse_orders_rejects_what_has_no_folder_name(bad):
    with pytest.raises(argparse.ArgumentTypeError):
        cli.parse_orders(bad)


def test_cli_rejects_invalid_workers_runs_and_timeout(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    with pytest.raises(SystemExit, match="workers"):
        cli.cmd_generate(cli.parser().parse_args(["generate", "--workers", "0"]))
    with pytest.raises(SystemExit, match="runs"):
        cli.cmd_run(cli.parser().parse_args(["run", "snowflake", "--yes", "--runs", "0"]))
    for bad in ("0", "-5"):
        with pytest.raises(SystemExit, match="timeout"):
            cli.cmd_run(cli.parser().parse_args(["run", "snowflake", "--yes", "--timeout", bad]))


def test_run_parser_accepts_timeout_and_resume():
    args = cli.parser().parse_args(["run", "snowflake", "--timeout", "30", "--resume", "s.context.json"])
    assert args.timeout == 30 and args.resume == "s.context.json"


def test_manifest_differences_is_symmetric(data):
    published = json.loads((data / "manifest.json").read_text("utf-8"))
    missing = copy.deepcopy(published)
    del missing["tables"]["products"]
    assert any("products" in msg for msg in cli.manifest_differences(missing, published))

    extra = copy.deepcopy(published)
    extra["tables"]["surprise"] = {"rows": 1}
    assert any("surprise" in msg for msg in cli.manifest_differences(extra, published))


def test_cmd_run_aborts_on_published_manifest_mismatch(monkeypatch, tmp_path, data):
    published = json.loads((data / "manifest.json").read_text("utf-8"))
    local = copy.deepcopy(published)
    local["tables"]["orders"]["fingerprint"] = "deadbeef"
    local_dir = tmp_path / "data" / "100k" / "parquet"
    local_dir.mkdir(parents=True)
    (local_dir / "manifest.json").write_text(json.dumps(local), encoding="utf-8")
    exp_dir = tmp_path / "results" / "expected" / "100k"
    exp_dir.mkdir(parents=True)
    (exp_dir / "manifest.json").write_text(json.dumps(published), encoding="utf-8")

    monkeypatch.setattr(cli, "data_folder", lambda _orders: tmp_path / "data" / "100k")
    monkeypatch.setattr(cli, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(cli.ExpectedAnswers, "load", lambda self, _q: (["a"], [(1,)]))
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    with pytest.raises(SystemExit, match="does not match"):
        cli.cmd_run(cli.parser().parse_args(["run", "snowflake", "--orders", "100k", "--yes", "--queries", "A1"]))


def test_cmd_collect_duckdb_exits_cleanly():
    with pytest.raises(SystemExit, match="inline"):
        cli.cmd_collect(cli.parser().parse_args(["collect", "duckdb"]))


def test_cmd_expected_handles_empty_rows_null_sum_and_writes_manifest(monkeypatch, tmp_path):
    monkeypatch.setattr(cli, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(cli, "read_manifest", lambda _o: {"seed": 1, "orders": 100_000, "chunks": 2, "tables": {}})
    monkeypatch.setattr(cli, "verify", lambda *_: [])

    class EmptyAdapter:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return None

        def execute(self, sql):
            if "M1.verify" in sql or "GROUP BY status" in sql:
                return SimpleNamespace(columns=["status", "order_id_sum"], rows=[("DELIVERED", None)], client_ms=1.0)
            return SimpleNamespace(columns=["a", "order_id_sum"], rows=[], client_ms=1.0)

    monkeypatch.setattr(
        cli,
        "open_platform",
        lambda *_: (SimpleNamespace(baseline="b", variants={"b": SimpleNamespace(schema="s")}), {}, EmptyAdapter()),
    )
    cli.cmd_expected(cli.parser().parse_args(["expected", "--orders", "100k"]))
    assert (tmp_path / "results/expected/100k/manifest.json").exists()
    assert not list((tmp_path / "results/expected/100k").glob("*.partial"))


def test_build_writes_failed_context_on_mid_script_error(tmp_path):
    from harness.sqlfiles import Platform, Variant

    class BoomAdapter:
        def __init__(self):
            self.n = 0

        def script_values(self):
            return {}

        def context(self):
            return {"engine_version": "Fake"}

        def execute(self, sql, tag=""):
            self.n += 1
            if self.n == 2:
                raise RuntimeError("boom")
            return SimpleNamespace(statement_id="s1", client_ms=5.0)

    variant = Variant("clustered", "s", script="clustered.sql")
    platform = Platform(
        "duckdb",
        "DuckDB",
        "baseline",
        "clustered",
        {"baseline": Variant("baseline", "b"), "clustered": variant},
    )
    with pytest.raises(RuntimeError, match="boom"):
        cli.build(BoomAdapter(), platform, variant, 100_000, {}, tmp_path)
    [ctx_path] = list(tmp_path.glob("build-*.context.json"))
    assert json.loads(ctx_path.read_text("utf-8"))["status"] == "failed"
    [failed] = read_csv(ctx_path.with_name(ctx_path.name.replace("context.json", "runs.csv")))[1:]
    assert failed["answer"] == "error" and failed["query_id"] == "S02" and failed["detail"].startswith("RuntimeError")


# --- Fakes for whole commands ---------------------------------------------------------------------------


class RecordingAdapter(Adapter):
    """Connects to nothing and writes down what the command asked for."""

    setup_warning = "caching goes off for everyone on {warehouse}"
    teardown_reminders = ("pause the capacity of {warehouse}",)

    def __init__(self, fail_on: str | None = None, state: str | None = None):
        super().__init__({})
        self.events, self.fail_on, self.state, self.history = [], fail_on, state, {}

    def connect(self):
        self.events.append("connect")

    def close(self): ...

    def upload(self, data, scale):
        self.events.append("upload")
        if self.fail_on == "upload":
            raise RuntimeError("PRIVATE holds other files")

    def explain(self, sql):
        self.events.append("explain")
        return "Scan PRIVATE", "txt"

    def context(self):
        self.events.append("context")
        return {"engine_version": "Fake 1"}

    def result_cache_is_off(self):
        return True

    def metrics(self, statement_ids, started_at):
        if started_at == "expired":
            raise RuntimeError("no history for PRIVATE")
        return {i: Metrics(server_ms=1.0) for i in statement_ids}

    def script_values(self):
        return {
            "files": "C:/Users/PRIVATE/data",
            "warehouse": "PRIVATE_WH",
            "database": "PRIVATE_DB",
            "credit_quota": "1",
        }

    def preflight(self, variants=()):
        self.events.append(f"preflight {','.join(v.name for v in variants)}".strip())
        if self.state:
            raise RuntimeError(self.state)

    def redact(self, text):
        return text.replace("PRIVATE", "[REDACTED]")

    def _run(self, sql, tag):
        self.events.append(sql)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("cannot open C:/Users/PRIVATE/data")
        return ["a"], [(1,)], tag


@pytest.fixture
def offline(monkeypatch, tmp_path):
    """Commands run against tmp_path, with a fake Snowflake whose data is always right."""
    adapter = RecordingAdapter()
    adapter.config = {"warehouse": "W"}
    platform = load_platform("snowflake", 100_000, {"database": "DB"})
    monkeypatch.setattr(cli, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(cli, "open_platform", lambda *_: (platform, dict(PRICES, warehouse="W"), adapter))
    monkeypatch.setattr(cli, "read_manifest", lambda _orders: {"chunks": 1, "tables": {}})
    monkeypatch.setattr(
        cli, "verify", lambda _adapter, schema, _manifest: adapter.events.append(f"verify {schema}") or []
    )
    monkeypatch.setattr(cli.ExpectedAnswers, "load", lambda *_: (["a"], [(1,)]))
    monkeypatch.setattr(cli.ExpectedAnswers, "check", lambda *_: None)
    return adapter


PRICES = {"units_per_hour": 1, "unit_price_usd": 2.0, "price_source": "p"}


def bench(*argv):
    args = cli.parser().parse_args([str(a) for a in argv])
    args.function(args)


# --- Building a design ----------------------------------------------------------------------------------

DUCK = Platform(
    "duckdb", "DuckDB", "baseline", "baseline", {"baseline": Variant("baseline", "private_schema", script="load.sql")}
)


def test_build_records_placeholder_names_and_never_private_values(tmp_path):
    cli.build(RecordingAdapter(), DUCK, DUCK.variants["baseline"], 100_000, {}, tmp_path)
    [log] = tmp_path.glob("*.runs.csv")
    rows = read_csv(log)
    assert rows[1]["detail"].startswith(
        "CREATE OR REPLACE TABLE ${schema}.orders AS SELECT * FROM read_parquet('${files}"
    )
    assert "PRIVATE" not in log.read_text("utf-8") and "private_schema" not in log.read_text("utf-8")


def test_build_context_exists_before_the_first_statement_and_a_failure_is_a_row(tmp_path):
    seen = []

    class Failing(RecordingAdapter):
        def _run(self, sql, tag):
            [path] = tmp_path.glob("*.context.json")
            seen.append(json.loads(path.read_text("utf-8"))["status"])
            return super()._run(sql, tag)

    with pytest.raises(RuntimeError, match="cannot open"):
        cli.build(Failing(fail_on=".customers "), DUCK, DUCK.variants["baseline"], 100_000, {}, tmp_path)
    assert seen == ["running"] * 3
    [log] = tmp_path.glob("*.runs.csv")
    assert [r["answer"] for r in read_csv(log)] == ["ok", "ok", "error"]
    assert "PRIVATE" not in log.read_text("utf-8")
    assert "| failed |" not in cli.build_summary(tmp_path / "none") and "failed" in cli.build_summary(tmp_path)


def test_build_runs_nothing_when_the_context_cannot_be_read(tmp_path):
    class NoContext(RecordingAdapter):
        def context(self):
            raise RuntimeError("no warehouse")

    adapter = NoContext()
    with pytest.raises(RuntimeError, match="no warehouse"):
        cli.build(adapter, DUCK, DUCK.variants["baseline"], 100_000, {}, tmp_path)
    assert adapter.events == [] and not list(tmp_path.iterdir())


# --- Adapter checks, warnings and redaction ------------------------------------------------------------------


def test_load_warns_before_setup_and_checks_the_platform_after_it(offline, capsys, tmp_path):
    bench("load", "snowflake", "--orders", "100k", "--yes", "--variants", "baseline", "--out", tmp_path / "raw")
    events = offline.events
    setup, preflight, upload = (events.index(e) for e in ("USE WAREHOUSE PRIVATE_WH", "preflight", "upload"))
    assert setup < preflight < upload
    assert "WARNING: caching goes off for everyone on W" in capsys.readouterr().out
    bench("load", "snowflake", "--yes", "--skip-setup", "--variants", "baseline", "--out", tmp_path / "raw2")
    assert "WARNING" not in capsys.readouterr().out


@pytest.mark.parametrize("command", ["load", "run", "plans"])
def test_a_platform_in_the_wrong_state_stops_the_command(offline, command, tmp_path):
    offline.state = "the size of PRIVATE is wrong"
    extra = ["--skip-setup"] if command == "load" else []
    with pytest.raises(SystemExit, match=r"^the size of \[REDACTED\] is wrong$"):
        bench(command, "snowflake", "--orders", "100k", "--yes", "--variants", "baseline", *extra)
    assert offline.events == ["connect", "preflight" if command == "load" else "preflight baseline"]


@pytest.mark.parametrize(
    ("fail_on", "match"),
    [("CREATE WAREHOUSE", r"^cannot open C:/Users/\[REDACTED\]"), ("upload", "holds other files$")],
)
def test_a_refusal_during_setup_or_upload_is_one_line(offline, fail_on, match):
    offline.fail_on = fail_on
    with pytest.raises(SystemExit, match=match):
        bench("load", "snowflake", "--orders", "100k", "--yes", "--variants", "baseline")


def test_plans_are_redacted_before_they_are_written(offline, tmp_path):
    bench("plans", "snowflake", "--orders", "100k", "--yes", "--variants", "baseline")
    assert offline.events[:2] == ["connect", "preflight baseline"]
    plans = list((tmp_path / "results/plans").rglob("*.txt"))
    assert len(plans) == 8 and {p.read_text("utf-8") for p in plans} == {"Scan [REDACTED]\n"}


FABRIC_TOML = (
    '[fabric]\nserver = "s"\nwarehouse = "w"\nlakehouse = "l"\nworkspace_id = "i"\nlakehouse_id = "i"\nregion = "r"\n'
    'capacity = "F4"\nunits_per_hour = 4\nunit_price_usd = 0.2\nprice_source = "p"\n'
)


def test_fabric_teardown_lists_statements_then_reminders(monkeypatch, tmp_path, capsys):
    _write_config(monkeypatch, tmp_path, FABRIC_TOML)
    adapter = RecordingAdapter()
    monkeypatch.setattr(cli.adapters, "create", lambda *_: adapter)
    with pytest.raises(SystemExit, match="nothing was removed"):
        bench("teardown", "fabric")
    output = capsys.readouterr().out
    assert output.index("DROP SCHEMA IF EXISTS clustered_1m") < output.index("REMINDER: pause the capacity of w")
    assert not adapter.events
    bench("teardown", "fabric", "--yes")
    assert "REMINDER: pause the capacity of w" in capsys.readouterr().out and len(adapter.events) == 15


@pytest.mark.parametrize("key", ["warehouse", "lakehouse"])
def test_fabric_teardown_names_a_missing_config_key(monkeypatch, tmp_path, key):
    lines = [line for line in FABRIC_TOML.splitlines() if not line.startswith(f"{key} =")]
    _write_config(monkeypatch, tmp_path, "\n".join(lines))
    monkeypatch.setattr(cli.adapters, "create", lambda *_: RecordingAdapter())
    with pytest.raises(SystemExit, match=rf"^\[fabric\].*needs.*{key}"):
        bench("teardown", "fabric")


def test_teardown_all_is_refused_when_ownership_is_unknown(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    adapter = RecordingAdapter()  # keeps the base class's verify_benchmark_owned
    monkeypatch.setattr(cli.adapters, "create", lambda *_: adapter)
    with pytest.raises(SystemExit, match="refusing"):
        bench("teardown", "snowflake", "--all", "--yes")
    assert adapter.events == ["connect"]


# --- Resuming from the command line -------------------------------------------------------------------------


@pytest.fixture
def stopped(offline, tmp_path, monkeypatch):
    """The context file of a session with one design, two queries and three rounds, stopped at the fourth run."""
    calls = []

    def stop(sql, tag):
        calls.append(sql)
        if len(calls) == 4:
            raise KeyboardInterrupt
        return ["a"], [(1,)], tag

    with monkeypatch.context() as patch:
        patch.setattr(offline, "_run", stop, raising=False)
        with pytest.raises(KeyboardInterrupt):
            bench(
                *RUN, "--queries", "A2,A1", "--variants", "baseline", "--runs", "3", "--timeout", "9", "--out", tmp_path
            )
    offline.events.clear()
    [path] = tmp_path.glob("snowflake-*.context.json")
    return path


RUN = ("run", "snowflake", "--orders", "100k", "--yes")


def test_options_left_out_on_resume_keep_their_values(offline, stopped):
    timeouts = []
    execute = offline.execute
    offline.execute = lambda sql, tag="", *, timeout_s=None: timeouts.append(timeout_s) or execute(sql, tag)
    bench(*RUN, "--resume", stopped)
    context = json.loads(stopped.read_text("utf-8"))
    assert context["status"] == "ok" and context["queries"] == ["A1", "A2"] and len(context["resumes"]) == 1
    rows = read_csv(stopped.with_name(stopped.name.replace("context.json", "runs.csv")))
    assert len(rows) == 3 + 2 + 5 and {r["variant"] for r in rows} == {"baseline"}
    assert set(timeouts) == {9}
    assert offline.events[:4] == ["connect", "preflight baseline", "context", "verify DB.baseline_100k"]


@pytest.mark.parametrize(
    ("extra", "match"),
    [
        (["--queries", "A1"], "queries"),
        (["--variants", "baseline,clustered"], "variants"),
        (["--runs", "7"], "measured_runs 3, not 7"),
        (["--timeout", "10"], "timeout_s 9, not 10"),
        (["--seed", "1000001"], "order_seed"),
        (["--orders", "1m"], "orders 100000, not 1000000"),
    ],
)
def test_a_different_option_is_refused_before_connecting(offline, stopped, extra, match):
    with pytest.raises(SystemExit, match=match):
        bench(*RUN, "--resume", stopped, *extra)
    assert not offline.events


def test_equal_options_are_accepted_on_resume(offline, stopped):
    bench(*RUN, "--resume", stopped, "--queries", "A2,A1", "--variants", "baseline", "--runs", "3", "--timeout", "9")
    assert json.loads(stopped.read_text("utf-8"))["status"] == "ok"
    with pytest.raises(SystemExit, match="nothing is pending"):
        bench(*RUN, "--resume", stopped)


def test_changed_hardware_is_refused_before_any_query(offline, stopped):
    offline.context = lambda: {"engine_version": "Fake 2"}
    with pytest.raises(SystemExit, match="engine_version was 'Fake 1' and is now 'Fake 2'"):
        bench(*RUN, "--resume", stopped)
    assert offline.events == ["connect", "preflight baseline"]


def test_a_changed_price_is_refused_before_connecting(offline, stopped, monkeypatch):
    monkeypatch.setitem(PRICES, "unit_price_usd", 3.0)
    platform = load_platform("snowflake", 100_000, {"database": "DB"})
    monkeypatch.setattr(cli, "open_platform", lambda *_: (platform, dict(PRICES), offline))
    with pytest.raises(SystemExit, match=r"unit_price_usd was 2\.0 and is now 3\.0"):
        bench(*RUN, "--resume", stopped)
    assert not offline.events


@pytest.mark.parametrize("name", ["missing.context.json", "text.context.json"])
def test_a_bad_resume_path_is_one_line(offline, tmp_path, name):
    (tmp_path / "text.context.json").write_text("not json", encoding="utf-8")
    with pytest.raises(SystemExit, match="cannot resume"):
        bench(*RUN, "--resume", tmp_path / name)
    assert not offline.events


# --- Collecting, charts and the report ------------------------------------------------------------------------


def _raw_session(raw, name, started_at):
    raw.mkdir(exist_ok=True)
    context = {"session": name, "platform": "snowflake", "started_at": started_at}
    (raw / f"{name}.context.json").write_text(json.dumps(context), encoding="utf-8")
    with CsvLog(raw / f"{name}.runs.csv", Run) as log:
        log.write(Run(f"{name}-0001", "baseline", "A1", "measured", 1, "", "s1", 1.0, 1, "ok", ""))


def test_collect_goes_on_after_a_session_that_fails(monkeypatch, tmp_path, capsys):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    monkeypatch.setattr(cli.adapters, "create", lambda *_: RecordingAdapter())
    raw = tmp_path / "raw"
    _raw_session(raw, "snowflake-1", "expired")
    _raw_session(raw, "snowflake-2", "2026-12-01T10:00:00+00:00")
    with pytest.raises(SystemExit, match="1 of 2 sessions were not collected: snowflake-1"):
        bench("collect", "snowflake", "--out", raw)
    assert (raw / "snowflake-2.metrics.csv").exists() and not (raw / "snowflake-1.metrics.csv").exists()
    assert "no history for [REDACTED]" in capsys.readouterr().out


def test_chart_skips_a_session_it_cannot_plot(monkeypatch, tmp_path, capsys):
    from harness import chart

    def draw(session, _path):
        if session.name == "first":
            raise chart.NothingToPlot("first: no plottable queries in session")

    monkeypatch.setattr(chart, "draw", draw)
    monkeypatch.setattr(cli, "RESULTS", tmp_path)
    monkeypatch.setattr(
        cli, "load_sessions", lambda _raw: [SimpleNamespace(name="first"), SimpleNamespace(name="second")]
    )
    bench("chart")
    output = capsys.readouterr().out
    assert "skipped first: no plottable" in output and "second.png" in output


def test_a_failed_report_write_keeps_the_old_summary(monkeypatch, tmp_path):
    monkeypatch.setattr(cli, "RESULTS", tmp_path)
    (tmp_path / "summary.md").write_text("old", encoding="utf-8")

    def full_disk(*_):
        raise OSError("disk full")

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", full_disk)
        with pytest.raises(OSError, match="disk full"):
            bench("report")
    assert (tmp_path / "summary.md").read_text("utf-8") == "old"
    bench("report")
    bench("report", "--check")


def test_output_that_the_console_cannot_encode_does_not_stop_a_command(monkeypatch):
    raw = io.BytesIO()
    monkeypatch.setattr(sys, "stdout", io.TextIOWrapper(raw, encoding="cp1252"))
    monkeypatch.setattr(sys, "stderr", io.StringIO())  # has no reconfigure()
    monkeypatch.setattr(sys, "argv", ["bench", "chart"])
    monkeypatch.setattr(cli, "cmd_chart", lambda _args: print("baseline → clustered"))
    cli.main()
    sys.stdout.flush()
    assert raw.getvalue().startswith(b"baseline \\u2192 clustered")


# --- Mistakes in what was asked for ---------------------------------------------------------------------------


def test_expected_answers_need_the_published_data(monkeypatch, tmp_path):
    folder = tmp_path / "expected" / "100k"
    folder.mkdir(parents=True)
    (folder / "manifest.json").write_text('{"chunks": 2, "tables": {}}', encoding="utf-8")
    monkeypatch.setattr(cli, "RESULTS", tmp_path)
    monkeypatch.setattr(cli, "read_manifest", lambda _orders: {"chunks": 3, "tables": {}})
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="does not match the published manifest"):
        bench("expected", "--orders", "100k")
    assert [p.name for p in folder.iterdir()] == ["manifest.json"]


def test_an_empty_table_is_a_difference(duck, data):
    manifest = json.loads((data / "manifest.json").read_text("utf-8"))
    duck.execute("CREATE SCHEMA IF NOT EXISTS emptied")
    for table in manifest["tables"]:
        duck.execute(f"CREATE OR REPLACE VIEW emptied.{table} AS SELECT * FROM baseline.{table} WHERE false")
    problems = cli.verify(duck, "emptied", manifest)
    assert any(p.startswith("emptied.orders: rows is 0, expected") for p in problems)
    assert any(p.startswith("emptied.orders: max_ts is None, expected") for p in problems)


def test_a_design_named_twice_runs_once_in_the_given_order():
    platform = load_platform("duckdb", 1_000_000, {})
    assert [v.name for v in cli.pick_variants(platform, "clustered,baseline,clustered")] == ["clustered", "baseline"]


def test_a_folder_of_another_size_is_refused(monkeypatch, tmp_path, data):
    monkeypatch.setattr(cli, "data_folder", lambda _orders: data.parent)
    assert cli.read_manifest(100_000)["orders"] == 100_000
    with pytest.raises(SystemExit, match="holds 100,000 orders, not the 100,500"):
        cli.read_manifest(100_500)


@pytest.mark.parametrize(("orders", "match"), [("99k", "at least 100,000"), ("101k", "multiple of 500")])
def test_an_order_count_that_cannot_be_generated_is_one_line(monkeypatch, tmp_path, orders, match):
    monkeypatch.setattr(cli, "data_folder", lambda _orders: tmp_path)
    with pytest.raises(SystemExit, match=match):
        bench("generate", "--orders", orders)


def test_generate_into_a_used_folder_is_one_line(monkeypatch, data):
    monkeypatch.setattr(cli, "data_folder", lambda _orders: data.parent)
    with pytest.raises(SystemExit, match="is not empty"):
        bench("generate", "--orders", "100k")


def test_databricks_timeout_limit_is_checked_before_connecting(monkeypatch, tmp_path):
    from harness.adapters.databricks import DatabricksAdapter

    _write_config(monkeypatch, tmp_path, VALID_DATABRICKS_TOML)
    monkeypatch.setattr(DatabricksAdapter, "connect", lambda _self: pytest.fail("connected"))
    with pytest.raises(SystemExit, match="at most 172800 seconds"):
        bench("run", "databricks", "--yes", "--timeout", 172_801)


def test_missing_expected_answers_are_one_line(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    monkeypatch.setattr(cli, "RESULTS", tmp_path)
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="run `bench expected` first"):
        bench("run", "snowflake", "--yes", "--queries", "A1")


# --- bench auto and bench publish -------------------------------------------------------------------------


@pytest.fixture
def steps(monkeypatch, tmp_path):
    """The commands that `auto` or `publish` would run, in a project without data."""
    seen = []
    monkeypatch.setattr(cli, "_step", lambda *argv: seen.append(argv))
    monkeypatch.setattr(cli, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(cli, "data_folder", lambda _orders: tmp_path / "data")
    monkeypatch.setattr(cli, "read_manifest", lambda _orders: {"chunks": 1, "tables": {}})
    return seen


def _auto(*argv):
    cli.cmd_auto(cli.parser().parse_args(["auto", *argv]))


def test_auto_does_every_step_that_is_missing(steps):
    _auto("duckdb", "--orders", "1m", "--runs", "1")
    assert [s[:2] for s in steps] == [
        ("generate", "--orders"),
        ("load", "duckdb"),
        ("expected", "--orders"),
        ("load", "duckdb"),
        ("run", "duckdb"),
    ]
    assert steps[-1][-2:] == ("--runs", "1") and str(cli.ROOT / "build") in steps[-1]
    for step in steps:
        cli.parser().parse_args(step)  # each one is a valid command


def test_auto_skips_data_and_answers_that_exist(steps, tmp_path, monkeypatch):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    names = ["manifest.json", *(f"{q}.parquet" for q in cli.QUERY_IDS)]
    for path in [tmp_path / "data/parquet/manifest.json", *(tmp_path / "results/expected/1m" / n for n in names)]:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"chunks": 1, "tables": {}}', encoding="utf-8")
    _auto("snowflake", "--yes")
    assert [s[:2] for s in steps] == [("load", "snowflake"), ("run", "snowflake")]
    assert all("--yes" in s and str(tmp_path / "results" / "raw") in s for s in steps)


def test_auto_asks_before_it_spends_or_generates_anything(steps, tmp_path, monkeypatch):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    with pytest.raises(SystemExit, match="add --yes"):
        _auto("snowflake")
    assert steps == []


def test_auto_refuses_a_bad_option_or_other_data_before_it_pays(steps, tmp_path, monkeypatch):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    with pytest.raises(SystemExit, match="--runs must be at least 1"):
        _auto("snowflake", "--yes", "--runs", "0")
    assert steps == []
    published = tmp_path / "results/expected/1m/manifest.json"
    published.parent.mkdir(parents=True)
    published.write_text('{"chunks": 2, "tables": {}}', encoding="utf-8")
    with pytest.raises(SystemExit, match="does not match the published manifest"):
        _auto("snowflake", "--yes")
    assert [s[0] for s in steps] == ["generate"]


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (RuntimeError("install 'ODBC Driver 18' for PRIVATE"), "cannot connect: install 'ODBC Driver 18'"),
        (ModuleNotFoundError("no pyodbc", name="pyodbc"), "--extra fabric"),
    ],
)
def test_a_platform_that_cannot_connect_is_one_line_and_does_not_stop_publish(
    monkeypatch, tmp_path, capsys, error, message
):
    class Unreachable(RecordingAdapter):
        def connect(self):
            raise error

    _write_config(monkeypatch, tmp_path, VALID_FABRIC_TOML)
    raw = tmp_path / "results" / "raw"
    raw.mkdir(parents=True)
    build = {"kind": "build", "platform": "fabric", "variants": {}, "orders": 1, "started_at": "2026-12-24"}
    (raw / "build-1.context.json").write_text(json.dumps(build), encoding="utf-8")
    CsvLog(raw / "build-1.runs.csv", Run).close()
    monkeypatch.setattr(cli, "RESULTS", tmp_path / "results")
    monkeypatch.setattr(cli.adapters, "create", lambda *_: Unreachable())
    with pytest.raises(SystemExit, match="without new metrics from: fabric"):
        bench("publish")
    output = capsys.readouterr().out
    assert message in output and "PRIVATE" not in output
    assert (tmp_path / "results" / "summary.md").exists()


def test_a_result_cache_that_is_on_is_one_line(offline, monkeypatch):
    monkeypatch.setattr(offline, "result_cache_is_off", lambda: False)
    with pytest.raises(SystemExit, match="result cache is on"):
        bench(*RUN)


def test_publish_collects_what_was_measured_and_reports_even_after_a_failure(steps, tmp_path, monkeypatch):
    raw = tmp_path / "results" / "raw"
    raw.mkdir(parents=True)
    for name in ("duckdb", "fabric", "snowflake"):
        (raw / f"{name}-1.context.json").write_text(json.dumps({"platform": name}), encoding="utf-8")

    def step(*argv):
        steps.append(argv)
        if argv == ("collect", "snowflake"):
            raise SystemExit("history is not ready")

    monkeypatch.setattr(cli, "_step", step)
    with pytest.raises(SystemExit, match="without new metrics from: snowflake"):
        cli.cmd_publish(cli.parser().parse_args(["publish"]))
    assert steps == [("collect", "snowflake"), ("collect", "fabric"), ("report",), ("chart",)]


# --- Common mistakes are one line ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("platform", "toml", "key"),
    [
        ("snowflake", VALID_SNOWFLAKE_TOML.replace('connection_name = "c"\n', ""), "connection_name"),
        ("fabric", VALID_FABRIC_TOML.replace('capacity = "F4"\n', ""), "capacity"),
        ("fabric", VALID_FABRIC_TOML.replace('lakehouse_id = "j"\n', ""), "lakehouse_id"),
        ("databricks", VALID_SNOWFLAKE_TOML.replace("[snowflake]", "[databricks]"), "unknown key"),
    ],
)
def test_a_missing_connection_key_is_named(monkeypatch, tmp_path, platform, toml, key):
    _write_config(monkeypatch, tmp_path, toml)
    with pytest.raises(SystemExit, match=key):
        load_config(platform)


def test_the_size_left_out_on_resume_keeps_its_value(offline, stopped):
    bench("run", "snowflake", "--yes", "--resume", stopped)
    assert json.loads(stopped.read_text("utf-8"))["status"] == "ok"


def test_a_failed_warmup_that_was_repeated_does_not_fail_the_command(offline, stopped):
    log = stopped.with_name(stopped.name.replace(".context.json", ".runs.csv"))
    lines = log.read_text("utf-8").splitlines(keepends=True)
    assert ",warmup,0," in lines[1] and ",ok," in lines[1]
    log.write_text("".join([lines[0], lines[1].replace(",ok,", ",error,"), *lines[2:]]), encoding="utf-8", newline="\n")
    bench(*RUN, "--resume", stopped)  # no SystemExit
    assert json.loads(stopped.read_text("utf-8"))["status"] == "ok"


def test_tables_that_are_not_loaded_are_one_line(offline, monkeypatch):
    def missing(*_):
        raise LookupError("no such table in PRIVATE")

    monkeypatch.setattr(cli, "verify", missing)
    with pytest.raises(SystemExit, match="run `bench load` first") as stop:
        bench(*RUN)
    assert "PRIVATE" not in str(stop.value)
    monkeypatch.setattr(offline, "explain", missing)
    monkeypatch.setattr(offline, "execute", missing)
    with pytest.raises(SystemExit, match="is it loaded"):
        bench("plans", "snowflake", "--orders", "100k", "--yes")


def test_a_session_that_stops_itself_is_one_line(offline, monkeypatch):
    def failing(*_args, **_options):
        raise LookupError("warehouse is gone")

    monkeypatch.setattr(offline, "execute", failing)
    with pytest.raises(SystemExit, match="stopped after 3 failures in a row"):
        bench(*RUN)


@pytest.mark.parametrize(("module", "message"), [("pyodbc", "--extra fabric"), ("matplotlib.pyplot", "--extra charts")])
def test_a_missing_optional_package_names_its_extra(monkeypatch, module, message):
    def command(_args):
        raise ModuleNotFoundError(f"No module named {module!r}", name=module)

    monkeypatch.setattr(cli, "cmd_chart", command)
    monkeypatch.setattr(cli.sys, "argv", ["bench", "chart"])
    with pytest.raises(SystemExit, match=message):
        cli.main()


def test_a_bug_with_an_import_is_not_hidden(monkeypatch):
    def command(_args):
        raise ModuleNotFoundError("No module named 'harness.typo'", name="harness.typo")

    monkeypatch.setattr(cli, "cmd_chart", command)
    monkeypatch.setattr(cli.sys, "argv", ["bench", "chart"])
    with pytest.raises(ModuleNotFoundError):
        cli.main()
