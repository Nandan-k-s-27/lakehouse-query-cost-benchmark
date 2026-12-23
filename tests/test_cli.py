from __future__ import annotations

import argparse
import copy
import json
import tomllib
from types import SimpleNamespace

import pytest

from harness import cli
from harness.config import load_config, public_context
from harness.sqlfiles import ROOT, render

VALID_SNOWFLAKE_TOML = (
    '[snowflake]\nconnection_name = "c"\ndatabase = "D"\nwarehouse = "W"\n'
    'units_per_hour = 1\nunit_price_usd = 2\nprice_source = "p"\n'
)


def _write_config(monkeypatch, tmp_path, text: str) -> None:
    config = tmp_path / "bench.toml"
    config.write_text(text, encoding="utf-8")
    monkeypatch.setenv("BENCH_CONFIG", str(config))


class _NoConnectAdapter:
    label = "Fake"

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
        '[fabric]\nserver = "s"\nwarehouse = "w"\nlakehouse = "l"\n'
        'units_per_hour = 4\nunit_price_usd = 0.2\nprice_source = "p"\n',
    )
    monkeypatch.setattr(cli.adapters, "create", lambda *_: _NoConnectAdapter())
    with pytest.raises(SystemExit, match="--all is not supported"):
        cli.cmd_teardown(cli.parser().parse_args(["teardown", "fabric", "--all"]))


def test_teardown_all_calls_verify_benchmark_owned_before_execute(monkeypatch, tmp_path):
    _write_config(monkeypatch, tmp_path, VALID_SNOWFLAKE_TOML)
    events = []

    class FakeAdapter:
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
    prices = 'units_per_hour = 4\nunit_price_usd = 0.2\nprice_source = "p"\n'
    _write_config(monkeypatch, tmp_path, f"[fabric]\n{prices}query_acceleration = {value}\n")
    if ok:
        assert load_config("fabric")["query_acceleration"] is (value == "true")
    else:
        with pytest.raises(SystemExit, match="query_acceleration"):
            load_config("fabric")


def test_unknown_design_is_refused():
    platform, _, _ = cli.open_platform("duckdb", 1_000_000)
    with pytest.raises(SystemExit, match="unknown design"):
        cli.pick_variants(platform, "baseline,typo")


@pytest.mark.parametrize("bad", ["0", "-1m", "-100"])
def test_parse_orders_rejects_non_positive(bad):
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
