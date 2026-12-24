"""The cloud adapters against fake drivers. This proves the requests and the parsing, not the services."""

from __future__ import annotations

import _thread
import json
import sys
import threading
import time
from types import ModuleType, SimpleNamespace

import pytest

from harness.adapters import base
from harness.adapters.base import Adapter, redact_secrets
from harness.adapters.databricks import DatabricksAdapter
from harness.adapters.duckdb import DuckDBAdapter
from harness.adapters.fabric import FabricAdapter
from harness.adapters.snowflake import SnowflakeAdapter
from harness.collect import collect
from harness.records import CsvLog, Run
from harness.sqlfiles import ROOT, Variant, render


class Cursor:
    """Replies with the first script entry whose key appears in the statement."""

    def __init__(self, script, log):
        self.script, self.log, self.description, self.rows = script, log, None, []
        self.sfqid = self.query_id = "statement-1"

    def __enter__(self):
        return self

    def __exit__(self, *_): ...
    def close(self): ...
    def nextset(self):
        return False

    def fetchall(self):
        return self.rows

    def execute(self, sql, *params):
        self.log.append((sql, params))
        for key, reply in self.script.items():
            if key in sql:
                if isinstance(reply, BaseException):
                    raise reply
                columns, self.rows = reply
                self.description = [(c,) for c in columns]
                return


def attach(adapter, script):
    log = []
    adapter._db = SimpleNamespace(
        cursor=lambda: Cursor(script, log), close=lambda: None, account=None, user=None, host=None
    )
    return log


# --- Snowflake ------------------------------------------------------------------------------------------


@pytest.fixture
def snowflake():
    adapter = SnowflakeAdapter({"connection_name": "bench", "database": "DB", "warehouse": "WH"})
    adapter._warehouse = "WH"
    return adapter


def test_snowflake_connects_with_the_result_cache_off(monkeypatch):
    connector, package, seen = ModuleType("snowflake.connector"), ModuleType("snowflake"), {}
    package.connector = connector

    def connect(**options):
        seen.update(options)
        return SimpleNamespace(cursor=lambda: Cursor({"SHOW WAREHOUSES": (["name"], [("WH",)])}, []))

    connector.connect = connect
    monkeypatch.setitem(sys.modules, "snowflake", package)
    monkeypatch.setitem(sys.modules, "snowflake.connector", connector)
    SnowflakeAdapter({"connection_name": "bench", "warehouse": "WH"}).connect()
    assert seen == {"connection_name": "bench", "session_parameters": {"USE_CACHED_RESULT": False, "TIMEZONE": "UTC"}}


@pytest.mark.parametrize(("value", "off"), [("false", True), ("true", False)])
def test_snowflake_asks_whether_the_cache_is_off(snowflake, value, off):
    attach(snowflake, {"SHOW PARAMETERS": (["key", "value"], [("USE_CACHED_RESULT", value)])})
    assert snowflake.result_cache_is_off() is off


def test_snowflake_metrics(snowflake):
    log = attach(
        snowflake,
        {
            "query_history": (
                ["query_id"],
                [("a", 1500, 200, 10_000, 3, 10, 0, 0.0004), ("cached", 0, 20, 0, 0, 0, 0, None)],
            )
        },
    )
    found = snowflake.metrics(["a", "cached"], "2026-12-23T10:00:00+00:00")
    assert (found["a"].server_ms, found["a"].files_skipped, found["a"].metered_units) == (1500, 7, 0.0004)
    assert found["cached"].from_cache and not found["a"].from_cache
    sql, params = log[0]
    assert sql.count("%s") == 3 == len(params[0])


def test_snowflake_upload_quotes_the_local_path(snowflake, tmp_path):
    folder = tmp_path / "my d'ata" / "orders"
    folder.mkdir(parents=True)
    (folder / "a.parquet").write_bytes(b"x")
    log = attach(snowflake, {})
    snowflake.upload(tmp_path / "my d'ata", "1m")
    put = log[-1][0]
    assert put.startswith("PUT 'file://") and "/my d\\'ata/orders/a.parquet'" in put
    assert "@DB.files.parquet/1m/orders/" in put


def test_snowflake_exact_warehouse_match_and_verify_ownership(snowflake):
    attach(
        snowflake,
        {
            "SHOW WAREHOUSES": (
                ["name", "comment"],
                [("QUERYXCOST_BENCH_WH", "other"), ("QUERY_COST_BENCH_WH", "lakehouse-query-cost-benchmark")],
            )
        },
    )
    snowflake._warehouse = "QUERY_COST_BENCH_WH"
    assert snowflake._find_object("WAREHOUSES", "QUERY_COST_BENCH_WH")["comment"] == "lakehouse-query-cost-benchmark"

    attach(
        snowflake,
        {
            "SHOW DATABASES": (["name", "comment"], [("DB", "wrong")]),
            "SHOW WAREHOUSES": (["name", "comment"], [("QUERY_COST_BENCH_WH", "wrong")]),
        },
    )
    with pytest.raises(RuntimeError, match="refusing full teardown"):
        snowflake.verify_benchmark_owned()

    attach(
        snowflake,
        {"SHOW DATABASES": (["name", "comment"], [("DB", None)]), "SHOW WAREHOUSES": (["name", "comment"], [])},
    )
    with pytest.raises(RuntimeError, match="refusing full teardown"):
        snowflake.verify_benchmark_owned()

    attach(
        snowflake,
        {
            "SHOW DATABASES": (["name", "comment"], [("DB", "lakehouse-query-cost-benchmark")]),
            "SHOW WAREHOUSES": (["name", "comment"], []),
        },
    )
    snowflake.verify_benchmark_owned()


def test_snowflake_metrics_empty_batching_and_none_fields(snowflake):
    log = attach(snowflake, {})
    assert snowflake.metrics([], "2026-12-23T10:00:00+00:00") == {}
    assert not log

    ids = [f"q{i}" for i in range(205)]
    log = attach(snowflake, {"query_history": (["query_id"], [("q0", None, None, None, None, None, 0, None)])})
    found = snowflake.metrics(ids, "2026-12-23T10:00:00+00:00")
    assert len(log) == 2
    assert found["q0"].server_ms is None and found["q0"].compile_ms is None
    assert found["q0"].from_cache is None and found["q0"].metered_units is None


def test_snowflake_upload_overwrites_size_mismatch_and_skips_match(snowflake, tmp_path):
    folder = tmp_path / "orders"
    folder.mkdir()
    same = folder / "a.parquet"
    same.write_bytes(b"1234")
    diff = folder / "b.parquet"
    diff.write_bytes(b"123456")
    log = attach(
        snowflake,
        {"LIST": (["name", "size"], [("parquet/1m/orders/a.parquet", 4), ("parquet/1m/orders/b.parquet", 99)])},
    )
    snowflake.upload(tmp_path, "1m")
    puts = [sql for sql, _ in log if sql.startswith("PUT ")]
    assert len(puts) == 1 and "b.parquet" in puts[0] and "OVERWRITE = TRUE" in puts[0]


# --- Databricks -----------------------------------------------------------------------------------------


@pytest.fixture
def databricks():
    adapter = DatabricksAdapter({"warehouse_id": "w", "catalog": "main"})
    adapter._warehouse_id = "w"
    return adapter


def history(monkeypatch, adapter, pages):
    pytest.importorskip("databricks.sdk")
    from databricks.sdk.service.sql import ListQueriesResponse, QueryInfo, QueryMetrics

    calls = []

    def listing(**options):
        calls.append(options)
        rows, token = pages[len(calls) - 1]
        return ListQueriesResponse(
            res=[
                QueryInfo(
                    query_id=i,
                    is_final=final,
                    metrics=QueryMetrics(
                        execution_time_ms=900,
                        compilation_time_ms=50,
                        read_files_count=2,
                        pruned_files_count=8,
                        read_bytes=5,
                        spill_to_disk_bytes=0,
                        result_from_cache=False,
                    ),
                )
                for i, final in rows
            ],
            next_page_token=token,
            has_next_page=bool(token),
        )

    adapter._client = SimpleNamespace(query_history=SimpleNamespace(list=listing))
    return calls


def test_databricks_metrics_follow_pages_and_fall_back_to_the_second_cost_table(monkeypatch, databricks, capsys):
    calls = history(monkeypatch, databricks, [([("a", True)], "next"), ([("b", True), ("c", False)], None)])
    attach(
        databricks,
        {
            "system.billing.attributed_cost": PermissionError("no access"),
            "billing_by_principal": (["statement_id", "dbu"], [("a", 0.02)]),
        },
    )
    found = databricks.metrics(["a", "b", "c"], "2026-12-23T10:00:00+00:00")
    assert set(found) == {"a", "b"}  # c is still running
    assert (found["a"].files_read, found["a"].files_skipped, found["a"].metered_units) == (2, 8, 0.02)
    assert found["b"].metered_units is None
    assert [c["page_token"] for c in calls] == [None, "next"]
    assert "not readable" in capsys.readouterr().out


@pytest.mark.parametrize(("value", "off"), [("false", True), ("true", False)])
def test_databricks_asks_whether_the_cache_is_off(databricks, value, off):
    attach(databricks, {"SET use_cached_result": (["key", "value"], [("use_cached_result", value)])})
    assert databricks.result_cache_is_off() is off


def test_databricks_dbu_empty_batching_quoting_early_return_and_errors(databricks):
    log = attach(databricks, {})
    assert databricks._dbu([], "2026-12-23T10:00:00+00:00") == {}
    assert not log

    ids = [f"s'{i}" for i in range(55)]
    log = attach(databricks, {"system.billing.attributed_cost": (["statement_id", "dbu"], [])})
    assert databricks._dbu(ids, "2026-12-23T10:00:00+00:00") == {}
    assert len(log) == 2  # 50 + 5 batched, did NOT fall back to second table after readable 0-row reply
    assert "s''0" in log[0][0] and "system.billing_by_principal" not in log[0][0]

    attach(databricks, {"system.billing.attributed_cost": RuntimeError("network timeout")})
    with pytest.raises(RuntimeError, match="network timeout"):
        databricks._dbu(["a"], "2026-12-23T10:00:00+00:00")


def test_databricks_metrics_preserves_none_from_cache(monkeypatch, databricks):
    pytest.importorskip("databricks.sdk")
    from databricks.sdk.service.sql import ListQueriesResponse, QueryInfo, QueryMetrics

    databricks._client = SimpleNamespace(
        query_history=SimpleNamespace(
            list=lambda **_: ListQueriesResponse(
                res=[
                    QueryInfo(
                        query_id="a", is_final=True, metrics=QueryMetrics(execution_time_ms=100, result_from_cache=None)
                    )
                ],
                has_next_page=False,
                next_page_token=None,
            )
        )
    )
    attach(databricks, {"system.billing.attributed_cost": (["statement_id", "dbu"], [])})
    found = databricks.metrics(["a"], "2026-12-23T10:00:00+00:00")
    assert found["a"].from_cache is None


# --- Fabric ---------------------------------------------------------------------------------------------


@pytest.fixture
def fabric():
    return FabricAdapter({"warehouse": "wh", "capacity": "F4"})


def test_fabric_labels_what_accepts_a_label(fabric):
    log = attach(fabric, {})
    ids = [
        fabric.execute(sql, "run-1").statement_id
        for sql in (
            "SELECT 1",
            "WITH x AS (SELECT 1 AS a) SELECT a FROM x",
            "MERGE INTO t USING s ON 1=1",
            "CREATE TABLE a WITH (CLUSTER BY (b)) AS SELECT * FROM c",
            "DROP TABLE a",
            "COPY INTO a FROM 'b'",
        )
    ]
    assert ids == ["run-1"] * 4 + ["", ""]
    assert all(sql.endswith("\nOPTION (LABEL = 'run-1');") for sql, _ in log[:4])
    assert "OPTION" not in log[4][0] + log[5][0]


def test_fabric_merge_always_ends_with_a_semicolon(fabric):
    log = attach(fabric, {})
    fabric.execute("MERGE INTO t USING s ON 1=1")
    assert log[0][0].endswith(";")


@pytest.mark.parametrize(("value", "off"), [(0, True), (1, False)])
def test_fabric_asks_whether_the_cache_is_off(fabric, value, off):
    attach(fabric, {"is_result_set_caching_on": (["x"], [(value,)])})
    assert fabric.result_cache_is_off() is off


def test_fabric_metrics_turn_vcore_time_into_cu_hours(fabric):
    fabric.config["query_acceleration"] = False
    rows = [("r1", 2000, 3_600_000, 0, 0, 12.5), ("r2", 5, None, 2, 0, None)]
    attach(fabric, {"exec_requests_history": (["label"], rows)})
    found = fabric.metrics(["r1", "r2"], "")
    assert found["r1"].metered_units == pytest.approx(0.538)  # one vCore for one hour
    assert found["r1"].bytes_scanned == 12_500_000
    assert found["r2"].from_cache and found["r2"].metered_units is None


def test_fabric_plan_mode_is_switched_off_after_an_error(fabric):
    log = attach(fabric, {"SELECT": RuntimeError("bad query")})
    with pytest.raises(RuntimeError, match="bad query"):
        fabric.explain("SELECT 1")
    assert log[-1][0] == "SET SHOWPLAN_XML OFF"


def test_fabric_explain_preserves_original_error_when_off_fails(fabric):
    attach(fabric, {"SELECT": RuntimeError("query failed"), "SET SHOWPLAN_XML OFF": RuntimeError("conn dead")})
    with pytest.raises(RuntimeError, match="query failed"):
        fabric.explain("SELECT 1")


def test_fabric_odbc_escape_and_token_refresh(monkeypatch):
    from harness.adapters import fabric as fabric_mod

    assert fabric_mod._odbc_escape("a};b") == "{a}};b}"
    adapter = FabricAdapter({"server": "srv};x", "warehouse": "wh", "capacity": "F4"})
    tokens = iter([SimpleNamespace(token="tok1", expires_on=100), SimpleNamespace(token="tok2", expires_on=5000)])
    opened, closed = [], []
    adapter._credential = SimpleNamespace(get_token=lambda _scope: next(tokens))
    adapter._token_expires_on = 0
    monkeypatch.setattr(fabric_mod.time, "time", lambda: 1000)

    def open_conn(tok):
        opened.append(tok)
        return SimpleNamespace(close=lambda: closed.append(tok))

    monkeypatch.setattr(adapter, "_open_connection", open_conn)
    adapter._ensure_token()
    adapter._ensure_token()
    assert opened == ["tok1", "tok2"] and closed == ["tok1"]


def test_fabric_labelling_handles_comments_semicolons_views_literals_and_tags(fabric):
    log = attach(fabric, {})
    assert fabric.execute("-- leading\n/* block */\nSELECT 1;", "t'1").statement_id == "t'1"
    assert log[-1][0].endswith("SELECT 1\nOPTION (LABEL = 't''1');")
    assert fabric.execute("CREATE VIEW v AS SELECT 1", "t2").statement_id == ""
    assert fabric.execute("DROP TABLE 'AS SELECT'", "t3").statement_id == ""
    assert fabric.execute("SELECT 1 -- as select", "t4").statement_id == "t4"


def test_fabric_metrics_empty_none_coalesce_and_time_filter(fabric):
    log = attach(fabric, {})
    assert fabric.metrics([], "2026-12-23T10:00:00+00:00") == {}
    assert not log

    log = attach(fabric, {"exec_requests_history": (["label"], [("r1", None, None, None, None, None)])})
    found = fabric.metrics(["r1"], "2026-12-23T10:00:00+00:00")
    sql, params = log[0]
    assert "COALESCE(data_scanned_remote_storage_mb, 0)" in sql
    assert "submit_time >= CAST(? AS DATETIME2(6))" in sql
    assert params == ("2026-12-23 09:00:00", "r1")
    assert found["r1"].server_ms is None and found["r1"].from_cache is None

    log = attach(fabric, {"exec_requests_history": (["label"], [])})
    fabric.metrics(["r1"], "2026-12-23T15:30:00+05:30")
    assert log[0][1] == ("2026-12-23 09:00:00", "r1")
    log = attach(fabric, {"exec_requests_history": (["label"], [])})
    fabric.metrics(["r1"], "2026-12-23T10:00:00Z")
    assert log[0][1] == ("2026-12-23 09:00:00", "r1")


# --- Shared helpers, timeout, redaction, DuckDB -------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "secret"),
    [
        ("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc", "eyJhbGciOiJIUzI1NiJ9.abc"),
        ("https://x?sig=supersecret&se=2026", "supersecret"),
        ("AccountKey=abc123==;EndpointSuffix=core", "abc123=="),
        ("SharedAccessSignature=sv=2022;other=1", "sv=2022"),
        ("PWD=mySecretPass;UID=u", "mySecretPass"),
        ("Password=otherSecret;User=u", "otherSecret"),
        ("access_token=tok_abc_123&expires=1", "tok_abc_123"),
        ("token=tok_xyz_999&a=1", "tok_xyz_999"),
        ("err dapi0123456789abcdef01234567", "dapi0123456789abcdef01234567"),
    ],
)
def test_redact_secrets_masks_known_patterns(raw, secret):
    redacted = redact_secrets(raw)
    assert secret not in redacted and "[REDACTED]" in redacted


def test_retry_idempotent_retries_transient_only(monkeypatch):
    from harness.adapters import base

    monkeypatch.setattr(base.time, "sleep", lambda _s: None)
    attempts = {"n": 0}

    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise TimeoutError("429 throttle")
        return "ok"

    assert base.retry_idempotent(flaky, attempts=3, base_delay=0.01) == "ok"
    assert attempts["n"] == 3

    calls = {"n": 0}

    def permanent():
        calls["n"] += 1
        raise ValueError("syntax error")

    with pytest.raises(ValueError, match="syntax error"):
        base.retry_idempotent(permanent, attempts=3, base_delay=0.01)
    assert calls["n"] == 1


def test_duckdb_explain_uses_non_executing_explain_for_dml(duck):
    seen = []

    class SpyDB:
        def execute(self, sql):
            seen.append(sql)
            return SimpleNamespace(description=None, fetchall=lambda: [("k", "plan text")])

    saved = duck._db
    duck._db = SpyDB()
    try:
        assert duck.explain("-- note\nMERGE INTO t USING s ON 1=1")[1] == "txt"
        assert seen[-1].startswith("EXPLAIN ") and not seen[-1].startswith("EXPLAIN ANALYZE")
        assert duck.explain("SELECT 1")[1] == "txt"
        assert seen[-1].startswith("EXPLAIN ANALYZE ")
    finally:
        duck._db = saved


def test_snowflake_timeout_forwarding(snowflake):
    seen = {}

    class TimeoutCursor(Cursor):
        def execute(self, sql, *params, **kwargs):
            seen.update(kwargs)
            return super().execute(sql, *params)

    log = []
    snowflake._db = SimpleNamespace(cursor=lambda: TimeoutCursor({}, log), close=lambda: None)
    snowflake.execute("SELECT 1", timeout_s=42)
    assert seen["timeout"] == 42


def test_databricks_redacted_dbu_error(databricks, capsys):
    secret = "dapi0123456789abcdef01234567"
    attach(
        databricks,
        {
            "system.billing.attributed_cost": PermissionError(f"permission denied for {secret}"),
            "system.billing_by_principal": (["statement_id", "dbu"], []),
        },
    )
    databricks._dbu(["a"], "2026-12-23T10:00:00+00:00")
    out = capsys.readouterr().out
    assert secret not in out and "[REDACTED]" in out


def test_fabric_timeout_save_restore_redaction_and_single_list_upload(monkeypatch, fabric, tmp_path):
    secret = "superSecretPwd"
    state = {"timeout": 12, "during": None}

    class TimeoutCursor:
        description = None

        def execute(self, sql, *params):
            state["during"] = fabric._db.timeout
            raise RuntimeError(f"login failed PWD={secret}")

        def nextset(self):
            return False

        def close(self):
            pass

    fabric._db = SimpleNamespace(timeout=12, cursor=lambda: TimeoutCursor(), close=lambda: None)
    with pytest.raises(RuntimeError) as excinfo:
        fabric.execute("SELECT 1", timeout_s=33)
    assert state["during"] == 33 and fabric._db.timeout == 12
    assert secret not in str(excinfo.value) and "[REDACTED]" in str(excinfo.value)

    # Single-list upload + context manager close
    (tmp_path / "orders").mkdir()
    (tmp_path / "orders" / "a.parquet").write_bytes(b"1234")
    (tmp_path / "orders" / "b.parquet").write_bytes(b"123456")
    calls = {"list": 0, "upload": [], "closed": False}

    class FakeFS:
        def get_paths(self, path, recursive=False):
            calls["list"] += 1
            return [SimpleNamespace(name="lh/Files/bench/1m/orders/a.parquet", content_length=4, is_directory=False)]

        def get_file_client(self, path):
            return SimpleNamespace(upload_data=lambda *_a, **_k: calls["upload"].append(path))

    class FakeDL:
        def __init__(self, *_a, **_k):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_):
            calls["closed"] = True

        def get_file_system_client(self, _ws):
            return FakeFS()

    azure_mod = ModuleType("azure")
    core_mod = ModuleType("azure.core")
    exc_mod = ModuleType("azure.core.exceptions")
    exc_mod.ResourceNotFoundError = FileNotFoundError
    monkeypatch.setitem(sys.modules, "azure", azure_mod)
    monkeypatch.setitem(sys.modules, "azure.core", core_mod)
    monkeypatch.setitem(sys.modules, "azure.core.exceptions", exc_mod)
    monkeypatch.setitem(sys.modules, "azure.storage", ModuleType("azure.storage"))
    mod = ModuleType("azure.storage.filedatalake")
    mod.DataLakeServiceClient = FakeDL
    monkeypatch.setitem(sys.modules, "azure.storage.filedatalake", mod)
    fabric.config.update({"workspace_id": "ws", "lakehouse_id": "lh"})
    fabric._credential = object()
    fabric.upload(tmp_path, "1m")
    assert calls["list"] == 1 and calls["closed"] is True
    assert len(calls["upload"]) == 1 and calls["upload"][0].endswith("b.parquet")


# --- Timeouts and interrupts ----------------------------------------------------------------------------


def test_adapters_have_no_cancel():
    """Each adapter stops its own statement when an interrupt unwinds through it."""
    for kind in (Adapter, DuckDBAdapter, SnowflakeAdapter, DatabricksAdapter, FabricAdapter):
        assert not hasattr(kind, "cancel")


def test_databricks_timeout_is_set_and_reset_around_the_statement(databricks):
    log = attach(databricks, {"BROKEN": RuntimeError("syntax error")})
    databricks.execute("SELECT 1", timeout_s=30)
    with pytest.raises(RuntimeError, match="syntax error"):
        databricks.execute("BROKEN", timeout_s=30)
    databricks.execute("SELECT 2")
    around = ["SET STATEMENT_TIMEOUT = 30", "RESET STATEMENT_TIMEOUT"]
    assert [sql for sql, _ in log] == [
        around[0],
        "SELECT 1",
        around[1],
        around[0],
        "BROKEN",
        around[1],
        "SELECT 2",
    ]


def test_databricks_timeout_statements_are_not_measured(databricks):
    class SlowSet(Cursor):
        def execute(self, sql, *params):
            if "STATEMENT_TIMEOUT" in sql:
                time.sleep(0.2)
            super().execute(sql, *params)

    databricks._db = SimpleNamespace(cursor=lambda: SlowSet({}, []))
    assert databricks.execute("SELECT 1", timeout_s=30).client_ms < 150


@pytest.mark.parametrize("bad", [0, -1, 172_801, 1.5, True])
def test_databricks_refuses_a_timeout_it_cannot_set(databricks, bad):
    log = attach(databricks, {})
    with pytest.raises(ValueError, match="172800"):
        databricks.execute("SELECT 1", timeout_s=bad)
    assert not log


def test_databricks_failed_reset_keeps_the_result_and_is_repeated(databricks):
    script = {"RESET": RuntimeError("busy")}
    log = attach(databricks, script)
    databricks.execute("SELECT 1", timeout_s=30)
    script.clear()
    databricks.execute("SELECT 2")
    assert [sql for sql, _ in log][-2:] == ["RESET STATEMENT_TIMEOUT", "SELECT 2"]


@pytest.mark.parametrize(("error", "cancels"), [(KeyboardInterrupt(), 1), (RuntimeError("bad"), 0)])
def test_databricks_cancels_once_before_closing_on_interrupt(databricks, error, cancels):
    events = []

    class SpyCursor(Cursor):
        def cancel(self):
            events.append("cancel")
            raise RuntimeError("cancel failed")  # must not hide the interrupt

        def __exit__(self, *_):
            events.append("close")

    databricks._db = SimpleNamespace(cursor=lambda: SpyCursor({"SELECT": error}, []))
    with pytest.raises(type(error)):
        databricks.execute("SELECT 1")
    assert events == ["cancel"] * cancels + ["close"]


@pytest.fixture
def local(tmp_path):
    with DuckDBAdapter({"database": str(tmp_path / "t.duckdb"), "threads": 1}) as adapter:
        yield adapter


def test_duckdb_timeout_stops_the_query_and_leaves_the_connection_usable(local):
    endless = "SELECT COUNT(*) FROM range(10000000) a, range(100000) b WHERE hash(a.range + b.range) % 7 = 1"
    before, started = threading.active_count(), time.monotonic()
    with pytest.raises(TimeoutError, match="timed out after 1 s"):
        local.execute(endless, timeout_s=1)
    assert time.monotonic() - started < 20
    assert threading.active_count() == before
    assert local.execute("SELECT 1", timeout_s=5).rows == [(1,)]
    assert threading.active_count() == before


class BlockingCursor:
    """Blocks in execute, as ODBC does, until another thread cancels it."""

    description = None

    def __init__(self, events):
        self.events, self.cancelled = events, threading.Event()

    def execute(self, sql, *params):
        self.events.append(("execute", threading.current_thread() is threading.main_thread()))
        self.cancelled.wait(20)
        self.events.append("stopped")
        raise RuntimeError("operation cancelled")

    def cancel(self):
        self.events.append("cancel")
        self.cancelled.set()

    def close(self):
        self.events.append("close")


def interrupt_when_waiting(monkeypatch, events):
    """Raise KeyboardInterrupt in the main thread's join, where a signal handler would raise it."""
    real = threading.Thread.join

    def join(self, timeout=None):
        if ("execute", False) in events and "interrupted" not in events:
            events.append("interrupted")
            raise KeyboardInterrupt
        real(self, timeout)

    monkeypatch.setattr(threading.Thread, "join", join)


def test_fabric_interrupt_cancels_and_waits_for_the_statement(monkeypatch, fabric):
    events = []
    fabric._db = SimpleNamespace(timeout=7, cursor=lambda: BlockingCursor(events), close=lambda: events.append("db"))
    interrupt_when_waiting(monkeypatch, events)
    with pytest.raises(KeyboardInterrupt):
        fabric.execute("SELECT 1", timeout_s=30)
    assert events == [("execute", False), "interrupted", "cancel", "stopped", "close"]
    assert fabric._db.timeout == 7
    fabric.close()
    assert events[-1] == "db"


def test_an_interrupt_in_the_instant_a_statement_starts_still_cancels_it(monkeypatch, fabric):
    events = []
    fabric._db = SimpleNamespace(cursor=lambda: BlockingCursor(events), close=lambda: None)
    real = threading.Thread.start

    def start(self):
        real(self)
        raise KeyboardInterrupt

    monkeypatch.setattr(threading.Thread, "start", start)
    with pytest.raises(KeyboardInterrupt):
        fabric.execute("SELECT 1")
    assert "cancel" in events and events[-1] == "close"


def test_an_interrupt_before_the_thread_runs_means_the_statement_never_starts(monkeypatch, fabric):
    events, held = [], []
    fabric._db = SimpleNamespace(cursor=lambda: BlockingCursor(events), close=lambda: None)
    real = threading.Thread.start

    def start(self):
        held.append(self)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, "start", start)
        with pytest.raises(KeyboardInterrupt):
            fabric.execute("SELECT 1")
    real(held[0])  # the operating system starts it only now
    held[0].join(5)
    assert events == ["close"]


def test_fabric_leaves_a_statement_that_will_not_stop(monkeypatch, fabric):
    """Closing a handle that another thread is still using can crash the driver."""
    events, release = [], threading.Event()

    class Stuck(BlockingCursor):
        def execute(self, sql, *params):
            self.events.append(("execute", False))
            release.wait(20)

        def nextset(self):
            return False

    monkeypatch.setattr(base, "CANCEL_WAIT_SECONDS", 0.3)
    fabric._db = SimpleNamespace(cursor=lambda: Stuck(events), close=lambda: events.append("db"))
    interrupt_when_waiting(monkeypatch, events)
    with pytest.raises(KeyboardInterrupt):
        fabric.execute("SELECT 1")
    fabric.close()
    release.set()
    assert "cancel" in events and "close" not in events and "db" not in events


def test_a_finished_statement_does_not_wait_for_the_next_check(fabric):
    attach(fabric, {"SELECT": (["a"], [(1,)])})
    times = []
    for _ in range(50):
        started = time.perf_counter()
        fabric.execute("SELECT 1")
        times.append((time.perf_counter() - started) * 1000)
    assert sorted(times)[25] < base.JOIN_SECONDS * 1000 / 2  # waiting a whole step would take at least twice as long


@pytest.mark.parametrize("name", ["local", "fabric"])
def test_a_slow_thread_switch_is_not_part_of_the_measured_time(monkeypatch, request, name):
    adapter = request.getfixturevalue(name)
    if name == "fabric":
        attach(adapter, {"SELECT": (["a"], [(1,)])})
    adapter.execute("SELECT 1")
    real = threading.Thread.start

    def start(self):
        time.sleep(0.3)
        real(self)
        time.sleep(0.3)

    monkeypatch.setattr(threading.Thread, "start", start)
    assert 0 < adapter.execute("SELECT 1").client_ms < 200


def test_an_interrupt_stops_a_duckdb_query_at_once(local):
    """Repeated, because DuckDB on its own drops most interrupts and finishes the query."""
    endless = "SELECT COUNT(*) FROM range(10000000) a, range(100000) b WHERE hash(a.range + b.range) % 7 = 1"
    for _ in range(4):
        started = time.monotonic()
        timer = threading.Timer(0.3, _thread.interrupt_main)
        timer.start()
        with pytest.raises(KeyboardInterrupt):
            local.execute(endless)
        timer.join()
        assert time.monotonic() - started < 15
        assert local.execute("SELECT 1").rows == [(1,)]


# --- Checks before billable work ------------------------------------------------------------------------

OURS = "lakehouse-query-cost-benchmark"
WAREHOUSE_COLUMNS = ["name", "size", "comment", "resource_monitor"]


def warehouse(size="X-Small", comment=OURS, monitor="WH_MONITOR"):
    return WAREHOUSE_COLUMNS, [("WH", size, comment, monitor)]


def test_other_platforms_have_nothing_to_check(fabric, databricks, local):
    for adapter in (fabric, databricks, local):
        assert adapter.preflight() is None
        assert adapter.preflight([Variant("baseline", "s")]) is None


@pytest.mark.parametrize(
    ("reply", "match"),
    [
        (warehouse(comment=""), "comment"),
        (warehouse(comment="finance"), "comment"),
        (warehouse(size="Large"), "Large"),
        ((WAREHOUSE_COLUMNS, []), "does not exist"),
    ],
)
def test_snowflake_preflight_refuses_the_wrong_warehouse(snowflake, reply, match):
    attach(snowflake, {"SHOW WAREHOUSES": reply})
    with pytest.raises(RuntimeError, match=match):
        snowflake.preflight()


@pytest.mark.parametrize("monitor", [None, "null", ""])
def test_snowflake_preflight_warns_without_a_monitor(snowflake, capsys, monitor):
    """An admin may have run setup.sql, and this role may not see monitors. So it warns and carries on."""
    log = attach(snowflake, {"SHOW WAREHOUSES": warehouse(monitor=monitor)})
    snowflake.preflight()
    assert "resource monitor" in capsys.readouterr().out
    assert all(sql.startswith("SHOW") for sql, _ in log)
    attach(snowflake, {"SHOW WAREHOUSES": warehouse()})
    snowflake.preflight()
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize(
    ("rows", "ok"), [([("ORDERS", 100)], True), ([("ORDERS", "100")], True), ([("ORDERS", 40)], False), ([], False)]
)
def test_snowflake_preflight_waits_for_search_optimization(snowflake, rows, ok):
    script = {"SHOW WAREHOUSES": warehouse(), "SHOW TABLES": (["name", "search_optimization_progress"], rows)}
    log = attach(snowflake, script)
    variants = [Variant("baseline", "DB.baseline_1m"), Variant("search_optimization", "DB.search_optimization_1m")]
    snowflake.preflight(variants[:1])
    assert not any("SHOW TABLES" in sql for sql, _ in log)
    if ok:
        snowflake.preflight(variants)
    else:
        with pytest.raises(RuntimeError, match="search_optimization_progress"):
            snowflake.preflight(variants)
    assert log[-1][0] == "SHOW TABLES LIKE 'ORDERS' IN SCHEMA DB.search_optimization_1m"


def test_snowflake_setup_applies_a_changed_quota_to_its_own_monitor_only(snowflake, capsys):
    snowflake.config["credit_quota"] = 25
    statements = render(ROOT / "platforms/snowflake/setup.sql", **snowflake.script_values())
    [alter] = [sql for sql in statements if sql.startswith("ALTER RESOURCE MONITOR")]
    assert alter == "ALTER RESOURCE MONITOR WH_MONITOR SET CREDIT_QUOTA = 25"

    log = attach(snowflake, {"SHOW WAREHOUSES": warehouse()})
    snowflake.execute(alter)
    assert log[-1][0] == alter

    log = attach(snowflake, {"SHOW WAREHOUSES": warehouse(monitor="COMPANY_MONITOR")})
    snowflake.execute(alter)
    assert alter not in [sql for sql, _ in log] and "quota" in capsys.readouterr().out

    log = attach(snowflake, {"SHOW WAREHOUSES": warehouse(comment="finance")})
    with pytest.raises(RuntimeError, match="comment"):
        snowflake.execute(alter)
    assert alter not in [sql for sql, _ in log]


@pytest.mark.parametrize(
    ("rows", "ok"), [([], True), ([(OURS,)], True), ([(None,)], False), ([("team files",)], False)]
)
def test_databricks_verify_ownership_reads_the_schema_comment(databricks, rows, ok):
    log = attach(databricks, {"information_schema.schemata": (["comment"], rows)})
    if ok:
        databricks.verify_benchmark_owned()
    else:
        with pytest.raises(RuntimeError, match="refusing full teardown"):
            databricks.verify_benchmark_owned()
    assert "bench_files" in log[0][0] and "main" in log[0][0]


def test_ownership_that_cannot_be_confirmed_is_refused(fabric):
    with pytest.raises(RuntimeError, match="refusing"):
        fabric.verify_benchmark_owned()


def test_fabric_warnings_and_reminders(fabric, snowflake):
    names = {"warehouse": "wh", "lakehouse": "lh"}
    assert "every user" in fabric.setup_warning.format(**names) and "dedicated" in fabric.setup_warning
    reminders = "\n".join(fabric.teardown_reminders).format(**names)
    assert "Files/bench" in reminders and "capacity" in reminders
    assert "ALTER DATABASE [wh] SET RESULT_SET_CACHING ON;" in reminders
    assert snowflake.setup_warning is None and snowflake.teardown_reminders == ()


def test_fabric_teardown_needs_only_the_scale():
    assert render(ROOT / "platforms/fabric/teardown.sql", scale="1m")


# --- Uploads --------------------------------------------------------------------------------------------


@pytest.fixture
def two_tables(tmp_path):
    for name in ("customers", "orders"):
        (tmp_path / name).mkdir()
        (tmp_path / name / "a.parquet").write_bytes(b"1234")
    return tmp_path


def test_snowflake_refuses_unexpected_remote_files_before_uploading(snowflake, two_tables):
    names = ["parquet/1m/orders/a.parquet", "parquet/1m/orders/old.parquet", "parquet/1m/orders/x/a.parquet"]
    log = attach(snowflake, {"1m/orders/": (["name", "size"], [(name, 4) for name in names])})
    with pytest.raises(RuntimeError, match=r"orders/old\.parquet, orders/x/a\.parquet"):
        snowflake.upload(two_tables, "1m")
    assert all(sql.startswith("LIST") for sql, _ in log)


def test_databricks_refuses_unexpected_remote_files_before_uploading(databricks, two_tables):
    uploads = []
    remote = {"orders": ["a.parquet", "old.parquet", "_SUCCESS"], "customers": []}
    databricks._client = SimpleNamespace(
        files=SimpleNamespace(
            create_directory=lambda _path: None,
            list_directory_contents=lambda path: [
                SimpleNamespace(name=name, file_size=4) for name in remote[path.rsplit("/", 1)[1]]
            ],
            upload_from=lambda path, *_a, **_k: uploads.append(path),
        )
    )
    with pytest.raises(RuntimeError, match=r"orders/old\.parquet") as error:
        databricks.upload(two_tables, "1m")
    assert not uploads and "_SUCCESS" not in str(error.value)
    remote["orders"].remove("old.parquet")
    databricks.upload(two_tables, "1m")
    assert [path.rsplit("/", 2)[1] for path in uploads] == ["customers"]


def test_fabric_refuses_unexpected_remote_files_before_uploading(monkeypatch, fabric, two_tables):
    datalake = pytest.importorskip("azure.storage.filedatalake")
    uploads = []

    class FakeService:
        def __init__(self, *_a, **_k): ...
        def __enter__(self):
            return self

        def __exit__(self, *_): ...
        def get_file_system_client(self, _workspace):
            return self

        def get_paths(self, path, recursive):
            names = ["a.parquet", "old.parquet"] if path.endswith("orders") else []
            return [SimpleNamespace(name=f"{path}/{n}", content_length=4, is_directory=False) for n in names]

        def get_file_client(self, path):
            return SimpleNamespace(upload_data=lambda *_a, **_k: uploads.append(path))

    monkeypatch.setattr(datalake, "DataLakeServiceClient", FakeService)
    fabric.config.update({"workspace_id": "ws", "lakehouse_id": "lh"})
    with pytest.raises(RuntimeError, match=r"orders/old\.parquet"):
        fabric.upload(two_tables, "1m")
    assert not uploads


# --- Redaction ------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "secret"),
    [
        ('{"access_token": "tok_abc_123", "expires_in": 3600}', "tok_abc_123"),
        ('{"client_secret":"s3cr3t~value"}', "s3cr3t~value"),
        ('{\\"password\\": \\"hunter two\\"}', "hunter two"),
        ('{"password": "a\\"b c"}', "b c"),
        ('{"token": "tok_xyz_999"}', "tok_xyz_999"),
        ("password: hunter2", "hunter2"),
        ("client_secret=abc~123", "abc~123"),
        ("Authorization: Basic YTpi", "YTpi"),
        ("sent header Basic dXNlcjpwYXNzd29yZA==", "dXNlcjpwYXNzd29yZA"),
        ("Server=s;PWD={my;pa ss}}word};UID=u", "pa ss"),
        ("PWD={cut off he", "off he"),
        ("PWD='two words';UID=u", "two words"),
        ("Login failed for user jane.doe+x@example.co.uk.", "jane.doe"),
        ("tenant 72f988bf-86f1-41af-91ab-2d7cd011db47 not found", "72f988bf"),
        ("GET https://b.example/f?X-Amz-Signature=0a1b2c&X-Amz-Date=1", "0a1b2c"),
        ("GET https://b.example/f?X-Amz-Credential=AKIAEXAMPLE%2F2026", "AKIAEXAMPLE"),
        ("GET https://b.example/f?X-Goog-Signature=0a1b2c", "0a1b2c"),
        ("GET https://b.example/f?AWSAccessKeyId=AKIAEXAMPLE&Signature=x%2Fy", "AKIAEXAMPLE"),
        ('{"signature": "0a1b2c"}', "0a1b2c"),
        ("rejected eyJhbGciOiJub25l.eyJzdWIiOiJ4In0.c2ln", "eyJ"),
        ('{"password": "abc\\', "abc"),
        ('{"password": "abc\\\ndef"}', "def"),
    ],
)
def test_redact_secrets_masks_more_forms(raw, secret):
    redacted = redact_secrets(raw)
    assert secret not in redacted and "[REDACTED]" in redacted
    assert redact_secrets(redacted) == redacted


@pytest.mark.parametrize(
    "text",
    [
        "SQL compilation error: syntax error line 1 at position 7 unexpected token: 'FROM'",
        "Object 'DB.BASELINE_1M.ORDERS' does not exist or not authorized. SELECT a FROM @DB.files.parquet/1m/orders/",
        "Password authentication failed. Basic authentication is not supported; basic requirements apply",
        "Conversion failed when converting '2025-12-30 05:29:59.000000' in SUM(CAST(quantity AS BIGINT))",
        "SELECT @@VERSION, DATEADD(HOUR, -1, '2026-12-23T10:00:00+00:00'::TIMESTAMP_TZ)",
    ],
)
def test_redact_secrets_leaves_ordinary_errors_alone(text):
    assert redact_secrets(text) == text


def test_redact_is_fast_on_long_text():
    started = time.perf_counter()
    redact_secrets("a" * 200_000 + " " + "ab.cd-" * 30_000)
    assert time.perf_counter() - started < 2


def test_adapters_mask_their_own_private_values(databricks, snowflake):
    fabric = FabricAdapter(
        {
            "server": "abc123xyz.datawarehouse.fabric.microsoft.com",
            "warehouse": "wh",
            "workspace_id": "my-workspace",
            "lakehouse_id": "lh",
        }
    )
    text = fabric.redact("cannot open ABC123XYZ.datawarehouse.fabric.microsoft.com,1433 for my-workspace; see lh, wh")
    assert text == "cannot open [REDACTED],1433 for [REDACTED]; see lh, wh"
    assert fabric.redact("host abc123xyz") == "host [REDACTED]"

    databricks._warehouse_id = databricks.config["warehouse_id"] = "0123456789abcdef"
    databricks._host = "adb-12345.6.azuredatabricks.net"
    text = databricks.redact("https://adb-12345.6.azuredatabricks.net/sql/1.0/warehouses/0123456789abcdef in main")
    assert text == "https://[REDACTED]/sql/1.0/warehouses/[REDACTED] in main"

    snowflake._db = SimpleNamespace(account="myorg-acct1", user="JANEDOE", host="myorg-acct1.snowflakecomputing.com")
    text = snowflake.redact("JANEDOE at myorg-acct1.snowflakecomputing.com (MYORG-ACCT1) cannot use WH; password=x")
    assert text == "[REDACTED] at [REDACTED] ([REDACTED]) cannot use WH; password=[REDACTED]"
    assert SnowflakeAdapter({"warehouse": "WH"}).redact("no connection yet") == "no connection yet"


def test_fabric_errors_hide_the_server_name():
    fabric = FabricAdapter({"server": "abc123xyz.datawarehouse.fabric.microsoft.com", "warehouse": "wh"})
    attach(fabric, {"SELECT": ValueError("no route to abc123xyz.datawarehouse.fabric.microsoft.com")})
    with pytest.raises(ValueError, match=r"no route to \[REDACTED\]"):
        fabric.execute("SELECT 1")


# --- Other fixes ----------------------------------------------------------------------------------------


def test_databricks_literals_escape_backslashes():
    from harness.adapters.databricks import _sql_literal

    assert _sql_literal("a\\' OR 1=1") == "'a\\\\'' OR 1=1'"


def test_fabric_explain_never_changes_connection_between_on_and_off(monkeypatch, fabric):
    """A token refresh opens a new connection. There SHOWPLAN is off, and the statement would really run."""
    from harness.adapters import fabric as fabric_mod

    connections, clock = [], iter(range(1000, 100_000, 1000))
    monkeypatch.setattr(fabric_mod.time, "time", lambda: next(clock))
    fabric._credential = SimpleNamespace(get_token=lambda _scope: SimpleNamespace(token="t", expires_on=0))

    def open_connection(_token):
        connections.append([])
        log = connections[-1]
        return SimpleNamespace(cursor=lambda: Cursor({"SELECT": (["plan"], [("<xml/>",)])}, log), close=lambda: None)

    monkeypatch.setattr(fabric, "_open_connection", open_connection)
    assert fabric.explain("SELECT 1") == ("<xml/>", "sqlplan")
    assert [[sql for sql, _ in log] for log in connections] == [
        ["SET SHOWPLAN_XML ON", "SELECT 1", "SET SHOWPLAN_XML OFF"]
    ]


def test_a_saved_fabric_cost_is_removed_when_it_turns_out_wrong(fabric, tmp_path):
    session = "fabric-20261224T000000Z"
    path = tmp_path / f"{session}.context.json"
    path.write_text(json.dumps({"session": session, "started_at": "2026-12-24T00:00:00+00:00"}), encoding="utf-8")
    with CsvLog(tmp_path / f"{session}.runs.csv", Run) as log:
        for n in (1, 2):
            log.write(Run(f"r{n}", "baseline", "A1", "measured", n, "x", f"r{n}", 1.0, 1, "ok", ""))
    first, second = ("r1", 2000, 3_600_000, 0, 0, 1.0), ("r2", 2000, 3_600_000, 0, 1, 1.0)

    def collected(rows, setting):
        fabric.config["query_acceleration"] = setting
        attach(fabric, {"exec_requests_history": (["label"], rows)})
        _, timed, metered = collect(fabric, path)
        return timed, metered

    assert collected([first], False) == (1, 1)  # the accelerated statement is not in the history yet
    assert collected([first], True) == (1, 0)  # only the setting says so, and a setting can be corrected
    assert collected([first], False) == (1, 1)
    assert collected([first, second], False) == (2, 0)
    assert collected([first], False) == (2, 0)  # the proof has left the history, but is remembered
    assert collected([], True) == (2, 0)  # the history has expired, but the setting alone decides


@pytest.mark.parametrize(
    ("setting", "accelerated", "reported", "message"),
    [
        (False, 0, True, ""),
        (False, None, True, ""),
        (False, 1, False, "accelerated"),
        (True, 0, False, "query_acceleration"),
        (None, 0, False, "query_acceleration"),
    ],
)
def test_fabric_reports_a_cost_only_without_query_acceleration(fabric, capsys, setting, accelerated, reported, message):
    if setting is not None:
        fabric.config["query_acceleration"] = setting
    rows = [("r1", 2000, 3_600_000, 0, accelerated, 1.0), ("r2", 2000, 3_600_000, 0, 0, 1.0)]
    log = attach(fabric, {"exec_requests_history": (["label"], rows)})
    found = fabric.metrics(["r1", "r2"], "2026-12-23T10:00:00+00:00")
    assert "is_accelerated" in log[0][0]
    # Once acceleration is on in a workspace, every query there is billed at the higher rate.
    assert [found[r].metered_units is not None for r in ("r1", "r2")] == [reported, reported]
    assert found["r1"].server_ms == 2000
    output = capsys.readouterr().out
    assert message in output and bool(output) is bool(message)
