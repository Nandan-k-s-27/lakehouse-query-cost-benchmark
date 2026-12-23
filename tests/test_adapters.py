"""The cloud adapters against fake drivers. This proves the requests and the parsing, not the services."""

from __future__ import annotations

import sys
from types import ModuleType, SimpleNamespace

import pytest

from harness.adapters.databricks import DatabricksAdapter
from harness.adapters.fabric import FabricAdapter
from harness.adapters.snowflake import SnowflakeAdapter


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
                if isinstance(reply, Exception):
                    raise reply
                columns, self.rows = reply
                self.description = [(c,) for c in columns]
                return


def attach(adapter, script):
    log = []
    adapter._db = SimpleNamespace(cursor=lambda: Cursor(script, log), close=lambda: None)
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
    (tmp_path / "my data" / "orders").mkdir(parents=True)
    log = attach(snowflake, {})
    snowflake.upload(tmp_path / "my data", "1m")
    assert log[0][0].startswith("PUT 'file://") and "/my data/orders/*.parquet'" in log[0][0]
    assert "@DB.files.parquet/1m/orders/" in log[0][0]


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
    attach(fabric, {"exec_requests_history": (["label"], [("r1", 2000, 3_600_000, 0, 12.5), ("r2", 5, None, 2, None)])})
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

    log = attach(fabric, {"exec_requests_history": (["label"], [("r1", None, None, None, None)])})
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


# --- Shared helpers, timeout, cancel, redaction, DuckDB -------------------------------------------------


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
    from harness.adapters.base import redact_secrets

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

    assert base._retry_idempotent(flaky, attempts=3, base_delay=0.01) == "ok"
    assert attempts["n"] == 3

    calls = {"n": 0}

    def permanent():
        calls["n"] += 1
        raise ValueError("syntax error")

    with pytest.raises(ValueError, match="syntax error"):
        base._retry_idempotent(permanent, attempts=3, base_delay=0.01)
    assert calls["n"] == 1


def test_duckdb_explain_uses_non_executing_explain_for_dml_and_cancel(duck):
    seen = []

    class SpyDB:
        def execute(self, sql):
            seen.append(sql)
            return SimpleNamespace(fetchall=lambda: [("k", "plan text")])

        def interrupt(self):
            seen.append("INTERRUPT")

    saved = duck._db
    duck._db = SpyDB()
    try:
        assert duck.explain("-- note\nMERGE INTO t USING s ON 1=1")[1] == "txt"
        assert seen[-1].startswith("EXPLAIN ") and not seen[-1].startswith("EXPLAIN ANALYZE")
        assert duck.explain("SELECT 1")[1] == "txt"
        assert seen[-1].startswith("EXPLAIN ANALYZE ")
        duck.cancel()
        assert "INTERRUPT" in seen
    finally:
        duck._db = saved


def test_snowflake_timeout_forwarding_and_cancel(snowflake):
    seen = {}

    class TimeoutCursor(Cursor):
        def execute(self, sql, *params, **kwargs):
            seen.update(kwargs)
            return super().execute(sql, *params)

    log = []
    snowflake._db = SimpleNamespace(
        cursor=lambda: TimeoutCursor({}, log), cancel=lambda: log.append(("CANCEL", ())), close=lambda: None
    )
    snowflake.execute("SELECT 1", timeout_s=42)
    assert seen["timeout"] == 42
    snowflake.cancel("q-123")
    assert "SYSTEM$CANCEL_QUERY" in log[-1][0]
    snowflake.cancel()
    assert ("CANCEL", ()) in log


def test_databricks_cancel_and_redacted_dbu_error(databricks, capsys):
    cancelled = []
    databricks._client = SimpleNamespace(
        statement_execution=SimpleNamespace(cancel_execution=lambda sid: cancelled.append(sid))
    )
    databricks.cancel("stmt-9")
    assert cancelled == ["stmt-9"]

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
