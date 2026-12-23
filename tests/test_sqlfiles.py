from __future__ import annotations

import re

import pytest
import sqlglot
from conftest import ORDERS
from sqlglot import exp

from harness.answers import difference
from harness.sqlfiles import (
    PLATFORMS,
    QUERY_IDS,
    ROOT,
    escape_sql_literal,
    load_platform,
    queries_hash,
    query_sql,
    render,
    scale_name,
    split_statements,
    template_statements,
    validate_identifier,
)

DIALECTS = {"snowflake": "snowflake", "databricks": "databricks", "fabric": "fabric"}


def test_split_ignores_semicolons_in_comments_and_strings():
    assert split_statements("-- a; b\nSELECT ';' AS x; -- tail\nSELECT 2") == ["SELECT ';' AS x", "SELECT 2"]


def test_split_refuses_an_open_string():
    with pytest.raises(ValueError):
        split_statements("SELECT 'oops;")


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("/* a; b */ SELECT 1", ["SELECT 1"]),
        ("/* it's */ SELECT 1", ["SELECT 1"]),
        ("SELECT /*+ BROADCAST(p) */ 1; SELECT 2", ["SELECT /*+ BROADCAST(p) */ 1", "SELECT 2"]),
        ("SELECT/*c*/1", ["SELECT 1"]),
        ("SELECT 'a\\';b'; SELECT 2", ["SELECT 'a\\';b'", "SELECT 2"]),
        ("SELECT 'a\\\\'; SELECT 2", ["SELECT 'a\\\\'", "SELECT 2"]),
        ("SELECT 'it''s; ok'; SELECT 2", ["SELECT 'it''s; ok'", "SELECT 2"]),
    ],
)
def test_split_handles_block_comments_hints_and_quote_escapes(sql, expected):
    assert split_statements(sql) == expected


def test_split_refuses_unclosed_block_comment():
    with pytest.raises(ValueError, match="unclosed block comment"):
        split_statements("SELECT 1 /* oops")


def test_a_missing_placeholder_is_an_error(tmp_path):
    (tmp_path / "x.sql").write_text("SELECT * FROM ${schema}.t", encoding="utf-8")
    with pytest.raises(KeyError):
        render(tmp_path / "x.sql")


def test_scale_names():
    assert [scale_name(n) for n in (100_000_000, 1_000_000, 100_000)] == ["100m", "1m", "100k"]


@pytest.mark.parametrize("bad", ["", "a;b", "a'b", "a--b", "a]b", "a b", "1abc"])
def test_validate_identifier_rejects_unsafe_values(bad):
    with pytest.raises(ValueError):
        validate_identifier(bad, "schema")


def test_escape_sql_literal_doubles_quotes():
    assert escape_sql_literal("o'brien''s") == "o''brien''''s"


def test_render_rejects_unsafe_identifiers_but_allows_files_and_quota(tmp_path):
    script = tmp_path / "s.sql"
    script.write_text("SELECT '${files}', ${credit_quota} FROM ${schema}.t", encoding="utf-8")
    assert render(script, schema="safe_schema", files="/a/my data/b''c", credit_quota="10")
    with pytest.raises(ValueError):
        render(script, schema="bad; DROP TABLE x", files="/a/b", credit_quota="10")


def test_duckdb_platform_allows_filesystem_database_path():
    loaded = load_platform("duckdb", ORDERS, {"database": r"C:\tmp\my dir\bench.duckdb"})
    assert loaded.name == "duckdb"


def test_render_allows_hyphenated_identifiers_for_fabric_only():
    assert render(ROOT / "platforms/fabric/setup.sql", warehouse="my-wh", files="")
    with pytest.raises(ValueError):
        render(ROOT / "platforms/snowflake/setup.sql", database="D", warehouse="my-wh", credit_quota="10")


@pytest.mark.parametrize("platform", DIALECTS)
@pytest.mark.parametrize("query", QUERY_IDS)
def test_cloud_sql_gives_the_expected_answer_when_translated(platform, query, duck, expected):
    """Translate each cloud dialect to DuckDB and run it.

    This catches mistakes in the SQL we wrote. It is not proof that the platform itself agrees: `bench run`
    checks that on the real service.
    """

    def run(name):
        [tree] = sqlglot.parse(query_sql(platform, name, "baseline"), read=DIALECTS[platform])
        assert not list(tree.find_all(exp.Command)), "sqlglot could not parse this statement"
        return duck.execute(tree.sql(dialect="duckdb"))

    if query == "M1":
        for sql in render(ROOT / "queries/duckdb/M1.setup.sql", schema="baseline"):
            duck.execute(sql)
        run("M1")
        query_result = run("M1.verify")
    else:
        query_result = run(query)
    assert difference(query_result.columns, query_result.rows, *expected[query]) is None


def test_databricks_counts_calendar_days():
    """DATEDIFF on Databricks timestamps counts whole 24-hour periods, so W2 must compare dates."""
    assert "DATEDIFF(DAY, CAST(previous_ts AS DATE), CAST(order_ts AS DATE))" in query_sql("databricks", "W2", "s")


def test_join_hints_are_the_only_change():
    for variant in ("broadcast_join", "shuffle_join"):
        for query in ("J1", "J2"):
            hinted = query_sql("databricks", query, "s", variant)
            assert "/*+" in hinted
            plain = " ".join(re.sub(r"/\*\+.*?\*/", "", hinted).split())
            assert plain == " ".join(query_sql("databricks", query, "s").split())


@pytest.mark.parametrize("platform", PLATFORMS)
def test_platform_files_are_complete(platform):
    values = {k: k for k in ("database", "warehouse", "catalog", "lakehouse", "credit_quota", "files")}
    loaded = load_platform(platform, ORDERS, values)
    assert {loaded.baseline, loaded.tuned} <= set(loaded.variants)
    for variant in loaded.variants.values():
        assert variant.compare_to is None or variant.compare_to in loaded.variants
        if variant.script:
            assert render(ROOT / "platforms" / platform / variant.script, **values, schema="s", baseline="b")
    for name in ("setup", "teardown"):
        path = ROOT / "platforms" / platform / f"{name}.sql"
        if path.exists():
            assert render(path, **values, scale="100k")
    for query in (*QUERY_IDS, "M1.verify"):
        assert query_sql(platform, query, "s")
    assert render(ROOT / "queries" / platform / "M1.setup.sql", schema="s")


@pytest.mark.parametrize(
    "script", sorted((ROOT / "platforms").glob("*/*.sql")), ids=lambda p: f"{p.parent.name}-{p.stem}"
)
def test_template_statements_match_the_rendered_ones(script):
    names = ("schema", "baseline", "database", "warehouse", "catalog", "scale", "files", "credit_quota", "lakehouse")
    values = {name: "Private1" for name in names} | {"scale": "1m"}
    rendered, templates = render(script, **values), template_statements(script)
    assert len(rendered) == len(templates) and "Private1" not in " ".join(templates)
    for name, value in values.items():
        templates = [statement.replace(f"${{{name}}}", value) for statement in templates]
    assert templates == rendered


def test_queries_hash_follows_the_texts_that_run():
    config = {"catalog": "c"}
    variants = load_platform("databricks", 1_000_000, config).variants
    other_scale = load_platform("databricks", 100_000_000, {"catalog": "d"}).variants
    base = queries_hash("databricks", [variants["baseline"]], ["J1", "M1"])
    assert base == queries_hash("databricks", [other_scale["baseline"]], ["J1", "M1"])
    assert base != queries_hash("databricks", [variants["baseline"]], ["J1"])
    hinted = [queries_hash("databricks", [variants[name]], ["J1"]) for name in ("broadcast_join", "shuffle_join")]
    assert hinted[0] != hinted[1]
