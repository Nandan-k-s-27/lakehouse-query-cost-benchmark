from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from generator.generate import CONTROL_KEY, generate
from harness import adapters
from harness.sqlfiles import ROOT, load_platform, query_sql, render

ORDERS = 100_000


@pytest.fixture(autouse=True)
def outside_ci(monkeypatch):
    """The harness refuses cloud work when CI is set, and these tests use fake clouds. Guard tests set it themselves."""
    monkeypatch.delenv("CI", raising=False)


@pytest.fixture(scope="session")
def data(tmp_path_factory) -> Path:
    folder = tmp_path_factory.mktemp("data") / "parquet"
    generate(folder, ORDERS, chunks=2, workers=1)
    return folder


@pytest.fixture(scope="session")
def tables(data) -> dict[str, list[dict]]:
    return {name: pq.read_table(data / name).to_pylist() for name in CONTROL_KEY}


@pytest.fixture(scope="session")
def duck(data):
    """A DuckDB adapter with both designs loaded."""
    config = {"database": str(data.parent / "bench.duckdb"), "memory_limit": "500MB", "threads": 2}
    platform = load_platform("duckdb", ORDERS, config)
    with adapters.create("duckdb", config) as adapter:
        adapter.upload(data, "100k")
        for variant in platform.variants.values():
            for sql in render(
                ROOT / "platforms/duckdb" / variant.script,
                **adapter.script_values(),
                schema=variant.schema,
                baseline="baseline",
            ):
                adapter.execute(sql)
        yield adapter


def answer(adapter, query: str, schema: str = "baseline"):
    """Columns and rows of one query, including the merge and its check."""
    if query == "M1":
        for sql in render(ROOT / "queries/duckdb/M1.setup.sql", schema=schema):
            adapter.execute(sql)
        adapter.execute(query_sql("duckdb", "M1", schema))
        query = "M1.verify"
    result = adapter.execute(query_sql("duckdb", query, schema))
    return result.columns, result.rows


@pytest.fixture(scope="session")
def expected(duck) -> dict[str, tuple[list[str], list[tuple]]]:
    from harness.sqlfiles import QUERY_IDS

    return {query: answer(duck, query) for query in QUERY_IDS}
