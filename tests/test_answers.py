"""The expected answers are recomputed here in plain Python, so DuckDB is not the only witness."""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from itertools import groupby, pairwise

import pyarrow as pa
import pytest
from conftest import answer

from harness.answers import ExpectedAnswers, difference
from harness.sqlfiles import QUERY_IDS


def month(order) -> date:
    return order["order_ts"].date().replace(day=1)


def totals(orders, key):
    counts, sums = Counter(), defaultdict(float)
    for order in orders:
        k = key(order)
        counts[k] += 1
        sums[k] += order["amount"]
    return [(*(k if isinstance(k, tuple) else (k,)), counts[k], sums[k]) for k in counts]


def recompute(query, t):
    kept = [o for o in t["orders"] if o["status"] != "CANCELLED"]
    if query == "A1":
        return totals(t["orders"], lambda o: (month(o), o["status"]))
    if query == "A2":
        return Counter(m for m, _ in {(month(o), o["customer_id"]) for o in t["orders"]}).items()
    if query == "A3":
        week = [o for o in kept if date(2025, 6, 2) <= o["order_ts"].date() <= date(2025, 6, 8)]
        return totals(week, lambda o: o["product_id"])
    if query == "W1":
        by_month = defaultdict(list)
        for m, product, _, revenue in totals(kept, lambda o: (month(o), o["product_id"])):
            by_month[m].append((-revenue, product))
        return [
            (m, rank, product, -negative)
            for m, rows in by_month.items()
            for rank, (negative, product) in enumerate(sorted(rows)[:10], start=1)
        ]
    if query == "W2":
        ordered = sorted(kept, key=lambda o: (o["customer_id"], o["order_ts"], o["order_id"]))
        return Counter(
            (b["order_ts"].date() - a["order_ts"].date()).days
            for _, group in groupby(ordered, key=lambda o: o["customer_id"])
            for a, b in pairwise(group)
        ).items()
    if query == "J1":
        segment = {c["customer_id"]: c["segment"] for c in t["customers"]}
        category = {p["product_id"]: p["category"] for p in t["products"]}
        return totals(kept, lambda o: (segment[o["customer_id"]], category[o["product_id"]]))
    if query == "J2":
        history = defaultdict(list)
        for h in t["customer_history"]:
            history[h["customer_id"]].append(h)

        def city(o):
            [match] = [h["city"] for h in history[o["customer_id"]] if h["valid_from"] <= o["order_ts"] < h["valid_to"]]
            return match

        return totals(kept, city)
    merged = {o["order_id"]: o for o in t["orders"]} | {d["order_id"]: d for d in t["orders_delta"]}
    groups = defaultdict(list)
    for order in merged.values():
        groups[order["status"]].append(order)
    return [
        (
            status,
            len(rows),
            len({r["order_id"] for r in rows}),
            sum(r["order_id"] for r in rows),
            sum(r["customer_id"] for r in rows),
            sum(r["product_id"] for r in rows),
            sum(r["quantity"] for r in rows),
            sum(r["amount"] for r in rows),
            min(r["order_ts"] for r in rows),
            max(r["order_ts"] for r in rows),
        )
        for status, rows in groups.items()
    ]


@pytest.mark.parametrize("query", QUERY_IDS)
def test_duckdb_matches_an_independent_calculation(query, tables, expected):
    columns, rows = expected[query]
    assert difference(columns, rows, columns, [tuple(r) for r in recompute(query, tables)]) is None


@pytest.mark.parametrize("query", QUERY_IDS)
def test_clustering_does_not_change_answers(query, duck, expected):
    assert difference(*answer(duck, query, "clustered"), *expected[query]) is None


COLUMNS = ["order_month", "order_count", "revenue"]
ROWS = [(date(2024, 1, 1), 5, 1000.0), (date(2024, 2, 1), 7, 2000.0)]


@pytest.mark.parametrize(
    "rows",
    [
        [
            (datetime(2024, 2, 1), Decimal(7), Decimal("2000.0")),
            (datetime(2024, 1, 1), 5, 1000.0),
        ],  # driver types, order
        [(date(2024, 1, 1), 5, 1000.0 + 1e-7), (date(2024, 2, 1), 7, 2000.0)],  # summation noise
    ],
)
def test_equal_answers(rows):
    assert difference([c.upper() for c in COLUMNS], rows, COLUMNS, ROWS) is None


@pytest.mark.parametrize(
    ("rows", "reason"),
    [
        ([(date(2024, 1, 1), 6, 1000.0), ROWS[1]], "missing row"),  # counts have no tolerance
        ([(date(2024, 1, 1), 5, 1000.01), ROWS[1]], "instead of"),
        (ROWS[:1], "1 rows"),
        ([ROWS[0], ROWS[0]], "duplicate"),
        ([(datetime(2024, 1, 1, 5, 30), 5, 1000.0), ROWS[1]], "expected a date"),  # a time zone shift
    ],
)
def test_different_answers(rows, reason):
    assert reason in difference(COLUMNS, rows, COLUMNS, ROWS)


def test_wrong_columns():
    assert "columns" in difference(["a"], [], COLUMNS, [])


@pytest.mark.parametrize(
    ("expected_value", "actual_value"),
    [
        (1.5e9, 1.5e9 + 0.50),
        (1.5e11, 1.5e11 + 10.0),
    ],
)
def test_revenue_tolerance_rejects_large_dollar_drift(expected_value, actual_value):
    assert "instead of" in difference(["revenue"], [(actual_value,)], ["revenue"], [(expected_value,)])


@pytest.mark.parametrize(
    ("expected_value", "actual_value"),
    [
        (1000.0, 1000.004),
        (1.5e9, 1.5e9 + 0.001),
    ],
)
def test_revenue_tolerance_allows_sub_half_cent_noise(expected_value, actual_value):
    assert difference(["revenue"], [(actual_value,)], ["revenue"], [(expected_value,)]) is None


def test_expected_answers_save_invalidates_cache(tmp_path):
    store = ExpectedAnswers(tmp_path)
    store.save("A1", pa.table({"a": [1]}))
    assert store.load("A1") == (["a"], [(1,)])
    store.save("A1", pa.table({"a": [2]}))
    assert store.load("A1") == (["a"], [(2,)])
    assert [path.name for path in tmp_path.iterdir()] == ["A1.parquet"]


def test_difference_hardening_types_tz_decimal_casing_and_duplicates():
    # bool vs int must remain distinct
    assert "missing row" in difference(["flag"], [(True,)], ["flag"], [(1,)])
    # tz-aware UTC matches naive UTC; non-UTC offset is rejected
    assert (
        difference(["order_month"], [(datetime(2024, 1, 1, tzinfo=UTC),)], ["order_month"], [(date(2024, 1, 1),)])
        is None
    )
    assert (
        difference(
            ["min_order_ts"],
            [(datetime(2024, 1, 1, 12, 30, tzinfo=UTC),)],
            ["min_order_ts"],
            [(datetime(2024, 1, 1, 12, 30),)],
        )
        is None
    )
    ist = timezone(timedelta(hours=5, minutes=30))
    assert (
        difference(
            ["min_order_ts"],
            [(datetime(2024, 1, 1, 12, 30, tzinfo=ist),)],
            ["min_order_ts"],
            [(datetime(2024, 1, 1, 7, 0),)],
        )
        is not None
    )
    # Decimal precision above 2**53 preserved in exact columns
    big_a = Decimal("9007199254740993.1")
    big_b = Decimal("9007199254740993.2")
    assert "missing row" in difference(["x"], [(big_a,)], ["x"], [(big_b,)])
    # Symmetric column lowercasing & duplicate column rejection
    assert difference(["A"], [(1,)], ["a"], [(1,)]) is None
    assert "duplicate" in difference(["a", "a"], [(1, 2)], ["a", "a"], [(1, 2)])
    # None / NaN / Inf in FLOAT_COLUMNS
    assert difference(["revenue"], [(None,)], ["revenue"], [(None,)]) is None
    assert difference(["revenue"], [(None,)], ["revenue"], [(1.0,)]) is not None
    assert difference(["revenue"], [(float("nan"),)], ["revenue"], [(float("nan"),)]) is not None
    assert difference(["revenue"], [(float("inf"),)], ["revenue"], [(float("inf"),)]) is not None
