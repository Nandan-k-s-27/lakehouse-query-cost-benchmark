from __future__ import annotations

import json
from collections import Counter, defaultdict
from datetime import datetime
from itertools import pairwise

import numpy as np
import pytest

from generator import generate as g


def test_same_seed_gives_the_same_rows(data, tmp_path):
    again = g.generate(tmp_path / "again", 100_000, chunks=2, workers=1)
    assert again == json.loads((data / "manifest.json").read_text("utf-8"))


def test_fingerprint_notices_a_changed_value():
    table = g.make_products(200)
    changed = table.set_column(2, "category", table["category"].take(np.arange(200)[::-1].copy()))
    assert g.fingerprint(table) == g.fingerprint(g.make_products(200)) != g.fingerprint(changed)
    # A sliced table holds the same values at another offset.
    assert g.fingerprint(table.slice(50, 20)) == g.fingerprint(table.take(np.arange(50, 70)))


def test_order_stream_is_the_documented_one():
    by_key = np.random.SeedSequence(g.SEED, spawn_key=(3,)).generate_state(4)
    assert (by_key == np.random.SeedSequence(g.SEED).spawn(5)[3].generate_state(4)).all()


def test_full_scale_has_the_published_sizes():
    scale = g.Scale(100_000_000, 100)
    assert (scale.customers, scale.products, scale.rows_per_chunk) == (5_000_000, 50_000, 1_000_000)


@pytest.mark.parametrize(("orders", "chunks"), [(1_000_001, 10), (1_000, 1), (1_000_000, 0), (100_100, 7)])
def test_impossible_scales_are_refused(orders, chunks):
    with pytest.raises(ValueError):
        g.Scale(orders, chunks)


def test_existing_data_is_never_overwritten(data):
    with pytest.raises(FileExistsError):
        g.generate(data, 100_000, chunks=2, workers=1)


def test_order_ids_are_unique_and_cover_the_range(tables):
    assert sorted(o["order_id"] for o in tables["orders"]) == list(range(100_000))


def test_skew_matches_the_formula():
    ids = g.skewed_ids(np.random.default_rng(1), 1_000_000, 1_000_000, power=3)
    assert ids.min() >= 1 and ids.max() <= 1_000_000
    assert (ids <= 10_000).mean() == pytest.approx(0.01 ** (1 / 3), abs=0.003)


def test_every_file_covers_the_whole_period(data):
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    for file in (data / "orders").glob("*.parquet"):
        column = pq.read_table(file, columns=["order_ts"])["order_ts"]
        assert pc.min(column).as_py() < datetime(2024, 1, 3)
        assert pc.max(column).as_py() > datetime(2025, 12, 28)


def test_history_has_no_gaps_or_overlaps(tables):
    versions = defaultdict(list)
    for row in tables["customer_history"]:
        versions[row["customer_id"]].append(row)
    current = {c["customer_id"]: c["city"] for c in tables["customers"]}
    assert versions.keys() == current.keys()
    for customer, rows in versions.items():
        rows.sort(key=lambda r: r["valid_from"])
        assert rows[0]["valid_from"] < datetime(2024, 1, 1)
        assert rows[-1]["valid_to"] == datetime(9999, 12, 31)
        assert rows[-1]["city"] == current[customer]
        for old, new in pairwise(rows):
            assert old["valid_from"] < old["valid_to"] == new["valid_from"]
            assert old["city"] != new["city"]
    assert len(tables["customer_history"]) / len(current) == pytest.approx(1.6, abs=0.03)


def test_delta_is_80_percent_updates_of_recent_orders(tables):
    orders = {o["order_id"]: o for o in tables["orders"]}
    delta = tables["orders_delta"]
    kinds = Counter(d["order_id"] in orders for d in delta)
    assert (kinds[True], kinds[False]) == (800, 200)
    assert len({d["order_id"] for d in delta}) == 1_000
    for d in delta:
        assert d["order_ts"] >= datetime(2025, 12, 1)
        old = orders.get(d["order_id"])
        if old:
            assert all(d[k] == old[k] for k in ("customer_id", "product_id", "order_ts"))


def test_generate_validates_workers_file_path_and_scale(tmp_path):
    with pytest.raises(ValueError, match="workers"):
        g.generate(tmp_path / "out", 100_000, chunks=2, workers=0)
    existing_file = tmp_path / "not_a_dir"
    existing_file.write_text("x", encoding="utf-8")
    with pytest.raises(FileExistsError):
        g.generate(existing_file, 100_000, chunks=2, workers=1)
    with pytest.raises(ValueError):
        g.Scale(100_500, 1)


def test_make_delta_rejects_insufficient_recent_orders():
    scale = g.Scale(100_000, 2)
    orders, _ = g.make_orders(0, scale, np.random.SeedSequence(g.SEED, spawn_key=(0,)))
    with pytest.raises(ValueError, match="delta"):
        g.make_delta(0, scale, orders, window_start=scale.rows_per_chunk - 10)


def test_generate_failure_leaves_no_partial_or_dirty_output(monkeypatch, tmp_path):
    target = tmp_path / "parquet"

    def explode(*_args):
        raise RuntimeError("disk full")

    monkeypatch.setattr(g, "_order_job", explode)
    with pytest.raises(RuntimeError, match="disk full"):
        g.generate(target, 100_000, chunks=2, workers=1)
    assert not target.exists()
    assert not list(tmp_path.glob("*.partial-*"))


def test_generate_multiprocessing_matches_single_worker(data, tmp_path):
    expected_manifest = json.loads((data / "manifest.json").read_text("utf-8"))
    actual = g.generate(tmp_path / "parallel", 100_000, chunks=2, workers=2)
    assert actual["chunks"] == expected_manifest["chunks"]
    for table, control in expected_manifest["tables"].items():
        for key, value in control.items():
            if key != "bytes":
                assert actual["tables"][table][key] == value
