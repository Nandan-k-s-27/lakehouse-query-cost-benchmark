"""Deterministic, skewed order data.

The same seed, row count and chunk count give the same rows. `manifest.json` records row counts, control
sums and a content fingerprint per table, so a copy made on another machine can be checked against yours.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import tempfile
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

SEED = 20261223
START = np.datetime64("2024-01-01T00:00:00", "us")
OPEN_END = np.datetime64("9999-12-31T00:00:00", "us")
DAYS = 730
DELTA_DAYS = 30  # changes only touch the most recent month, as late corrections do in practice
STATUSES = np.array(["DELIVERED", "RETURNED", "CANCELLED"])
SEGMENTS = np.array(["CONSUMER", "SMALL_BUSINESS", "MID_MARKET", "ENTERPRISE"])
CATEGORIES = np.array(
    [
        "AUDIO",
        "BEAUTY",
        "BOOKS",
        "FASHION",
        "FURNITURE",
        "GROCERY",
        "HOME",
        "MOBILES",
        "SPORTS",
        "STATIONERY",
        "TOYS",
        "WEARABLES",
    ]
)
CITIES = np.array(
    [
        "AHMEDABAD",
        "BENGALURU",
        "BHOPAL",
        "BHUBANESWAR",
        "CHANDIGARH",
        "CHENNAI",
        "COIMBATORE",
        "DELHI",
        "GUWAHATI",
        "HYDERABAD",
        "INDORE",
        "JAIPUR",
        "KANPUR",
        "KOCHI",
        "KOLKATA",
        "LUCKNOW",
        "LUDHIANA",
        "MADURAI",
        "MANGALURU",
        "MUMBAI",
        "MYSURU",
        "NAGPUR",
        "NASHIK",
        "PATNA",
        "PUNE",
        "RAIPUR",
        "RANCHI",
        "SURAT",
        "VADODARA",
        "VISAKHAPATNAM",
    ]
)
# Independent random streams per table, so changing one table never changes another.
CUSTOMER_STREAM, PRODUCT_STREAM, DELTA_STREAM = 1, 2, 3
CUSTOMER_CHUNK = 500_000


@dataclass(frozen=True)
class Scale:
    """Every table is sized from the order count. 100M orders give the sizes in the README."""

    orders: int
    chunks: int

    def __post_init__(self) -> None:
        if self.orders < 100_000:
            raise ValueError("use at least 100,000 orders; smaller sets do not show the intended skew")
        if self.chunks < 1 or self.orders % self.chunks:
            raise ValueError(f"{self.orders:,} orders do not divide evenly into {self.chunks} chunks")
        if self.rows_per_chunk % 500:
            raise ValueError("rows per chunk must be a multiple of 500 so that the delta splits evenly")
        if self.orders % 2_000:
            raise ValueError("orders must be a multiple of 2,000 so that customer and product counts scale evenly")

    @property
    def rows_per_chunk(self) -> int:
        return self.orders // self.chunks

    @property
    def customers(self) -> int:
        return self.orders // 20

    @property
    def products(self) -> int:
        return self.orders // 2_000


def skewed_ids(rng: np.random.Generator, n_ids: int, size: int, power: int) -> np.ndarray:
    """power=1 is uniform. power=3 gives the busiest 1% of ids about 21.5% of the rows (0.01 ** (1/3)).

    Repeated multiplication is exact IEEE arithmetic; `**` may differ in the last bit between CPUs.
    """
    base = rng.random(size)
    value = base.copy()
    for _ in range(power - 1):
        value *= base
    return np.floor(n_ids * value).astype("int64") + 1


def _micros_in_day(rng: np.random.Generator, size: int) -> np.ndarray:
    return rng.integers(0, 86_400_000_000, size).astype("timedelta64[us]")


def _take(labels: np.ndarray, codes: np.ndarray) -> pa.Array:
    return pc.take(pa.array(labels, pa.string()), pa.array(codes))


def make_orders(chunk: int, scale: Scale, seed_seq: np.random.SeedSequence) -> tuple[pa.Table, int]:
    """One chunk of orders, and the position of the first order inside the delta window.

    Each chunk covers all 730 days, so no whole file can be skipped by date until a platform clusters the table.
    Rows are in day order inside a chunk, so engines that skip row groups already skip some of them.
    """
    rows = scale.rows_per_chunk
    rng = np.random.default_rng(seed_seq)
    day = np.sort(rng.integers(0, DAYS, rows))
    order_ts = START + day.astype("timedelta64[D]") + _micros_in_day(rng, rows)
    quantity = rng.integers(1, 6, rows).astype("int32")
    unit_price = np.round(rng.lognormal(mean=6.0, sigma=0.8, size=rows), 2)
    table = pa.table(
        {
            "order_id": np.arange(chunk * rows, (chunk + 1) * rows, dtype="int64"),
            "customer_id": skewed_ids(rng, scale.customers, rows, power=3),
            "product_id": skewed_ids(rng, scale.products, rows, power=2),
            "order_ts": order_ts,
            "status": _take(STATUSES, rng.choice(3, rows, p=[0.90, 0.06, 0.04])),
            "quantity": quantity,
            "amount": np.round(quantity * unit_price, 2),
        }
    )
    return table, int(np.searchsorted(day, DAYS - DELTA_DAYS))


def make_delta(chunk: int, scale: Scale, orders: pa.Table, window_start: int) -> pa.Table:
    """Changes for one chunk: 80% corrections to recent orders and 20% late-arriving new orders."""
    rows = scale.rows_per_chunk
    updates, inserts = rows * 8 // 1000, rows * 2 // 1000
    available = rows - window_start
    if available < updates:
        raise ValueError(f"chunk {chunk}: only {available} rows in delta window, need {updates} for updates")
    rng = np.random.default_rng(np.random.SeedSequence([SEED, DELTA_STREAM, chunk]))

    picked = orders.take(pa.array(np.sort(rng.choice(available, updates, replace=False)) + window_start))
    new_quantity = rng.integers(1, 6, updates).astype("int32")
    unit_price = picked["amount"].to_numpy() / picked["quantity"].to_numpy()
    changed = pa.table(
        {
            **{name: picked[name] for name in ("order_id", "customer_id", "product_id", "order_ts")},
            "status": _take(STATUSES, rng.choice(3, updates, p=[0.2, 0.5, 0.3])),
            "quantity": new_quantity,
            "amount": np.round(new_quantity * unit_price, 2),
        }
    )

    first_id = scale.orders + chunk * inserts
    quantity = rng.integers(1, 6, inserts).astype("int32")
    day = rng.integers(DAYS - DELTA_DAYS, DAYS, inserts)
    added = pa.table(
        {
            "order_id": np.arange(first_id, first_id + inserts, dtype="int64"),
            "customer_id": skewed_ids(rng, scale.customers, inserts, power=3),
            "product_id": skewed_ids(rng, scale.products, inserts, power=2),
            "order_ts": START + day.astype("timedelta64[D]") + _micros_in_day(rng, inserts),
            "status": _take(STATUSES, np.zeros(inserts, dtype="int64")),
            "quantity": quantity,
            "amount": np.round(quantity * np.round(rng.lognormal(6.0, 0.8, inserts), 2), 2),
        }
    )
    return pa.concat_tables([changed.combine_chunks(), added]).cast(orders.schema)


def make_customers(chunk: int, first_id: int, size: int) -> tuple[pa.Table, pa.Table]:
    """Customers and their address history.

    Versions of one customer touch without gaps or overlaps: [valid_from, valid_to). The first starts before
    any order and the last is open-ended, so each order matches exactly one version.
    """
    rng = np.random.default_rng(np.random.SeedSequence([SEED, CUSTOMER_STREAM, chunk]))
    ids = np.arange(first_id, first_id + size, dtype="int64")
    versions = rng.choice([1, 2, 3], size, p=[0.55, 0.30, 0.15])

    # Up to two distinct move days, in order. The modulo step makes the second day differ from the first.
    day_a = rng.integers(1, DAYS, size)
    day_b = (day_a - 1 + rng.integers(1, DAYS - 1, size)) % (DAYS - 1) + 1
    first_move = np.where(versions == 3, np.minimum(day_a, day_b), day_a)
    second_move = np.maximum(day_a, day_b)

    n = len(CITIES)
    city = np.empty((3, size), dtype="int64")
    city[0] = np.minimum((n * rng.random(size) * rng.random(size)).astype("int64"), n - 1)
    for step in (1, 2):  # each move goes to a different city
        city[step] = (city[step - 1] + rng.integers(1, n, size)) % n

    before_all = START - np.timedelta64(365, "D")
    move_1 = START + first_move.astype("timedelta64[D]")
    move_2 = START + second_move.astype("timedelta64[D]")
    starts = np.stack([np.full(size, before_all), move_1, move_2])
    ends = np.stack(
        [
            np.where(versions == 1, OPEN_END, move_1),
            np.where(versions == 2, OPEN_END, move_2),
            np.full(size, OPEN_END),
        ]
    )
    keep = (np.arange(3)[:, None] < versions).T  # customer-major order
    history = pa.table(
        {
            "customer_id": np.repeat(ids, versions),
            "city": _take(CITIES, city.T[keep]),
            "valid_from": starts.T[keep],
            "valid_to": ends.T[keep],
        }
    )
    customers = pa.table(
        {
            "customer_id": ids,
            "segment": _take(SEGMENTS, rng.choice(4, size, p=[0.70, 0.18, 0.08, 0.04])),
            "city": _take(CITIES, city[versions - 1, np.arange(size)]),
        }
    )
    return customers, history


def make_products(count: int) -> pa.Table:
    rng = np.random.default_rng(np.random.SeedSequence([SEED, PRODUCT_STREAM]))
    ids = np.arange(1, count + 1, dtype="int64")
    return pa.table(
        {
            "product_id": ids,
            "product_name": pa.array([f"PRODUCT-{i:06d}" for i in ids]),
            "category": _take(CATEGORIES, rng.integers(0, len(CATEGORIES), count)),
        }
    )


# --- control totals -------------------------------------------------------------------------------------

CONTROL_KEY = {
    "orders": "order_id",
    "customers": "customer_id",
    "customer_history": "customer_id",
    "products": "product_id",
    "orders_delta": "order_id",
}


def fingerprint(table: pa.Table) -> str:
    """Hash of the values, independent of Parquet encoding and compression."""
    # Null-bitmap and type-tag hashing are intentionally deferred to manifest v2 to keep v1 hashes compatible.
    digest = hashlib.sha256()
    for name in table.column_names:
        column = table[name].combine_chunks()
        digest.update(name.encode())
        if pa.types.is_string(column.type):
            offsets = np.frombuffer(column.buffers()[1], dtype="int32")
            offsets = offsets[column.offset : column.offset + len(column) + 1]
            digest.update((offsets - offsets[0]).tobytes())
            digest.update(memoryview(column.buffers()[2])[offsets[0] : offsets[-1]])
        else:
            digest.update(column.to_numpy(zero_copy_only=False).tobytes())
    return digest.hexdigest()


def _write(table: pa.Table, path: Path) -> dict:
    # Snappy, because Fabric's COPY INTO documents only Snappy and GZIP for Parquet, and every platform
    # must load the same files.
    pq.write_table(table, path, compression="snappy")
    name = path.parent.name
    control = {
        "rows": table.num_rows,
        "key_sum": pc.sum(table[CONTROL_KEY[name]]).as_py(),
        "fingerprint": fingerprint(table),
        "bytes": path.stat().st_size,
    }
    if name in ("orders", "orders_delta"):
        control["quantity_sum"] = pc.sum(table["quantity"]).as_py()
        control["min_ts"] = pc.min(table["order_ts"]).as_py().isoformat(sep=" ", timespec="microseconds")
        control["max_ts"] = pc.max(table["order_ts"]).as_py().isoformat(sep=" ", timespec="microseconds")
    return control


def _order_job(args: tuple[int, Scale, Path]) -> tuple[dict, pa.Table]:
    chunk, scale, out = args
    seed_seq = np.random.SeedSequence(SEED, spawn_key=(chunk,))  # same stream as SeedSequence(SEED).spawn()[chunk]
    orders, window_start = make_orders(chunk, scale, seed_seq)
    control = _write(orders, out / "orders" / f"orders_{chunk:04d}.parquet")
    return control, make_delta(chunk, scale, orders, window_start)


def _customer_job(args: tuple[int, int, int, Path]) -> tuple[dict, dict]:
    chunk, first_id, size, out = args
    customers, history = make_customers(chunk, first_id, size)
    return (
        _write(customers, out / "customers" / f"customers_{chunk:04d}.parquet"),
        _write(history, out / "customer_history" / f"customer_history_{chunk:04d}.parquet"),
    )


def _combine(parts: list[dict]) -> dict:
    total = {"files": len(parts)}
    for key in ("rows", "key_sum", "quantity_sum", "bytes"):
        if key in parts[0]:
            total[key] = sum(part[key] for part in parts)
    if "min_ts" in parts[0]:
        total["min_ts"] = min(part["min_ts"] for part in parts)
        total["max_ts"] = max(part["max_ts"] for part in parts)
    total["fingerprint"] = hashlib.sha256("".join(p["fingerprint"] for p in parts).encode()).hexdigest()
    return total


def generate(out: Path, orders: int, chunks: int, workers: int = 2) -> dict:
    """Write every table under `out` and return the manifest. Refuses to mix two data sets in one folder."""
    scale = Scale(orders, chunks)
    if workers < 1:
        raise ValueError("workers must be at least 1")
    if out.exists():
        if not out.is_dir():
            raise FileExistsError(f"{out} exists and is not a directory")
        if any(out.iterdir()):
            raise FileExistsError(f"{out} is not empty; choose a new folder or remove the old data first")

    out.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{out.name}.partial-", dir=out.parent))
    try:
        for name in CONTROL_KEY:
            (staging / name).mkdir(parents=True, exist_ok=True)

        order_jobs = [(chunk, scale, staging) for chunk in range(chunks)]
        customer_jobs = [
            (i, first + 1, min(CUSTOMER_CHUNK, scale.customers - first), staging)
            for i, first in enumerate(range(0, scale.customers, CUSTOMER_CHUNK))
        ]
        if workers > 1:
            with ProcessPoolExecutor(workers) as pool:
                order_parts = list(pool.map(_order_job, order_jobs))
                customer_parts = list(pool.map(_customer_job, customer_jobs))
        else:
            order_parts = list(map(_order_job, order_jobs))
            customer_parts = list(map(_customer_job, customer_jobs))

        delta = pa.concat_tables([part for _, part in order_parts])
        shuffle = np.random.default_rng(np.random.SeedSequence([SEED, DELTA_STREAM, chunks, 0]))
        delta = delta.take(pa.array(shuffle.permutation(delta.num_rows)))

        manifest = {
            "seed": SEED,
            "orders": orders,
            "chunks": chunks,
            "tables": {
                "orders": _combine([control for control, _ in order_parts]),
                "customers": _combine([control for control, _ in customer_parts]),
                "customer_history": _combine([control for _, control in customer_parts]),
                "products": _combine(
                    [_write(make_products(scale.products), staging / "products" / "products_0000.parquet")]
                ),
                "orders_delta": _combine([_write(delta, staging / "orders_delta" / "orders_delta_0000.parquet")]),
            },
        }
        # Written last: a folder without a manifest is an interrupted run.
        (staging / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8", newline="\n")
        if out.exists():
            # Validated empty above; remove so rename works on Windows as well as POSIX.
            out.rmdir()
        staging.rename(out)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return manifest
