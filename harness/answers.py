"""Expected answers from DuckDB, and the check that every platform returns the same ones."""

from __future__ import annotations

import math
import os
import tempfile
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

# Columns that hold a floating-point sum. Everything else must match exactly.
FLOAT_COLUMNS = frozenset({"revenue"})
TIMESTAMP_COLUMNS = frozenset({"min_order_ts", "max_order_ts"})
RELATIVE_TOLERANCE = 1e-12


class _BoolKey:
    """Keep booleans distinct from ints when indexing rows."""

    __slots__ = ("value",)

    def __init__(self, value: bool) -> None:
        self.value = value

    def __eq__(self, other: object) -> bool:
        return isinstance(other, _BoolKey) and self.value is other.value

    def __hash__(self) -> int:
        return hash((bool, self.value))

    def __repr__(self) -> str:
        return repr(self.value)


def _to_naive_utc(value: datetime, kind: str) -> datetime:
    if value.tzinfo is not None:
        if value.utcoffset() != timedelta(0):
            raise ValueError(f"expected UTC or naive {kind}, got {value!r}")
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _plain(value: object) -> object:
    """One Python type per kind of value, because every driver returns its own."""
    if isinstance(value, bool):
        return _BoolKey(value)
    if isinstance(value, datetime):
        value = _to_naive_utc(value, "date")
        if (value.hour, value.minute, value.second, value.microsecond) != (0, 0, 0, 0):
            raise ValueError(f"expected a date, got {value!r}")
        return value.date()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"expected a finite number, got {value!r}")
        return int(value) if value == value.to_integral_value() else value
    if value is None or isinstance(value, (str, int, date)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"expected a finite number, got {value!r}")
        return int(value) if value.is_integer() else value
    raise TypeError(f"unexpected value type {type(value).__name__}")


def _float_value(value: object, column: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"unexpected bool in float column {column!r}")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"non-finite value {value!r} in float column {column!r}")
        return float(value)
    if isinstance(value, (int, float)):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"non-finite value {value!r} in float column {column!r}")
        return number
    raise TypeError(f"unexpected value type {type(value).__name__} in float column {column!r}")


def _index(columns: Sequence[str], rows: Sequence[Sequence]) -> dict[tuple, tuple[float | None, ...]]:
    exact = [i for i, name in enumerate(columns) if name not in FLOAT_COLUMNS]
    loose = [i for i, name in enumerate(columns) if name in FLOAT_COLUMNS]
    indexed = {
        tuple(
            _to_naive_utc(row[i], "timestamp")
            if columns[i] in TIMESTAMP_COLUMNS and isinstance(row[i], datetime)
            else _plain(row[i])
            for i in exact
        ): tuple(_float_value(row[i], columns[i]) for i in loose)
        for row in rows
    }
    if len(indexed) != len(rows):
        raise ValueError("the result contains duplicate rows")
    return indexed


def difference(
    columns: Sequence[str], rows: Sequence[Sequence], expected_columns: Sequence[str], expected_rows: Sequence[Sequence]
) -> str | None:
    """None when the answers agree, otherwise a short description of the first difference.

    Row order is ignored: collation differs between platforms, and rank is a column where it matters.
    """
    columns = [name.lower() for name in columns]
    expected_columns = [name.lower() for name in expected_columns]
    if len(set(columns)) != len(columns):
        return f"duplicate columns in result: {columns}"
    if len(set(expected_columns)) != len(expected_columns):
        return f"duplicate columns in expected answer: {expected_columns}"
    if columns != expected_columns:
        return f"columns {columns} instead of {expected_columns}"
    if len(rows) != len(expected_rows):
        return f"{len(rows)} rows instead of {len(expected_rows)}"
    try:
        actual, expected = _index(columns, rows), _index(expected_columns, expected_rows)
    except (TypeError, ValueError) as error:
        return str(error)
    for key, sums in expected.items():
        if key not in actual:
            return f"missing row {key}"
        for got, want in zip(actual[key], sums, strict=True):
            if got is None or want is None:
                if got is not want:
                    return f"row {key}: {got!r} instead of {want!r}"
                continue
            if not math.isclose(got, want, rel_tol=RELATIVE_TOLERANCE, abs_tol=0.005):
                return f"row {key}: {got!r} instead of {want!r}"
    return None


class ExpectedAnswers:
    """Answers stored as one small Parquet file per query under results/expected/<orders>/."""

    def __init__(self, folder: Path) -> None:
        self.folder = folder
        self._cache: dict[str, tuple[list[str], list[tuple]]] = {}

    def save(self, query_id: str, table: pa.Table) -> None:
        self.folder.mkdir(parents=True, exist_ok=True)
        target = self.folder / f"{query_id}.parquet"
        fd, temp_name = tempfile.mkstemp(prefix=f".{query_id}.", suffix=".parquet.tmp", dir=self.folder)
        temp = Path(temp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                pq.write_table(table, handle, compression="zstd")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp, target)
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
        self._cache.pop(query_id, None)

    def load(self, query_id: str) -> tuple[list[str], list[tuple]]:
        if query_id not in self._cache:
            path = self.folder / f"{query_id}.parquet"
            if not path.exists():
                raise FileNotFoundError(f"no expected answer at {path}; run `bench expected` first")
            table = pq.read_table(path)
            columns = [column.to_pylist() for column in table.columns]
            self._cache[query_id] = (table.column_names, list(zip(*columns, strict=True)))
        return self._cache[query_id]

    def check(self, query_id: str, columns: Sequence[str], rows: Sequence[Sequence]) -> str | None:
        return difference(columns, rows, *self.load(query_id))
