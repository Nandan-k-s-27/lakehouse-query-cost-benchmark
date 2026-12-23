"""Summary statistics for small samples of run times."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from statistics import median, quantiles


@dataclass(frozen=True)
class Spread:
    median: float
    q1: float
    q3: float
    n: int


def spread(values: list[float]) -> Spread:
    """Median and interquartile range (inclusive method, the same as NumPy's default)."""
    if len(values) < 2:
        raise ValueError("at least two values are needed for a spread")
    q1, mid, q3 = quantiles(values, n=4, method="inclusive")
    return Spread(mid, q1, q3, len(values))


def median_ratio_interval(
    before: list[float], after: list[float], draws: int = 10_000, seed: int = 7, *, paired: bool = False
) -> tuple[float, float, float]:
    """Median(after) / median(before) with a 95% bootstrap interval. Below 1 means faster.

    When `paired=True`, `before[i]` and `after[i]` come from the same benchmark round and are resampled together
    so slow drift shared across rounds cancels out.
    """
    if not before or not after:
        raise ValueError("both samples must be non-empty and positive")
    if not all(math.isfinite(x) and x > 0 for x in before) or not all(math.isfinite(x) and x > 0 for x in after):
        raise ValueError("both samples must contain finite positive values")
    if draws < 40:
        raise ValueError("at least 40 bootstrap draws are required for a 95% interval")
    if paired and len(before) != len(after):
        raise ValueError("paired samples must have the same length")
    rng = random.Random(seed)
    if paired:
        n = len(before)
        ratios = []
        for _ in range(draws):
            indices = rng.choices(range(n), k=n)
            ratios.append(median(after[i] for i in indices) / median(before[i] for i in indices))
        ratios.sort()
    else:
        ratios = sorted(
            median(rng.choices(after, k=len(after))) / median(rng.choices(before, k=len(before))) for _ in range(draws)
        )
    return median(after) / median(before), ratios[int(0.025 * draws)], ratios[int(0.975 * draws)]


def verdict(low: float, high: float) -> str:
    """An interval that includes 1.0 is not evidence of a change."""
    if high < 1.0:
        return "faster"
    if low > 1.0:
        return "slower"
    return "no measurable change"
