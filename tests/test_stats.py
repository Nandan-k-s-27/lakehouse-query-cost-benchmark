from __future__ import annotations

import numpy as np
import pytest

from harness.stats import median_ratio_interval, spread, verdict


def test_spread_matches_numpy():
    values = [1.0, 2.0, 3.5, 4.0, 9.0, 11.0, 30.0]
    result = spread(values)
    assert (result.q1, result.median, result.q3) == pytest.approx(tuple(np.percentile(values, [25, 50, 75])))
    assert result.n == 7


def test_one_slow_run_does_not_move_the_median():
    assert spread([1, 1, 1, 1, 1, 1, 60]).median == 1


def test_interval_for_constant_samples_is_exact():
    assert median_ratio_interval([2.0] * 7, [1.0] * 7) == (0.5, 0.5, 0.5)


def test_interval_is_repeatable_and_brackets_the_ratio():
    before, after = [10, 11, 12, 10.5, 11.5, 10.8, 11.2], [5, 5.5, 6, 5.2, 5.8, 5.4, 5.6]
    ratio, low, high = median_ratio_interval(before, after)
    assert (ratio, low, high) == median_ratio_interval(before, after)
    assert ratio == pytest.approx(5.5 / 11)
    assert low < ratio < high < 1


@pytest.mark.parametrize(
    ("low", "high", "text"),
    [
        (0.4, 0.6, "faster"),
        (1.1, 1.3, "slower"),
        (0.9, 1.1, "no measurable change"),
        (1.0, 1.2, "no measurable change"),
    ],
)
def test_verdict(low, high, text):
    assert verdict(low, high) == text


@pytest.mark.parametrize(
    ("before", "after"),
    [
        ([], [1.0]),
        ([1.0], []),
        ([0.0, 1.0], [1.0]),
        ([float("nan"), 1.0], [1.0, 1.0]),
        ([1.0, 1.0], [float("inf"), 1.0]),
    ],
)
def test_bad_samples_are_refused(before, after):
    with pytest.raises(ValueError):
        median_ratio_interval(before, after)


def test_paired_bootstrap_detects_effect_hidden_by_round_drift():
    before = [1.0, 2.0, 3.0, 4.0, 5.0, 2.5, 3.5]
    after = [x * 0.7 for x in before]
    unpaired = median_ratio_interval(before, after, paired=False)
    paired = median_ratio_interval(before, after, paired=True)
    assert unpaired[2] >= 1.0
    assert paired[0] == pytest.approx(0.7)
    assert paired[2] < 1.0


def test_bootstrap_rejects_too_few_draws_and_mismatched_paired_lengths():
    with pytest.raises(ValueError, match="at least 40"):
        median_ratio_interval([1.0, 2.0], [1.0, 2.0], draws=39)
    with pytest.raises(ValueError, match="same length"):
        median_ratio_interval([1.0, 2.0], [1.0, 2.0, 3.0], paired=True)
