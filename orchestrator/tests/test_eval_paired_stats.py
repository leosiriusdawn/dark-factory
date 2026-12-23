"""The seeded percentile bootstrap of a paired mean difference (evals/paired_stats.py)."""

from __future__ import annotations

import math
import statistics

import pytest

from orchestrator.evals.paired_stats import (
    BOOTSTRAP_RESAMPLES,
    PairedDifference,
    RatioDifference,
    RatioOfSums,
    bootstrap_mean_ci,
    bootstrap_ratio_difference,
    bootstrap_ratio_of_sums,
    paired_field_difference,
)


def test_no_pairs_gives_no_mean_and_no_interval() -> None:
    assert bootstrap_mean_ci([]) == PairedDifference(n=0, mean=None, ci_low=None, ci_high=None)


def test_one_pair_gives_a_mean_but_no_interval() -> None:
    result = bootstrap_mean_ci([-1.0])
    assert (result.n, result.mean, result.ci_low, result.ci_high) == (1, -1.0, None, None)


@pytest.mark.parametrize('constant', [0.0, -1.0])
def test_constant_differences_give_a_degenerate_interval(constant: float) -> None:
    result = bootstrap_mean_ci([constant] * 8)
    assert (result.n, result.mean, result.ci_low, result.ci_high) == (8, constant, constant, constant)


def test_the_same_input_always_gives_the_same_interval() -> None:
    differences = [0.0, -1.0, 0.0, 0.0, -1.0, 0.0, 0.0]
    assert bootstrap_mean_ci(differences) == bootstrap_mean_ci(differences)


def test_the_mean_lies_inside_its_interval() -> None:
    result = bootstrap_mean_ci([0.0, -1.0, 0.0, 0.0, -1.0, 0.0, 0.0])
    assert result.ci_low is not None and result.ci_high is not None and result.mean is not None
    assert result.ci_low <= result.mean <= result.ci_high


def test_a_balanced_binary_sample_brackets_its_mean_at_the_binomial_width() -> None:
    result = bootstrap_mean_ci([0.0, -1.0] * 50)
    assert result.n == 100
    assert result.mean == -0.5
    assert result.ci_low is not None and result.ci_high is not None
    assert -0.65 <= result.ci_low <= -0.55
    assert -0.45 <= result.ci_high <= -0.35


@pytest.mark.parametrize('bad', [math.nan, math.inf, -math.inf])
def test_a_non_finite_difference_is_refused_by_value(bad: float) -> None:
    with pytest.raises(ValueError, match=repr(bad)):
        bootstrap_mean_ci([0.0, bad, -1.0])


class TestPairedFieldDifference:
    def test_a_pair_missing_the_field_on_either_side_is_left_out(self) -> None:
        pairs = [((3.0,), (1.0,)), ((None,), (1.0,)), ((5.0,), (None,)), ((4.0,), (1.0,))]

        difference = paired_field_difference(pairs, lambda side: side[0])

        assert difference == bootstrap_mean_ci([2.0, 3.0])

    def test_the_difference_is_first_minus_second(self) -> None:
        assert paired_field_difference([(1.0, 4.0)], lambda side: side).mean == -3.0


class TestPairVariance:
    """A paired difference carries the observed n-1 sample variance of its pairs."""

    def test_the_variance_is_the_sample_variance_of_the_differences(self) -> None:
        differences = [0.0, -1.0, 0.0, 0.0, -1.0, 0.0, 0.0]
        assert bootstrap_mean_ci(differences).variance == statistics.variance(differences)

    @pytest.mark.parametrize('differences', [[], [-1.0]])
    def test_no_variance_below_two_pairs(self, differences: list[float]) -> None:
        assert bootstrap_mean_ci(differences).variance is None

    def test_two_pairs_without_a_variance_are_refused_naming_both(self) -> None:
        with pytest.raises(ValueError, match=r'n=2.*variance=None'):
            PairedDifference(n=2, mean=0.0, ci_low=0.0, ci_high=0.0)

    def test_one_pair_with_a_variance_is_refused_naming_both(self) -> None:
        with pytest.raises(ValueError, match=r'n=1.*variance=0\.5'):
            PairedDifference(n=1, mean=0.0, ci_low=None, ci_high=None, variance=0.5)

    def test_the_keyword_construction_without_pairs_still_compares_equal(self) -> None:
        assert bootstrap_mean_ci([]) == PairedDifference(n=0, mean=None, ci_low=None, ci_high=None)


class TestRatioDifference:
    """sum(num_a)/sum(den_a) - sum(num_b)/sum(den_b), bootstrapped over paired units (tasks)."""

    def test_the_difference_is_a_ratio_of_sums_per_arm(self) -> None:
        result = bootstrap_ratio_difference([(3.0, 1.0, 1.0, 1.0), (1.0, 1.0, 2.0, 0.0)])
        assert result.n == 2
        assert result.difference == pytest.approx(4.0 / 2.0 - 3.0 / 1.0)

    @pytest.mark.parametrize('units', [
        [(1.0, 0.0, 1.0, 1.0), (2.0, 0.0, 1.0, 1.0)],
        [(1.0, 1.0, 1.0, 0.0), (2.0, 1.0, 1.0, 0.0)],
    ])
    def test_no_difference_when_either_arms_denominator_sums_to_zero(
        self, units: list[tuple[float, float, float, float]],
    ) -> None:
        result = bootstrap_ratio_difference(units)
        assert (result.difference, result.ci_low, result.ci_high) == (None, None, None)

    def test_no_units_give_no_difference(self) -> None:
        assert bootstrap_ratio_difference([]) == RatioDifference(
            n=0, difference=None, ci_low=None, ci_high=None, undefined_resamples=0,
        )

    def test_one_unit_gives_a_difference_but_no_interval(self) -> None:
        result = bootstrap_ratio_difference([(2.0, 1.0, 1.0, 1.0)])
        assert (result.n, result.difference, result.ci_low, result.ci_high) == (1, 1.0, None, None)
        assert result.undefined_resamples == 0

    def test_the_same_input_always_gives_the_same_interval(self) -> None:
        units = [(1.0, 1.0, 2.0, 1.0), (3.0, 1.0, 1.0, 1.0), (2.0, 2.0, 2.0, 1.0)]
        assert bootstrap_ratio_difference(units) == bootstrap_ratio_difference(units)

    def test_a_constant_ratio_gives_a_degenerate_interval(self) -> None:
        units = [(2.0, 1.0, 1.0, 1.0), (4.0, 2.0, 2.0, 2.0), (6.0, 3.0, 3.0, 3.0)]
        result = bootstrap_ratio_difference(units)
        assert (result.difference, result.ci_low, result.ci_high) == (1.0, 1.0, 1.0)
        assert result.undefined_resamples == 0

    def test_an_undefined_resample_is_dropped_from_the_interval_and_counted(self) -> None:
        # Resampling the second unit twice leaves arm a no denominator: that
        # resample has no ratio. The defined ones are 0 (unit 1 twice) and 1.
        result = bootstrap_ratio_difference([(1.0, 1.0, 1.0, 1.0), (1.0, 0.0, 1.0, 1.0)])
        assert result.difference == 1.0
        assert 0 < result.undefined_resamples < BOOTSTRAP_RESAMPLES
        assert (result.ci_low, result.ci_high) == (0.0, 1.0)

    @pytest.mark.parametrize('bad', [math.nan, math.inf])
    def test_a_non_finite_value_is_refused(self, bad: float) -> None:
        with pytest.raises(ValueError, match='finite'):
            bootstrap_ratio_difference([(1.0, 1.0, 1.0, 1.0), (bad, 1.0, 1.0, 1.0)])


class TestRatioOfSums:
    """sum(numerators)/sum(denominators), bootstrapped over paired units (tasks)."""

    def test_the_ratio_is_the_fsum_of_numerators_over_the_fsum_of_denominators(self) -> None:
        units = [(0.1, 0.3), (0.2, 0.7), (0.3, 1.0)]
        result = bootstrap_ratio_of_sums(units)
        assert result.n == 3
        assert result.ratio == math.fsum([0.1, 0.2, 0.3]) / math.fsum([0.3, 0.7, 1.0])

    def test_no_units_give_no_ratio_and_no_interval(self) -> None:
        assert bootstrap_ratio_of_sums([]) == RatioOfSums(
            n=0, ratio=None, ci_low=None, ci_high=None, undefined_resamples=0,
        )

    def test_one_unit_gives_a_ratio_but_no_interval(self) -> None:
        result = bootstrap_ratio_of_sums([(3.0, 2.0)])
        assert (result.n, result.ratio, result.ci_low, result.ci_high) == (1, 1.5, None, None)
        assert result.undefined_resamples == 0

    def test_a_constant_ratio_gives_a_degenerate_interval(self) -> None:
        result = bootstrap_ratio_of_sums([(1.0, 2.0), (2.0, 4.0), (4.0, 8.0)])
        assert (result.ratio, result.ci_low, result.ci_high) == (0.5, 0.5, 0.5)
        assert result.undefined_resamples == 0

    def test_a_ninety_percent_interval_lies_inside_the_ninety_five_percent_one(self) -> None:
        units = [(1.0, 2.0), (3.0, 1.0), (2.0, 2.0), (0.5, 1.5), (4.0, 3.0), (1.0, 1.0)]
        wide = bootstrap_ratio_of_sums(units, confidence=0.95)
        narrow = bootstrap_ratio_of_sums(units, confidence=0.90)
        assert wide.ci_low is not None and wide.ci_high is not None
        assert narrow.ci_low is not None and narrow.ci_high is not None
        assert wide.ci_low <= narrow.ci_low <= narrow.ci_high <= wide.ci_high
        assert narrow == bootstrap_ratio_of_sums(units, confidence=0.90)

    def test_a_zero_denominator_sum_gives_no_ratio_and_no_interval(self) -> None:
        result = bootstrap_ratio_of_sums([(1.0, 0.0), (2.0, 0.0)])
        assert (result.n, result.ratio, result.ci_low, result.ci_high) == (2, None, None, None)

    def test_an_undefined_resample_is_dropped_from_the_interval_and_counted(self) -> None:
        # Resampling the second unit twice leaves no denominator: that resample
        # has no ratio. The defined ones are 1 (unit 1 twice) and 2.
        result = bootstrap_ratio_of_sums([(1.0, 1.0), (1.0, 0.0)])
        assert result.ratio == 2.0
        assert 0 < result.undefined_resamples < BOOTSTRAP_RESAMPLES
        assert (result.ci_low, result.ci_high) == (1.0, 2.0)

    @pytest.mark.parametrize('bad', [math.nan, math.inf, -math.inf])
    def test_a_non_finite_value_is_refused(self, bad: float) -> None:
        with pytest.raises(ValueError, match='finite'):
            bootstrap_ratio_of_sums([(1.0, 1.0), (bad, 1.0)])

    def test_an_interval_without_two_units_is_refused(self) -> None:
        with pytest.raises(ValueError, match='interval'):
            RatioOfSums(n=1, ratio=1.0, ci_low=1.0, ci_high=1.0, undefined_resamples=0)

    def test_two_units_with_a_ratio_but_no_interval_are_refused(self) -> None:
        with pytest.raises(ValueError, match='interval'):
            RatioOfSums(n=2, ratio=1.0, ci_low=None, ci_high=None, undefined_resamples=0)
