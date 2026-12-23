"""Seeded percentile bootstraps over paired tasks, for the shadow-eval report.

Three statistics: the mean of paired differences, the difference of two
arms' ratios of sums (such as dollars per usable outcome), and one ratio of
two paired sums (such as a candidate's all-in dollars over the control's).

The unit of replication is one pair, and one pair is one production task:
``shadow_cells``' unique ``(project_id, task_id, shape, candidate)`` index allows
at most one cell per task on a report line, so resampling pairs resamples tasks.
"""

from __future__ import annotations

import math
import random
import statistics
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import TypeVar

__all__ = [
    'BOOTSTRAP_RESAMPLES',
    'BOOTSTRAP_SEED',
    'PairedDifference',
    'RatioDifference',
    'RatioOfSums',
    'bootstrap_mean_ci',
    'bootstrap_ratio_difference',
    'bootstrap_ratio_of_sums',
    'paired_field_difference',
]

BOOTSTRAP_RESAMPLES = 10_000
# Fixed so the same rows always print the same interval. Deliberately not
# ShadowEvalConfig.seed, which seeds cell sampling: a different purpose.
BOOTSTRAP_SEED = 0


@dataclass(frozen=True)
class PairedDifference:
    """The mean paired difference over ``n`` pairs, its interval and the pairs' sample variance (none below two pairs)."""

    n: int
    mean: float | None
    ci_low: float | None
    ci_high: float | None
    variance: float | None = None

    def __post_init__(self) -> None:
        if self.n < 0:
            raise ValueError(f'PairedDifference: n must be >= 0 (got {self.n!r})')
        if (self.mean is None) != (self.n == 0):
            raise ValueError(
                f'PairedDifference: a mean exists exactly when there are pairs '
                f'(got n={self.n!r}, mean={self.mean!r})'
            )
        has_interval = (self.ci_low is not None, self.ci_high is not None)
        if has_interval != (self.n >= 2,) * 2:
            raise ValueError(
                f'PairedDifference: an interval exists exactly when there are two or more '
                f'pairs (got n={self.n!r}, ci=({self.ci_low!r}, {self.ci_high!r}))'
            )
        if (self.variance is not None) != (self.n >= 2):
            raise ValueError(
                f'PairedDifference: a variance exists exactly when there are two or more '
                f'pairs (got n={self.n!r}, variance={self.variance!r})'
            )


def bootstrap_mean_ci(
    differences: Sequence[float],
    *,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    confidence: float = 0.95,
) -> PairedDifference:
    """The mean of *differences* with a percentile-bootstrap interval over pairs."""
    diffs = [_finite(value, 'bootstrap_mean_ci') for value in differences]
    slices = _quantile_slices(confidence)
    n = len(diffs)
    if n == 0:
        return PairedDifference(0, None, None, None)
    mean = statistics.fmean(diffs)
    if n == 1:
        return PairedDifference(1, mean, None, None)
    rng = random.Random(seed)
    resample_means = [statistics.fmean(rng.choices(diffs, k=n)) for _ in range(resamples)]
    cuts = statistics.quantiles(resample_means, n=slices, method='inclusive')
    return PairedDifference(n, mean, cuts[0], cuts[-1], statistics.variance(diffs))


_Side = TypeVar('_Side')


def paired_field_difference(
    pairs: Iterable[tuple[_Side, _Side]], field: Callable[[_Side], float | None],
) -> PairedDifference:
    """*field*, first minus second, over the pairs where both sides recorded it, through bootstrap_mean_ci."""
    differences = []
    for first, second in pairs:
        mine, theirs = field(first), field(second)
        if mine is not None and theirs is not None:
            differences.append(mine - theirs)
    return bootstrap_mean_ci(differences)


RatioUnit = tuple[float, float, float, float]
"""One paired task: (numerator_a, denominator_a, numerator_b, denominator_b)."""


@dataclass(frozen=True)
class RatioDifference:
    """sum(num_a)/sum(den_a) - sum(num_b)/sum(den_b) over ``n`` paired units, with its interval.

    ``difference`` is None when either arm's denominators sum to zero; the
    interval needs two or more units and a difference.
    ``undefined_resamples`` counts the resamples dropped from the percentile
    set because an arm's denominators summed to zero in them.
    """

    n: int
    difference: float | None
    ci_low: float | None
    ci_high: float | None
    undefined_resamples: int

    def __post_init__(self) -> None:
        if self.n < 0 or self.undefined_resamples < 0:
            raise ValueError(
                f'RatioDifference: n and undefined_resamples must be >= 0 '
                f'(got n={self.n!r}, undefined_resamples={self.undefined_resamples!r})'
            )
        has_interval = (self.ci_low is not None, self.ci_high is not None)
        if has_interval != (self.n >= 2 and self.difference is not None,) * 2:
            raise ValueError(
                f'RatioDifference: an interval exists exactly when there is a difference over '
                f'two or more units (got n={self.n!r}, difference={self.difference!r}, '
                f'ci=({self.ci_low!r}, {self.ci_high!r}))'
            )


def bootstrap_ratio_difference(
    units: Sequence[RatioUnit],
    *,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    confidence: float = 0.95,
) -> RatioDifference:
    """The difference of the two arms' ratios of sums, with a percentile-bootstrap interval over units."""
    checked = [
        tuple(_finite(value, 'bootstrap_ratio_difference') for value in unit) for unit in units
    ]
    difference = _ratio_difference(checked)
    ci_low, ci_high, undefined = _percentile_bootstrap(
        checked,
        _ratio_difference,
        resamples=resamples,
        seed=seed,
        confidence=confidence,
        where='bootstrap_ratio_difference',
        undefined_means='left an arm without a denominator',
    )
    return RatioDifference(len(checked), difference, ci_low, ci_high, undefined)


def _ratio_difference(units: Sequence[Sequence[float]]) -> float | None:
    num_a, den_a, num_b, den_b = (math.fsum(unit[i] for unit in units) for i in range(4))
    if not den_a or not den_b:
        return None
    return num_a / den_a - num_b / den_b


RatioOfSumsUnit = tuple[float, float]
"""One paired task: (numerator, denominator)."""


@dataclass(frozen=True)
class RatioOfSums:
    """sum(numerators)/sum(denominators) over ``n`` paired units, with its interval.

    ``ratio`` is None when the denominators sum to zero; the interval needs two
    or more units and a ratio. ``undefined_resamples`` counts the resamples
    dropped from the percentile set because their denominators summed to zero.
    """

    n: int
    ratio: float | None
    ci_low: float | None
    ci_high: float | None
    undefined_resamples: int

    def __post_init__(self) -> None:
        if self.n < 0 or self.undefined_resamples < 0:
            raise ValueError(
                f'RatioOfSums: n and undefined_resamples must be >= 0 '
                f'(got n={self.n!r}, undefined_resamples={self.undefined_resamples!r})'
            )
        has_interval = (self.ci_low is not None, self.ci_high is not None)
        if has_interval != (self.n >= 2 and self.ratio is not None,) * 2:
            raise ValueError(
                f'RatioOfSums: an interval exists exactly when there is a ratio over two or '
                f'more units (got n={self.n!r}, ratio={self.ratio!r}, '
                f'ci=({self.ci_low!r}, {self.ci_high!r}))'
            )


def bootstrap_ratio_of_sums(
    units: Sequence[RatioOfSumsUnit],
    *,
    resamples: int = BOOTSTRAP_RESAMPLES,
    seed: int = BOOTSTRAP_SEED,
    confidence: float = 0.95,
) -> RatioOfSums:
    """The ratio of the units' summed numerators to their summed denominators, with a percentile-bootstrap interval over units."""
    checked = [
        tuple(_finite(value, 'bootstrap_ratio_of_sums') for value in unit) for unit in units
    ]
    ratio = _ratio_of_sums(checked)
    ci_low, ci_high, undefined = _percentile_bootstrap(
        checked,
        _ratio_of_sums,
        resamples=resamples,
        seed=seed,
        confidence=confidence,
        where='bootstrap_ratio_of_sums',
        undefined_means='left no denominator',
    )
    return RatioOfSums(len(checked), ratio, ci_low, ci_high, undefined)


def _ratio_of_sums(units: Sequence[Sequence[float]]) -> float | None:
    numerator, denominator = (math.fsum(unit[i] for unit in units) for i in range(2))
    if not denominator:
        return None
    return numerator / denominator


def _percentile_bootstrap(
    checked: Sequence[Sequence[float]],
    statistic: Callable[[Sequence[Sequence[float]]], float | None],
    *,
    resamples: int,
    seed: int,
    confidence: float,
    where: str,
    undefined_means: str,
) -> tuple[float | None, float | None, int]:
    """The percentile-bootstrap interval of *statistic* over resampled units: the one resampling policy.

    Returns ``(ci_low, ci_high, undefined_resamples)``. There is no interval
    (``None, None, 0``) below two units or when *statistic* is undefined on
    the units themselves. A resample whose statistic is undefined is dropped
    from the percentile set and counted; when every resample is undefined the
    interval cannot be drawn and that is refused, *undefined_means* saying why
    a statistic goes undefined.
    """
    slices = _quantile_slices(confidence)
    n = len(checked)
    if n < 2 or statistic(checked) is None:
        return None, None, 0
    rng = random.Random(seed)
    defined: list[float] = []
    for _ in range(resamples):
        drawn = statistic([checked[i] for i in rng.choices(range(n), k=n)])
        if drawn is not None:
            defined.append(drawn)
    undefined = resamples - len(defined)
    if not defined:
        raise ValueError(
            f'{where}: all {resamples} resamples {undefined_means}, '
            f'so no interval can be drawn (n={n})'
        )
    cuts = statistics.quantiles(defined, n=slices, method='inclusive')
    return cuts[0], cuts[-1], undefined


def _finite(value: float, where: str) -> float:
    if not math.isfinite(value):
        raise ValueError(f'{where}: every value must be finite (got {value!r})')
    return value


def _quantile_slices(confidence: float) -> int:
    """How many equal quantile slices put one whole slice in each tail of *confidence*.

    The interval's endpoints are then the first and last cut points, so 0.95
    maps to 40 slices (2.5% per tail); a confidence whose tail is not 1/k of
    the distribution for a whole k is refused rather than rounded.
    """
    if not 0.0 < confidence < 1.0:
        raise ValueError(f'bootstrap_mean_ci: confidence must lie in (0, 1) (got {confidence!r})')
    slices = round(2.0 / (1.0 - confidence))
    if slices < 2 or not math.isclose(slices * (1.0 - confidence), 2.0):
        raise ValueError(
            f'bootstrap_mean_ci: confidence {confidence!r} leaves a tail of '
            f'{(1.0 - confidence) / 2!r}, which is not 1/k of the distribution for a whole k'
        )
    return slices
