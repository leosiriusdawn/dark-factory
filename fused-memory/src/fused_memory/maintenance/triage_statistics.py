"""Whole-cluster resampling for the write-triage rollout gates (PRD plans/write-triage-shadow-prd.md §§4–5, leaf ζ).

Pure and stdlib-only: no I/O, no clock, no global random state. The gates in
``maintenance/triage_gates.py`` call it from a worker thread.

**The sampler.** A cluster is one (project, earlier record) parent, or a
standalone write as a singleton, reduced to a *profile*: a vector of counts.
Drawing N clusters with replacement and summing their profiles has the same
distribution as drawing a Multinomial(N, m_k/N) over the K distinct profiles,
where m_k is the number of clusters with profile k. Each draw therefore costs
K exact conditional binomials rather than N index draws. That makes a
full-phase look affordable: up to 900,000 draws over as many as 256k singleton
writes. Profiles are taken in sorted order, so a draw depends on the counts and
not on cluster ids or their order. Every variate comes from
``random.Random(seed).random()``, the one stream Python guarantees across
versions. :data:`SAMPLER_VERSION` pins the algorithm.

**Percentiles** are nearest-rank: the value at 1-based rank ``ceil(q·n)``.
Tails are exact :class:`~fractions.Fraction`\\ s, so a rank never moves on
float rounding.
"""

from __future__ import annotations

import math
import random
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from fractions import Fraction
from typing import Any, Final

__all__ = [
    'DECISION_DRAWS',
    'DECISION_SEED',
    'DECISION_TAIL',
    'MAX_DRAWS',
    'MIN_TAIL_DRAWS',
    'SAMPLER_VERSION',
    'PairedCluster',
    'PairedInterval',
    'RateBound',
    'RatioStatistic',
    'ResamplingCancelled',
    'Side',
    'StatisticsRefusal',
    'draws_for_tail',
    'look_draws',
    'look_tail',
    'nearest_rank',
    'paired_difference',
    'paired_interval',
    'ratio_bounds',
    'resample_totals',
]

#: Bump when the sampler, its variate algorithms or the profile order change.
SAMPLER_VERSION: Final = 1
#: The frozen study seed (PRD §4).
DECISION_SEED: Final = 1580701
DECISION_DRAWS: Final = 10_000
#: Each tail of the two-sided 95% decision interval.
DECISION_TAIL: Final = Fraction(1, 40)
#: The most draws one bound may take; a look needing more requires a fresh epoch (PRD §5).
MAX_DRAWS: Final = 1_000_000
#: The fewest draws a one-sided tail may rest on (PRD §5).
MIN_TAIL_DRAWS: Final = 100
#: The overall error a full phase's sequential looks share: look j spends 0.01/(j(j+1)).
_LOOK_BUDGET: Final = Fraction(1, 100)
#: Draws between two cancellation checks.
_BATCH: Final = 1_000
#: Below this mean the binomial is drawn by the geometric method, at or above it by BTRS.
_BTRS_MIN_MEAN: Final = 10.0


class StatisticsRefusal(StrEnum):
    """Why a statistic carries no bound."""

    #: The observed cohort has an empty denominator: there is nothing to resample.
    EMPTY_DENOMINATOR = 'empty_denominator'
    #: Some resample had an empty denominator, so the percentile would be taken over a biased subset.
    INVALID_REPLICATE = 'invalid_replicate'
    #: The tail needs more than :data:`MAX_DRAWS` draws.
    DRAW_CAP = 'draw_cap'


class ResamplingCancelled(RuntimeError):
    """The caller's cancel callable asked the sampler to stop."""


class Side(StrEnum):
    LOWER = 'lower'
    UPPER = 'upper'


# ---------------------------------------------------------------------------
# Exact variates over random().
# ---------------------------------------------------------------------------


def _binomial(rng: random.Random, n: int, p: float) -> int:
    """One Binomial(n, p) variate: Devroye's geometric method for a small mean, else Hörmann's BTRS."""
    if n <= 0 or p <= 0.0:
        return 0
    if p >= 1.0:
        return n
    if p > 0.5:
        return n - _binomial(rng, n, 1.0 - p)
    if n * p < _BTRS_MIN_MEAN:
        return _binomial_geometric(rng, n, p)
    return _binomial_btrs(rng, n, p)


def _binomial_geometric(rng: random.Random, n: int, p: float) -> int:
    """Count successes by summing geometric gaps between them; O(np) expected."""
    log_q = math.log2(1.0 - p)
    successes = position = 0
    while True:
        # 1 - random() lies in (0, 1], so its logarithm is finite.
        position += math.floor(math.log2(1.0 - rng.random()) / log_q) + 1
        if position > n:
            return successes
        successes += 1


def _binomial_btrs(rng: random.Random, n: int, p: float) -> int:
    """Transformed rejection with squeeze (Hörmann 1993) for n·p ≥ 10 and p ≤ 0.5."""
    spq = math.sqrt(n * p * (1.0 - p))
    b = 1.15 + 2.53 * spq
    a = -0.0873 + 0.0248 * b + 0.01 * p
    c = n * p + 0.5
    vr = 0.92 - 4.2 / b
    alpha = (2.83 + 5.1 / b) * spq
    lpq = math.log(p / (1.0 - p))
    mode = math.floor((n + 1) * p)
    h = math.lgamma(mode + 1) + math.lgamma(n - mode + 1)
    while True:
        u = rng.random() - 0.5
        v = rng.random()
        us = 0.5 - abs(u)
        if us <= 0.0:
            continue
        k = math.floor((2.0 * a / us + b) * u + c)
        if k < 0 or k > n:
            continue
        if us >= 0.07 and v <= vr:
            return k
        v *= alpha / (a / (us * us) + b)
        if v > 0.0 and math.log(v) <= h - math.lgamma(k + 1) - math.lgamma(n - k + 1) + (k - mode) * lpq:
            return k


def _multinomial(rng: random.Random, n: int, weights: Sequence[int]) -> list[int]:
    """How many of *n* draws land on each category, drawn with weights *weights*, by conditional binomials."""
    counts: list[int] = []
    remaining, remaining_weight = n, sum(weights)
    for weight in weights[:-1]:
        drawn = _binomial(rng, remaining, weight / remaining_weight) if remaining else 0
        counts.append(drawn)
        remaining -= drawn
        remaining_weight -= weight
    counts.append(remaining)
    return counts


def resample_totals(
    profiles: Sequence[Sequence[int]],
    *,
    seed: int,
    draws: int,
    cancel: Callable[[], bool] | None = None,
) -> Iterator[tuple[int, ...]]:
    """Yield *draws* totals, each the sum of ``len(profiles)`` profiles drawn with replacement.

    *cancel* is consulted before every batch of draws; :class:`ResamplingCancelled`
    ends the iteration when it answers True.
    """
    if not profiles:
        return
    kinds = sorted(Counter(tuple(profile) for profile in profiles).items())
    vectors = [vector for vector, _ in kinds]
    weights = [count for _, count in kinds]
    width = len(vectors[0])
    if any(len(vector) != width for vector in vectors):
        raise ValueError(f'every profile has the same width; got widths {sorted({len(v) for v in vectors})}')
    rng = random.Random(seed)
    n = len(profiles)
    for draw in range(draws):
        if cancel is not None and draw % _BATCH == 0 and cancel():
            raise ResamplingCancelled(f'resampling cancelled after {draw} of {draws} draws')
        counts = _multinomial(rng, n, weights)
        yield tuple(
            sum(count * vector[dim] for count, vector in zip(counts, vectors, strict=True) if count)
            for dim in range(width)
        )


# ---------------------------------------------------------------------------
# Percentiles and the look schedule.
# ---------------------------------------------------------------------------


def nearest_rank(ordered: Sequence[float], q: Fraction) -> float:
    """The *q* quantile of the ascending *ordered*: the value at 1-based rank ``ceil(q·n)``, at least 1."""
    if not ordered:
        raise ValueError('a percentile of no values is undefined')
    if not 0 <= q <= 1:
        raise ValueError(f'a quantile lies in [0, 1]; got {q}')
    rank = max(1, math.ceil(q * len(ordered)))
    return ordered[rank - 1]


def look_tail(look: int) -> Fraction:
    """The one-sided tail probability full-phase look *look* (from 1) spends on each metric."""
    if isinstance(look, bool) or not isinstance(look, int) or look < 1:
        raise ValueError(f'a look is numbered from 1; got {look!r}')
    return _LOOK_BUDGET / (look * (look + 1))


def draws_for_tail(tail: Fraction) -> int:
    """The fewest draws that put :data:`MIN_TAIL_DRAWS` draws in a *tail*."""
    if not 0 < tail < 1:
        raise ValueError(f'a tail probability lies in (0, 1); got {tail}')
    return math.ceil(MIN_TAIL_DRAWS / tail)


def look_draws(look: int) -> int:
    return draws_for_tail(look_tail(look))


# ---------------------------------------------------------------------------
# The paired interval of D.
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PairedCluster:
    """One (project, parent) cluster of matched links: how many, how many wrong, and of those kept."""

    key: tuple[str, str]
    matched: int
    matched_wrong: int
    retained: int
    retained_wrong: int

    def __post_init__(self) -> None:
        for name in ('matched', 'matched_wrong', 'retained', 'retained_wrong'):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f'{name} is a non-negative int; got {value!r}')
        if self.matched_wrong > self.matched:
            raise ValueError(f'matched_wrong={self.matched_wrong} exceeds matched={self.matched}')
        if self.retained > self.matched:
            raise ValueError(f'retained={self.retained} exceeds matched={self.matched}')
        if self.retained_wrong > min(self.retained, self.matched_wrong):
            raise ValueError(
                f'retained_wrong={self.retained_wrong} exceeds retained={self.retained} '
                f'or matched_wrong={self.matched_wrong}',
            )
        if self.matched - self.retained < self.matched_wrong - self.retained_wrong:
            raise ValueError(
                f'retained_wrong={self.retained_wrong} leaves more wrong links vetoed than '
                f'{self.matched - self.retained} vetoes',
            )

    @property
    def profile(self) -> tuple[int, int, int, int]:
        return (self.matched, self.matched_wrong, self.retained, self.retained_wrong)


def paired_difference(matched_wrong: int, matched: int, retained_wrong: int, retained: int) -> Fraction | None:
    """D in points, exactly: ``100·(matched_wrong/matched − retained_wrong/retained)``; None on an empty denominator."""
    if matched == 0 or retained == 0:
        return None
    return 100 * (Fraction(matched_wrong, matched) - Fraction(retained_wrong, retained))


@dataclass(frozen=True, slots=True)
class PairedInterval:
    """D's point estimate, its percentile interval, and everything that reproduces it."""

    point: float | None
    lower: float | None
    upper: float | None
    matched: int
    matched_wrong: int
    retained: int
    retained_wrong: int
    clusters: int
    draws: int
    invalid: int
    seed: int
    tail: Fraction
    sampler_version: int
    refusal: StatisticsRefusal | None

    @property
    def exact_point(self) -> Fraction | None:
        return paired_difference(self.matched_wrong, self.matched, self.retained_wrong, self.retained)

    def as_record(self) -> dict[str, Any]:
        return {
            'point': self.point,
            'lower': self.lower,
            'upper': self.upper,
            'matched': self.matched,
            'matched_wrong': self.matched_wrong,
            'retained': self.retained,
            'retained_wrong': self.retained_wrong,
            'clusters': self.clusters,
            'draws': self.draws,
            'invalid': self.invalid,
            'seed': self.seed,
            'tail': str(self.tail),
            'sampler_version': self.sampler_version,
            'refusal': None if self.refusal is None else self.refusal.value,
        }


def paired_interval(
    clusters: Sequence[PairedCluster],
    *,
    seed: int = DECISION_SEED,
    draws: int = DECISION_DRAWS,
    tail: Fraction = DECISION_TAIL,
    cancel: Callable[[], bool] | None = None,
) -> PairedInterval:
    """D over whole *clusters*, with its nearest-rank ``[tail, 1 − tail]`` bootstrap interval.

    Each draw recomputes both fractions over the same resampled clusters, so
    membership stays paired. An empty denominator, observed or in any draw,
    refuses the bounds.
    """
    totals = tuple(sum(dim) for dim in zip(*(c.profile for c in clusters), strict=True)) or (0, 0, 0, 0)
    matched, matched_wrong, retained, retained_wrong = totals
    exact = paired_difference(matched_wrong, matched, retained_wrong, retained)

    def interval(
        lower: float | None, upper: float | None, invalid: int, refusal: StatisticsRefusal | None, used: int,
    ) -> PairedInterval:
        return PairedInterval(
            point=None if exact is None else float(exact), lower=lower, upper=upper,
            matched=matched, matched_wrong=matched_wrong, retained=retained, retained_wrong=retained_wrong,
            clusters=len(clusters), draws=used, invalid=invalid, seed=seed, tail=tail,
            sampler_version=SAMPLER_VERSION, refusal=refusal,
        )

    if exact is None:
        return interval(None, None, 0, StatisticsRefusal.EMPTY_DENOMINATOR, 0)
    values: list[float] = []
    invalid = 0
    for m, mw, r, rw in resample_totals([c.profile for c in clusters], seed=seed, draws=draws, cancel=cancel):
        if m == 0 or r == 0:
            invalid += 1
        else:
            values.append(100 * (mw / m - rw / r))
    if invalid:
        return interval(None, None, invalid, StatisticsRefusal.INVALID_REPLICATE, draws)
    values.sort()
    return interval(nearest_rank(values, tail), nearest_rank(values, 1 - tail), 0, None, draws)


# ---------------------------------------------------------------------------
# One-sided ratio bounds.
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RatioStatistic:
    """``scale · Σ numerator dims / Σ denominator dims`` of a resampled total, bounded on *side*."""

    numerator: tuple[int, ...]
    denominator: tuple[int, ...]
    scale: Fraction
    side: Side

    def of(self, total: Sequence[int]) -> float | None:
        denominator = sum(total[dim] for dim in self.denominator)
        if denominator == 0:
            return None
        return float(self.scale * Fraction(sum(total[dim] for dim in self.numerator), denominator))


@dataclass(frozen=True, slots=True)
class RateBound:
    """One ratio's observed value and its one-sided bound at *tail*."""

    point: float | None
    bound: float | None
    side: Side
    numerator: int
    denominator: int
    tail: Fraction
    draws: int
    invalid: int
    seed: int
    sampler_version: int
    refusal: StatisticsRefusal | None

    def as_record(self) -> dict[str, Any]:
        return {
            'point': self.point,
            'bound': self.bound,
            'side': self.side.value,
            'numerator': self.numerator,
            'denominator': self.denominator,
            'tail': str(self.tail),
            'draws': self.draws,
            'invalid': self.invalid,
            'seed': self.seed,
            'sampler_version': self.sampler_version,
            'refusal': None if self.refusal is None else self.refusal.value,
        }


def ratio_bounds(
    profiles: Sequence[Sequence[int]],
    statistics: Mapping[str, RatioStatistic],
    *,
    tail: Fraction,
    seed: int,
    draws: int | None = None,
    cancel: Callable[[], bool] | None = None,
) -> dict[str, RateBound]:
    """Each named statistic's one-sided bound at *tail*, all from the same resampled totals.

    *draws* defaults to :func:`draws_for_tail`; past :data:`MAX_DRAWS` nothing
    is resampled and every bound refuses with DRAW_CAP.
    """
    used = draws_for_tail(tail) if draws is None else draws
    width = len(profiles[0]) if profiles else 0
    observed = tuple(sum(profile[dim] for profile in profiles) for dim in range(width))

    def bound(name: str, value: float | None, invalid: int, refusal: StatisticsRefusal | None, n: int) -> RateBound:
        statistic = statistics[name]
        return RateBound(
            point=statistic.of(observed) if observed else None, bound=value, side=statistic.side,
            numerator=sum(observed[dim] for dim in statistic.numerator) if observed else 0,
            denominator=sum(observed[dim] for dim in statistic.denominator) if observed else 0,
            tail=tail, draws=n, invalid=invalid, seed=seed, sampler_version=SAMPLER_VERSION, refusal=refusal,
        )

    results: dict[str, RateBound] = {}
    live: list[str] = []
    for name, statistic in statistics.items():
        if not observed or statistic.of(observed) is None:
            results[name] = bound(name, None, 0, StatisticsRefusal.EMPTY_DENOMINATOR, 0)
        elif used > MAX_DRAWS:
            results[name] = bound(name, None, 0, StatisticsRefusal.DRAW_CAP, 0)
        else:
            live.append(name)
    if not live:
        return results
    values: dict[str, list[float]] = {name: [] for name in live}
    invalid: Counter[str] = Counter()
    for total in resample_totals(profiles, seed=seed, draws=used, cancel=cancel):
        for name in live:
            value = statistics[name].of(total)
            if value is None:
                invalid[name] += 1
            else:
                values[name].append(value)
    for name in live:
        if invalid[name]:
            results[name] = bound(name, None, invalid[name], StatisticsRefusal.INVALID_REPLICATE, used)
            continue
        ordered = sorted(values[name])
        q = tail if statistics[name].side is Side.LOWER else 1 - tail
        results[name] = bound(name, nearest_rank(ordered, q), 0, None, used)
    return {name: results[name] for name in statistics}
