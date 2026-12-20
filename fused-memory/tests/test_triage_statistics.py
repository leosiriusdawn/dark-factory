"""The rollout gates' resampling statistics (PRD plans/write-triage-shadow-prd.md §§4–5, leaf ζ).

Exercises fused_memory/maintenance/triage_statistics.py through its public
seams only: the pinned cluster sampler, the paired whole-parent interval of
the wrong-link drop D, the one-sided ratio bounds of full-phase monitoring and
the sequential look schedule.
"""

from __future__ import annotations

import math
import random
import statistics
from fractions import Fraction

import pytest

from fused_memory.maintenance.triage_statistics import (
    DECISION_DRAWS,
    DECISION_SEED,
    MAX_DRAWS,
    SAMPLER_VERSION,
    PairedCluster,
    RatioStatistic,
    ResamplingCancelled,
    Side,
    StatisticsRefusal,
    draws_for_tail,
    look_draws,
    look_tail,
    nearest_rank,
    paired_difference,
    paired_interval,
    ratio_bounds,
    resample_totals,
)

# ---------------------------------------------------------------------------
# The synthetic distinct-parent cohort of the PRD's Report ↔ authority row:
# 500 matched links, 150 wrong, 30 vetoes of which 25 wrong → 125/470 retained.
# ---------------------------------------------------------------------------


def _link(index: int, *, wrong: bool, vetoed: bool) -> PairedCluster:
    return PairedCluster(
        key=('proj', f'parent-{index:04d}'),
        matched=1,
        matched_wrong=int(wrong),
        retained=0 if vetoed else 1,
        retained_wrong=0 if vetoed else int(wrong),
    )


def synthetic_links() -> list[PairedCluster]:
    kinds = [(True, True)] * 25 + [(False, True)] * 5 + [(True, False)] * 125 + [(False, False)] * 345
    return [_link(i, wrong=wrong, vetoed=vetoed) for i, (wrong, vetoed) in enumerate(kinds)]


def _independent_lower_bound(clusters: list[PairedCluster], *, seed: int, draws: int) -> float:
    """A plain index-resampling bootstrap, written independently of the module under test."""
    rng = random.Random(seed)
    n = len(clusters)
    values = []
    for _ in range(draws):
        m = mw = r = rw = 0
        for _ in range(n):
            c = clusters[rng.randrange(n)]
            m, mw, r, rw = m + c.matched, mw + c.matched_wrong, r + c.retained, rw + c.retained_wrong
        values.append(100 * (mw / m - rw / r))
    values.sort()
    return values[math.ceil(draws / 40) - 1]


# ---------------------------------------------------------------------------
# The pinned sampler.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('hits', 'clusters'), [(300, 1000), (3, 1000), (900, 1000), (1, 2)])
def test_resampled_totals_follow_the_binomial_of_resampling_with_replacement(hits: int, clusters: int) -> None:
    profiles = [(1,)] * hits + [(0,)] * (clusters - hits)
    draws = 4000
    totals = [t[0] for t in resample_totals(profiles, seed=7, draws=draws)]
    p = hits / clusters
    mean, var = clusters * p, clusters * p * (1 - p)
    assert len(totals) == draws
    assert abs(statistics.fmean(totals) - mean) < 4 * math.sqrt(var / draws)
    assert statistics.pvariance(totals) == pytest.approx(var, rel=0.15)
    assert all(0 <= t <= clusters for t in totals)


def test_every_draw_resamples_exactly_as_many_clusters_as_there_are() -> None:
    profiles = [(1, 2), (1, 0), (1, 5), (1, 5), (1, 1)]
    for count, weight in resample_totals(profiles, seed=3, draws=500):
        assert count == len(profiles)
        assert 0 <= weight <= 5 * len(profiles)


def test_the_sampler_is_reproducible_per_seed_and_blind_to_cluster_order() -> None:
    profiles = [(1, 1)] * 40 + [(1, 0)] * 60 + [(2, 1)] * 7
    first = list(resample_totals(profiles, seed=11, draws=200))
    assert first == list(resample_totals(list(reversed(profiles)), seed=11, draws=200))
    assert first != list(resample_totals(profiles, seed=12, draws=200))


def test_cancel_stops_the_sampler_and_a_quiet_cancel_lets_it_finish() -> None:
    profiles = [(1,)] * 10 + [(0,)] * 10
    with pytest.raises(ResamplingCancelled):
        list(resample_totals(profiles, seed=1, draws=5000, cancel=lambda: True))
    assert len(list(resample_totals(profiles, seed=1, draws=5000, cancel=lambda: False))) == 5000


# ---------------------------------------------------------------------------
# Percentiles and the look schedule.
# ---------------------------------------------------------------------------


def test_nearest_rank_takes_the_ceiling_rank_never_interpolating() -> None:
    ordered = [float(v) for v in range(1, 101)]
    assert nearest_rank(ordered, Fraction(1, 40)) == 3.0
    assert nearest_rank(ordered, Fraction(39, 40)) == 98.0
    assert nearest_rank(ordered, Fraction(1, 10_000)) == 1.0
    assert nearest_rank(ordered, Fraction(1)) == 100.0


def test_each_look_spends_its_own_tail_with_at_least_a_hundred_draws_in_it() -> None:
    assert look_tail(1) == Fraction(1, 200)
    assert look_tail(3) == Fraction(1, 1200)
    assert [look_draws(j) for j in (1, 2, 9)] == [20_000, 60_000, 900_000]
    assert look_draws(9) <= MAX_DRAWS < look_draws(10)
    assert draws_for_tail(Fraction(1, 40)) == 4_000
    assert sum(look_tail(j) for j in range(1, 200)) < Fraction(1, 100)
    with pytest.raises(ValueError, match='look'):
        look_tail(0)


# ---------------------------------------------------------------------------
# The paired interval of D.
# ---------------------------------------------------------------------------


def test_the_drop_is_exact_and_unrounded() -> None:
    assert paired_difference(150, 500, 125, 470) == 100 * (Fraction(150, 500) - Fraction(125, 470))
    drop = paired_difference(150, 500, 125, 470)
    assert drop is not None and float(drop) == pytest.approx(3.4043, abs=1e-4)
    assert paired_difference(300, 1000, 243, 900) == Fraction(3)
    assert paired_difference(0, 0, 0, 0) is None
    assert paired_difference(5, 10, 0, 0) is None


def test_distinct_parents_give_a_lower_bound_near_two_points_as_an_independent_resample_does() -> None:
    links = synthetic_links()
    interval = paired_interval(links)
    assert interval.refusal is None
    assert (interval.matched, interval.matched_wrong, interval.retained, interval.retained_wrong) == (500, 150, 470, 125)
    assert interval.point == pytest.approx(3.4043, abs=1e-4)
    assert interval.draws == DECISION_DRAWS and interval.seed == DECISION_SEED
    assert interval.sampler_version == SAMPLER_VERSION and interval.invalid == 0
    assert interval.clusters == 500
    assert interval.lower is not None and interval.upper is not None and interval.point is not None
    assert 1.6 < interval.lower < 2.4
    assert interval.lower < interval.point < interval.upper
    independent = _independent_lower_bound(links, seed=99, draws=4000)
    assert interval.lower == pytest.approx(independent, abs=0.4)


def test_the_interval_is_reproducible_and_publishes_its_inputs() -> None:
    links = synthetic_links()
    first = paired_interval(links, draws=2000)
    assert first == paired_interval(list(reversed(links)), draws=2000)
    assert first != paired_interval(links, draws=2000, seed=DECISION_SEED + 1)
    record = first.as_record()
    assert record['seed'] == DECISION_SEED and record['draws'] == 2000
    assert record['sampler_version'] == SAMPLER_VERSION
    assert record['lower'] == first.lower and record['refusal'] is None


def test_the_same_vetoes_concentrated_on_one_parent_span_zero() -> None:
    links = [c for c in synthetic_links() if c.retained]
    concentrated = PairedCluster(key=('proj', 'one-parent'), matched=30, matched_wrong=25, retained=0, retained_wrong=0)
    interval = paired_interval([*links, concentrated], draws=4000)
    assert interval.refusal is None
    assert interval.point == pytest.approx(3.4043, abs=1e-4)
    assert interval.lower is not None and interval.lower <= 0.0


@pytest.mark.parametrize('clusters', [
    [],
    [PairedCluster(key=('p', 'a'), matched=3, matched_wrong=2, retained=0, retained_wrong=0)],
])
def test_an_empty_denominator_refuses_without_resampling(clusters: list[PairedCluster]) -> None:
    interval = paired_interval(clusters)
    assert interval.refusal is StatisticsRefusal.EMPTY_DENOMINATOR
    assert interval.point is None and interval.lower is None and interval.upper is None


def test_an_invalid_replicate_refuses_the_interval() -> None:
    clusters = [
        PairedCluster(key=('p', 'vetoed'), matched=1, matched_wrong=1, retained=0, retained_wrong=0),
        PairedCluster(key=('p', 'kept'), matched=1, matched_wrong=0, retained=1, retained_wrong=0),
    ]
    interval = paired_interval(clusters, draws=200)
    assert interval.refusal is StatisticsRefusal.INVALID_REPLICATE
    assert interval.invalid > 0
    assert interval.point == pytest.approx(50.0)
    assert interval.lower is None and interval.upper is None


@pytest.mark.parametrize(('field', 'value'), [
    ('matched_wrong', 4), ('retained', 4), ('retained_wrong', 2), ('matched', -1),
])
def test_a_cluster_whose_counts_contradict_each_other_is_refused(field: str, value: int) -> None:
    counts = {'matched': 3, 'matched_wrong': 1, 'retained': 2, 'retained_wrong': 1}
    counts[field] = value
    with pytest.raises(ValueError, match=field):
        PairedCluster(key=('p', 'x'), **counts)


def test_a_cancelled_interval_raises() -> None:
    with pytest.raises(ResamplingCancelled):
        paired_interval(synthetic_links(), cancel=lambda: True)


# ---------------------------------------------------------------------------
# One-sided ratio bounds.
# ---------------------------------------------------------------------------

#: Profile dims: (writes, avoided by reader one, avoided by reader two).
_MEAN_AVOIDED = RatioStatistic(numerator=(1, 2), denominator=(0,), scale=Fraction(50), side=Side.UPPER)
_LOSS_RATE = RatioStatistic(numerator=(1,), denominator=(0,), scale=Fraction(100), side=Side.LOWER)


def _monitoring_profiles() -> list[tuple[int, int, int]]:
    return [(1, 1, 1)] * 20 + [(1, 1, 0)] * 5 + [(1, 0, 0)] * 975


def test_ratio_bounds_bracket_the_point_on_the_side_asked() -> None:
    tail = Fraction(1, 200)
    bounds = ratio_bounds(
        _monitoring_profiles(), {'mean_avoided': _MEAN_AVOIDED, 'loss': _LOSS_RATE}, tail=tail, seed=5,
    )
    mean, loss = bounds['mean_avoided'], bounds['loss']
    assert mean.point == pytest.approx(50 * 45 / 1000)
    assert (mean.numerator, mean.denominator) == (45, 1000)
    assert mean.bound is not None and mean.point is not None and mean.bound > mean.point
    assert loss.point == pytest.approx(2.5)
    assert loss.bound is not None and loss.point is not None and loss.bound < loss.point
    assert mean.draws == draws_for_tail(tail) == 20_000
    assert mean.refusal is None and mean.side is Side.UPPER and loss.side is Side.LOWER


def test_a_smaller_tail_widens_the_bound() -> None:
    profiles = _monitoring_profiles()
    wide = ratio_bounds(profiles, {'m': _MEAN_AVOIDED}, tail=Fraction(1, 1200), seed=5)['m']
    narrow = ratio_bounds(profiles, {'m': _MEAN_AVOIDED}, tail=Fraction(1, 200), seed=5)['m']
    assert wide.bound is not None and narrow.bound is not None
    assert wide.bound >= narrow.bound


def test_ratio_bounds_refuse_past_the_draw_cap_and_on_an_empty_denominator() -> None:
    capped = ratio_bounds(_monitoring_profiles(), {'m': _MEAN_AVOIDED}, tail=look_tail(10), seed=5)['m']
    assert capped.refusal is StatisticsRefusal.DRAW_CAP and capped.bound is None
    assert capped.point == pytest.approx(2.25)
    empty = ratio_bounds([(0, 0, 0)] * 4, {'m': _MEAN_AVOIDED}, tail=Fraction(1, 40), seed=5)['m']
    assert empty.refusal is StatisticsRefusal.EMPTY_DENOMINATOR and empty.point is None
