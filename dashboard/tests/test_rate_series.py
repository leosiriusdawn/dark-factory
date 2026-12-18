"""Tests for dashboard.data.rate_series — the one pure rate-series builder.

Pins the contract declared in ``plans/dashboard-unified-rate-card-prd.md``
§5 C1 (public types, the ``RATE_WINDOW_SPEC`` ladder, the computation and
edge-case invariants, and the item 7 wire) and the §6 arithmetic of rows 1-6.

Every instant here is a fixed tz-aware literal: these tests read no clock,
exactly as the code under test does not. Property tests are seeded
``random.Random`` loops, so a failing case names its seed in the test id.
"""

from __future__ import annotations

import copy
import dataclasses
import json
import math
import random
import re
from datetime import UTC, datetime, timedelta, timezone
from itertools import pairwise

import pytest

from dashboard.data.datum import DatumContractError, DatumInvariant, DatumState, validate_datum
from dashboard.data.rate_series import (
    DEFAULT_FIXED_ORIGIN,
    HOLE_PRECEDENCE,
    MONDAY_1970_EPOCH,
    RATE_WINDOW_SPEC,
    CalendarStep,
    CalendarUnit,
    CumulativeSample,
    FixedStep,
    HourlyCount,
    RateMark,
    RateSeriesContractError,
    RateSeriesInvariant,
    RatioSpec,
    TickLabel,
    WeightedInstant,
    align_ceil,
    align_floor,
    build_rate_series,
    rate_series_datum,
    validate_rate_series,
)

# The PRD §5 C1 item 1 example instant, and an hour-aligned sibling for the
# item 7 wire example. Named, not inlined, so a reader sees which arithmetic a
# test intends.
NOW_1347 = datetime(2026, 12, 18, 13, 47, tzinfo=UTC)
NOW_ALIGNED = datetime(2026, 12, 18, 14, tzinfo=UTC)

# The `all` tick candidates of §5 C1's ladder table, in search order.
ALL_TICK_CANDIDATES = (
    FixedStep(minutes=15),
    FixedStep(minutes=30),
    FixedStep(minutes=60),
    FixedStep(minutes=180),
    FixedStep(minutes=360),
    FixedStep(minutes=720),
    FixedStep(minutes=1440),
    FixedStep(minutes=2 * 1440),
    FixedStep(minutes=3 * 1440),
    FixedStep(minutes=7 * 1440, origin=MONDAY_1970_EPOCH),
    FixedStep(minutes=14 * 1440, origin=MONDAY_1970_EPOCH),
    CalendarStep(unit=CalendarUnit.MONTH),
    CalendarStep(unit=CalendarUnit.MONTH, count=2),
    CalendarStep(unit=CalendarUnit.QUARTER),
    CalendarStep(unit=CalendarUnit.MONTH, count=6),
    CalendarStep(unit=CalendarUnit.YEAR),
)


def _build(**overrides):
    """build_rate_series with test defaults: one empty weighted key on 24h at NOW_1347."""
    kwargs: dict = {
        'sources': {'landings': ()},
        'source_kind': 'weighted_instants',
        'window_key': '24h',
        'now': NOW_1347,
        'unit': 'landings/day',
    }
    kwargs.update(overrides)
    return build_rate_series(**kwargs)


# --- Section 1: UTC time grid ------------------------------------------------


class TestStepConstructors:
    @pytest.mark.parametrize('minutes', [0, -15])
    def test_fixed_step_rejects_non_positive_minutes(self, minutes):
        with pytest.raises(ValueError, match=rf'minutes.*{minutes}'):
            FixedStep(minutes=minutes)

    def test_fixed_step_rejects_naive_origin(self):
        with pytest.raises(ValueError, match='origin'):
            FixedStep(minutes=60, origin=datetime(1970, 1, 1))

    def test_calendar_step_rejects_unknown_unit(self):
        with pytest.raises(ValueError, match="unit.*'fortnight'"):
            CalendarStep(unit='fortnight')  # pyright: ignore[reportArgumentType]

    def test_calendar_step_rejects_zero_count(self):
        with pytest.raises(ValueError, match='count.*0'):
            CalendarStep(unit=CalendarUnit.MONTH, count=0)

    def test_calendar_step_months(self):
        assert CalendarStep(unit=CalendarUnit.QUARTER).months == 3
        assert CalendarStep(unit=CalendarUnit.YEAR, count=1).months == 12
        assert CalendarStep(unit=CalendarUnit.MONTH, count=2).months == 2

    def test_calendar_step_accepts_the_prd_plain_string(self):
        assert CalendarStep(unit='quarter').unit is CalendarUnit.QUARTER  # pyright: ignore[reportArgumentType]


class TestAlignFixed:
    def test_quarter_hour_at_1347(self):
        step = FixedStep(minutes=15)
        assert align_floor(NOW_1347, step) == datetime(2026, 12, 18, 13, 45, tzinfo=UTC)
        assert align_ceil(NOW_1347, step) == NOW_ALIGNED

    def test_aligned_instant_is_unchanged(self):
        step = FixedStep(minutes=15)
        assert align_floor(NOW_ALIGNED, step) == NOW_ALIGNED
        assert align_ceil(NOW_ALIGNED, step) == NOW_ALIGNED

    def test_week_on_monday_origin(self):
        thursday = datetime(2026, 12, 17, 9, 30, tzinfo=UTC)
        step = FixedStep(minutes=7 * 1440, origin=MONDAY_1970_EPOCH)
        assert align_floor(thursday, step) == datetime(2026, 12, 14, tzinfo=UTC)
        assert align_ceil(thursday, step) == datetime(2026, 12, 21, tzinfo=UTC)

    def test_three_days_on_default_origin(self):
        step = FixedStep(minutes=3 * 1440)
        floored = align_floor(NOW_1347, step)
        assert (floored - DEFAULT_FIXED_ORIGIN) % timedelta(days=3) == timedelta(0)
        assert floored <= NOW_1347 < floored + timedelta(days=3)

    def test_pre_origin_instants_floor_down(self):
        step = FixedStep(minutes=60)
        before = datetime(1969, 12, 31, 23, 30, tzinfo=UTC)
        assert align_floor(before, step) == datetime(1969, 12, 31, 23, tzinfo=UTC)
        assert align_ceil(before, step) == DEFAULT_FIXED_ORIGIN

    def test_non_utc_offset_is_normalised(self):
        plus_two = NOW_1347.astimezone(timezone(timedelta(hours=2)))
        floored = align_floor(plus_two, FixedStep(minutes=15))
        assert floored == datetime(2026, 12, 18, 13, 45, tzinfo=UTC)
        assert floored.utcoffset() == timedelta(0)


class TestAlignCalendar:
    def test_month(self):
        step = CalendarStep(unit=CalendarUnit.MONTH)
        assert align_floor(NOW_1347, step) == datetime(2026, 12, 1, tzinfo=UTC)
        assert align_ceil(NOW_1347, step) == datetime(2027, 1, 1, tzinfo=UTC)

    def test_quarter(self):
        step = CalendarStep(unit=CalendarUnit.QUARTER)
        assert align_floor(NOW_1347, step) == datetime(2026, 10, 1, tzinfo=UTC)
        assert align_ceil(NOW_1347, step) == datetime(2027, 1, 1, tzinfo=UTC)

    def test_year(self):
        step = CalendarStep(unit=CalendarUnit.YEAR)
        assert align_floor(NOW_1347, step) == datetime(2026, 1, 1, tzinfo=UTC)
        assert align_ceil(NOW_1347, step) == datetime(2027, 1, 1, tzinfo=UTC)

    def test_two_months_align_to_odd_months(self):
        step = CalendarStep(unit=CalendarUnit.MONTH, count=2)
        assert align_floor(NOW_1347, step) == datetime(2026, 11, 1, tzinfo=UTC)
        assert align_floor(datetime(2026, 2, 10, tzinfo=UTC), step) == datetime(
            2026, 1, 1, tzinfo=UTC,
        )
        assert align_ceil(datetime(2026, 2, 10, tzinfo=UTC), step) == datetime(
            2026, 3, 1, tzinfo=UTC,
        )

    def test_six_months_align_to_january_and_july(self):
        step = CalendarStep(unit=CalendarUnit.MONTH, count=6)
        assert align_floor(NOW_1347, step) == datetime(2026, 7, 1, tzinfo=UTC)
        assert align_ceil(NOW_1347, step) == datetime(2027, 1, 1, tzinfo=UTC)

    def test_first_of_month_is_unchanged(self):
        first = datetime(2026, 10, 1, tzinfo=UTC)
        step = CalendarStep(unit=CalendarUnit.QUARTER)
        assert align_floor(first, step) == first
        assert align_ceil(first, step) == first


@pytest.mark.parametrize('align', [align_floor, align_ceil])
@pytest.mark.parametrize('step', [FixedStep(minutes=15), CalendarStep(unit=CalendarUnit.MONTH)])
def test_naive_instant_is_rejected(align, step):
    with pytest.raises(ValueError, match=r'\bt\b'):
        align(datetime(2026, 12, 18, 13, 47), step)


@pytest.mark.parametrize('seed', range(20))
def test_alignment_properties(seed):
    rng = random.Random(seed)
    for step in ALL_TICK_CANDIDATES:
        for _ in range(25):
            t = DEFAULT_FIXED_ORIGIN + timedelta(
                seconds=rng.uniform(-400 * 86400, 60 * 365 * 86400),
            )
            floor = align_floor(t, step)
            ceil = align_ceil(t, step)
            assert floor <= t <= ceil, (step, t)
            assert align_floor(floor, step) == floor
            assert align_floor(ceil, step) == ceil
            assert align_ceil(floor, step) == floor
            if floor == t:
                assert ceil == t
            else:
                # ceil is the very next boundary: nothing aligned lies strictly between.
                assert align_floor(ceil - timedelta(microseconds=1), step) == floor


# --- Section 1: window ladder ------------------------------------------------


_EXPECTED_LADDER = {
    '24h': (timedelta(hours=24), FixedStep(15), 360, FixedStep(60), FixedStep(180), TickLabel.HOUR),
    '7d': (timedelta(days=7), FixedStep(60), 1440, FixedStep(360), FixedStep(1440), TickLabel.WEEKDAY),
    '28d': (timedelta(days=28), FixedStep(360), 10080, FixedStep(1440), FixedStep(4320), TickLabel.DAY),
    '30d': (timedelta(days=30), FixedStep(360), 10080, FixedStep(1440), FixedStep(4320), TickLabel.DAY),
    '90d': (
        timedelta(days=90), FixedStep(1440), 10080, FixedStep(1440),
        FixedStep(10080, origin=MONDAY_1970_EPOCH), TickLabel.DAY,
    ),
}


class TestRateWindowSpecTable:
    def test_exactly_the_five_fixed_windows(self):
        assert set(RATE_WINDOW_SPEC) == set(_EXPECTED_LADDER)

    @pytest.mark.parametrize('window_key', sorted(_EXPECTED_LADDER))
    def test_table_values(self, window_key):
        spec = RATE_WINDOW_SPEC[window_key]
        window, smooth_step, trailing, bin_step, tick_step, tick_label = _EXPECTED_LADDER[window_key]
        assert spec.window_key == window_key
        assert spec.window == window
        assert spec.smooth_step == smooth_step
        assert spec.trailing_minutes == trailing
        assert spec.bin_step == bin_step
        assert spec.tick_step == tick_step
        assert spec.tick_label is tick_label

    def test_tick_origins(self):
        assert RATE_WINDOW_SPEC['90d'].tick_step.origin == MONDAY_1970_EPOCH  # pyright: ignore[reportAttributeAccessIssue]
        assert RATE_WINDOW_SPEC['28d'].tick_step.origin == DEFAULT_FIXED_ORIGIN  # pyright: ignore[reportAttributeAccessIssue]
        assert RATE_WINDOW_SPEC['30d'].tick_step.origin == DEFAULT_FIXED_ORIGIN  # pyright: ignore[reportAttributeAccessIssue]

    def test_mapping_is_read_only(self):
        with pytest.raises(TypeError):
            RATE_WINDOW_SPEC['24h'] = RATE_WINDOW_SPEC['7d']  # pyright: ignore[reportIndexIssue]


# Each case changes the valid 24h spec so that exactly ONE structural invariant
# breaks; the error must name the field it blames and that field's value.
_INVALID_SPECS = [
    pytest.param({'trailing_minutes': 350}, 'trailing_minutes', id='trailing-not-multiple-of-step'),
    pytest.param({'trailing_minutes': 45}, 'trailing_minutes', id='trailing-under-4-steps'),
    pytest.param({'bin_step': FixedStep(36)}, 'bin_step', id='bin-not-multiple-of-step'),
    pytest.param({'tick_step': FixedStep(30)}, 'tick_step', id='tick-under-bin'),
    pytest.param({'tick_step': FixedStep(150)}, 'tick_step', id='tick-not-multiple-of-bin'),
    pytest.param({'window': timedelta(hours=20)}, 'window', id='window-under-4-trailing'),
    pytest.param({'window': timedelta(days=3)}, 'tick_step', id='over-13-ticks'),
    pytest.param({'smooth_step': FixedStep(1)}, 'smooth_step', id='over-525-points'),
    pytest.param(
        {'smooth_step': FixedStep(5), 'bin_step': FixedStep(10)}, 'bin_step', id='over-125-bins',
    ),
]


@pytest.mark.parametrize(('changes', 'field'), _INVALID_SPECS)
def test_rate_window_spec_rejects_structural_violations(changes, field):
    with pytest.raises(ValueError) as caught:
        dataclasses.replace(RATE_WINDOW_SPEC['24h'], **changes)
    message = str(caught.value)
    blamed_value = changes.get(field, getattr(RATE_WINDOW_SPEC['24h'], field))
    assert f'{field}={blamed_value!r}' in message


def test_unknown_window_key_names_the_key_and_the_offer():
    with pytest.raises(ValueError, match="'5d'") as caught:
        _build(window_key='5d')
    for offered in ('24h', '7d', '28d', '30d', '90d', 'all'):
        assert offered in str(caught.value)


def test_unknown_source_kind_names_the_parameter():
    with pytest.raises(ValueError, match="source_kind.*'pings'"):
        _build(source_kind='pings')


def _bin_width(series) -> tuple[int | None, int | None]:
    return series.bins.width_minutes, series.bins.width_months


# (span length, smooth step, trailing, bin width minutes, bin width months), at and
# just past every band boundary of the C1 `all` table (upper bounds inclusive).
_ALL_BANDS = [
    pytest.param(timedelta(days=1), 60, 360, 60, None, id='1d'),
    pytest.param(timedelta(days=2), 60, 360, 60, None, id='2d'),
    pytest.param(timedelta(days=2, hours=1), 60, 360, 360, None, id='2d+1h'),
    pytest.param(timedelta(days=3), 60, 360, 360, None, id='3d'),
    pytest.param(timedelta(days=3, hours=1), 360, 1440, 360, None, id='3d+1h'),
    pytest.param(timedelta(days=14), 360, 1440, 360, None, id='14d'),
    pytest.param(timedelta(days=14, hours=1), 360, 10080, 1440, None, id='14d+1h'),
    pytest.param(timedelta(days=30), 360, 10080, 1440, None, id='30d'),
    pytest.param(timedelta(days=30, hours=1), 1440, 10080, 1440, None, id='30d+1h'),
    pytest.param(timedelta(days=120), 1440, 10080, 1440, None, id='120d'),
    pytest.param(timedelta(days=120, hours=1), 1440, 10080, 10080, None, id='120d+1h'),
    pytest.param(timedelta(days=400), 1440, 10080, 10080, None, id='400d'),
    pytest.param(timedelta(days=400, hours=1), 10080, 40320, None, 1, id='400d+1h'),
    pytest.param(timedelta(days=3650), 10080, 40320, None, 1, id='3650d'),
    pytest.param(timedelta(days=4000), 10080, 40320, None, 1, id='4000d-truncated'),
]


@pytest.mark.parametrize(('age', 'step', 'trailing', 'bin_minutes', 'bin_months'), _ALL_BANDS)
def test_all_window_resolves_its_band(age, step, trailing, bin_minutes, bin_months):
    series = _build(window_key='all', store_epoch=NOW_1347 - age)
    assert series.smooth.step_minutes == step
    assert series.smooth.trailing_minutes == trailing
    assert _bin_width(series) == (bin_minutes, bin_months)
    assert 1 <= len(series.ticks) <= 13
    if len(series.ticks) >= 2:
        spacing = series.ticks[1].at - series.ticks[0].at
        bin_length = (
            timedelta(minutes=bin_minutes) if bin_minutes is not None else timedelta(days=28)
        )
        assert spacing >= bin_length


def test_all_window_on_a_two_hour_span_uses_quarter_hour_minute_ticks():
    series = _build(window_key='all', store_epoch=NOW_1347 - timedelta(hours=2))
    ats = [tick.at for tick in series.ticks]
    assert ats[0] == datetime(2026, 12, 18, 12, tzinfo=UTC)
    assert all(later - earlier == timedelta(minutes=15) for earlier, later in pairwise(ats))
    assert [tick.label for tick in series.ticks][:2] == ['12:00', '12:15']
    assert all(re.fullmatch(r'\d\d:\d\d', tick.label) for tick in series.ticks)


def test_hourly_counts_derive_an_hourly_smooth_step_on_24h():
    assert _build().smooth.step_minutes == 15
    assert _build(source_kind='hourly_counts', unit='ops/hour').smooth.step_minutes == 60


# --- Section 1: span, smooth instants, bin edges and ticks -------------------


def _smooth_step_of(series) -> FixedStep:
    """The smooth step a series was built on; only the weekly step uses the Monday origin."""
    minutes = series.smooth.step_minutes
    return FixedStep(minutes, origin=MONDAY_1970_EPOCH if minutes == 7 * 1440 else DEFAULT_FIXED_ORIGIN)


class TestTwentyFourHourGridAt1347:
    """§6 row 1 / C1 item 1: an unaligned now, an exact span and a UTC-aligned grid."""

    def test_span_is_exact(self):
        span = _build().span
        assert span.start == datetime(2026, 12, 17, 13, 47, tzinfo=UTC)
        assert span.end == NOW_1347
        assert span.kind == 'window'
        assert span.requested_hours == 24.0
        assert span.truncated is False
        assert span.truncated_at is None

    def test_exactly_96_in_span_quarter_hour_instants(self):
        instants = _build().smooth.instants
        assert len(instants) == 96
        assert instants[0] == datetime(2026, 12, 17, 14, tzinfo=UTC)
        assert instants[-1] == datetime(2026, 12, 18, 13, 45, tzinfo=UTC)

    def test_25_hourly_bins_with_partial_ends(self):
        bins = _build().bins
        assert bins.width_minutes == 60
        assert bins.width_months is None
        assert len(bins.edges) == 25
        first, last = bins.edges[0], bins.edges[-1]
        assert (first.start, first.end) == (
            datetime(2026, 12, 17, 13, tzinfo=UTC), datetime(2026, 12, 17, 14, tzinfo=UTC),
        )
        assert first.covered_seconds == 780.0
        assert first.partial is True
        assert (last.start, last.end) == (
            datetime(2026, 12, 18, 13, tzinfo=UTC), datetime(2026, 12, 18, 14, tzinfo=UTC),
        )
        assert last.covered_seconds == 2820.0
        assert last.partial is True
        assert all(not edge.partial for edge in bins.edges[1:-1])

    def test_ticks_on_three_hour_boundaries(self):
        ticks = _build().ticks
        assert [tick.at.hour for tick in ticks] == [15, 18, 21, 0, 3, 6, 9, 12]
        assert [tick.label for tick in ticks] == [
            '15:00', '18:00', '21:00', '12-18', '03:00', '06:00', '09:00', '12:00',
        ]


class TestSevenDayGridOnTheWireExample:
    """C1 item 7: 7d at an hour-aligned now."""

    def test_first_edge_and_instant(self):
        series = _build(window_key='7d', now=NOW_ALIGNED)
        first = series.bins.edges[0]
        assert (first.start, first.end) == (
            datetime(2026, 12, 11, 12, tzinfo=UTC), datetime(2026, 12, 11, 18, tzinfo=UTC),
        )
        assert first.covered_seconds == 14400.0
        assert first.covered_fraction == pytest.approx(2 / 3)
        assert series.smooth.instants[0] == datetime(2026, 12, 11, 14, tzinfo=UTC)

    def test_weekday_tick_labels(self):
        labels = [tick.label for tick in _build(window_key='7d', now=NOW_ALIGNED).ticks]
        assert labels[0] == 'Sat 12'
        assert labels[-1] == 'Fri 18'
        assert len(labels) == 7

    def test_a_bin_aligned_now_ends_the_last_bin_with_no_zero_width_bin(self):
        now = datetime(2026, 12, 18, 12, tzinfo=UTC)
        edges = _build(window_key='7d', now=now).bins.edges
        assert edges[-1].end == now
        assert edges[-1].partial is False
        assert all(edge.end > edge.start for edge in edges)


class TestAllWindowSpan:
    def test_observed_span_starts_at_the_store_epoch(self):
        epoch = NOW_1347 - timedelta(days=30)
        span = _build(window_key='all', store_epoch=epoch).span
        assert span.kind == 'observed'
        assert span.start == epoch
        assert span.requested_hours is None
        assert span.truncated is False
        assert span.truncated_at is None

    def test_an_older_store_is_truncated_to_3650_days(self):
        span = _build(window_key='all', store_epoch=NOW_1347 - timedelta(days=4000)).span
        assert span.kind == 'truncated'
        assert span.truncated is True
        assert span.truncated_at == NOW_1347 - timedelta(days=3650) == span.start

    def test_no_store_epoch_and_no_evidence_is_a_zero_span(self):
        series = _build(window_key='all')
        assert series.span.start == series.span.end == NOW_1347
        assert series.span.kind == 'observed'
        assert series.smooth.instants == ()
        assert series.bins.edges == ()
        assert series.ticks == ()
        assert [line.values for line in series.smooth.series] == [()]
        assert series.headline.mean is None
        assert series.headline.coverage_state == 'zero_span'

    def test_no_store_epoch_with_evidence_is_refused(self):
        with pytest.raises(ValueError, match='store_epoch'):
            _build(
                window_key='all',
                sources={'landings': (WeightedInstant(NOW_1347 - timedelta(hours=1)),)},
            )


def test_naive_now_is_refused():
    with pytest.raises(ValueError, match=r'\bnow\b'):
        _build(now=datetime(2026, 12, 18, 13, 47))


def test_a_non_utc_now_is_normalised():
    series = _build(now=NOW_1347.astimezone(timezone(timedelta(hours=2))))
    assert series.span.end == NOW_1347
    assert series.span.end.utcoffset() == timedelta(0)
    assert series.span.start.utcoffset() == timedelta(0)


_ALL_WINDOW_KEYS = ('24h', '7d', '28d', '30d', '90d', 'all')


def _random_now(rng: random.Random) -> datetime:
    return datetime(2001, 1, 1, tzinfo=UTC) + timedelta(
        seconds=rng.randrange(0, 25 * 365 * 86400), microseconds=rng.choice([0, rng.randrange(10**6)]),
    )


def _random_window(rng: random.Random, now: datetime) -> dict:
    window_key = rng.choice(_ALL_WINDOW_KEYS)
    if window_key != 'all':
        return {'window_key': window_key}
    age = timedelta(seconds=rng.choice([
        rng.uniform(60, 3 * 3600), rng.uniform(3600, 40 * 86400), rng.uniform(86400, 3700 * 86400),
    ]))
    return {'window_key': 'all', 'store_epoch': now - age}


@pytest.mark.parametrize('seed', range(40))
def test_grid_properties(seed):
    rng = random.Random(seed)
    for _ in range(6):
        now = _random_now(rng)
        series = _build(now=now, **_random_window(rng, now))
        span = series.span
        step = _smooth_step_of(series)
        assert all(span.start <= t <= now and align_floor(t, step) == t for t in series.smooth.instants)
        edges = series.bins.edges
        assert edges[0].start <= span.start < edges[0].end
        assert edges[-1].start < now <= edges[-1].end
        assert all(a.end == b.start for a, b in pairwise(edges))
        assert sum(edge.covered_seconds for edge in edges) == pytest.approx(
            (now - span.start).total_seconds(),
        )
        assert len(series.smooth.instants) <= 525
        assert len(edges) <= 125
        assert len(series.ticks) <= 13
        assert all(span.start <= tick.at <= now for tick in series.ticks)


# --- Section 3: weighted_instants arithmetic (C1 items 1-2, D6) -------------


def _landings(*ats: datetime, weight: float = 1.0) -> dict:
    return {'landings': tuple(WeightedInstant(at, weight) for at in ats)}


def _smooth_at(series, instant: datetime, key: str = 'landings') -> float | None:
    index = series.smooth.instants.index(instant)
    line = next(line for line in series.smooth.series if line.key == key)
    return line.values[index]


def _bin_line(series, key: str = 'landings'):
    return next(line for line in series.bins.series if line.key == key)


class TestWeightedSmoothValues:
    """24h at NOW_1347: T = 6h, values in landings/day."""

    SIX_AM = datetime(2026, 12, 18, 6, tzinfo=UTC)

    def test_trailing_sum_over_half_open_window(self):
        series = _build(sources=_landings(self.SIX_AM))
        per_landing = 86400 / (6 * 3600)
        assert _smooth_at(series, self.SIX_AM) == per_landing
        assert _smooth_at(series, self.SIX_AM - timedelta(minutes=15)) == 0.0
        assert _smooth_at(series, self.SIX_AM + timedelta(hours=5, minutes=45)) == per_landing
        # (t - T, t] excludes its left end: the landing leaves at exactly t = 06:00 + 6h.
        assert _smooth_at(series, self.SIX_AM + timedelta(hours=6)) == 0.0

    def test_headline_now_uses_the_exact_trailing_window(self):
        series = _build(sources=_landings(datetime(2026, 12, 18, 13, 46, tzinfo=UTC)))
        assert series.headline.now == 4.0
        assert series.headline.now_basis == 'exact_now'
        assert series.headline.now_as_of == NOW_1347
        assert series.smooth.series[0].values[-1] == 0.0

    def test_headline_mean_has_an_exact_denominator(self):
        ats = [NOW_1347 - timedelta(hours=h, minutes=7) for h in range(0, 24, 2)]
        series = _build(sources=_landings(*ats))
        assert series.headline.total == 12.0
        assert series.headline.mean == pytest.approx(12.0 / ((NOW_1347 - series.span.start).total_seconds() / 86400))
        assert series.headline.mean_span_seconds == 86400.0

    def test_non_uniform_landings_make_now_differ_from_mean(self):
        recent = [NOW_1347 - timedelta(minutes=10 * i) for i in range(1, 11)]
        earlier = [NOW_1347 - timedelta(hours=h) for h in (5, 9, 14, 20)]
        series = _build(sources=_landings(*recent, *earlier))
        assert series.headline.now is not None and series.headline.mean is not None
        assert series.headline.now != pytest.approx(series.headline.mean)
        assert series.headline.now == pytest.approx(11 * 86400 / 21600)
        assert series.headline.mean == pytest.approx(14.0)


class TestWeightedBoundaries:
    def test_an_instant_at_span_start_is_in_the_total_and_the_first_bin(self):
        start = NOW_1347 - timedelta(hours=24)
        series = _build(sources=_landings(start))
        assert series.headline.total == 1.0
        assert _bin_line(series).counts[0] == 1.0
        assert sum(count for count in _bin_line(series).counts if count is not None) == 1.0

    def test_an_instant_at_an_aligned_store_epoch_is_kept_on_all(self):
        epoch = datetime(2026, 12, 1, tzinfo=UTC)
        series = _build(window_key='all', store_epoch=epoch, sources=_landings(epoch))
        assert series.bins.edges[0].start == epoch
        assert series.headline.total == 1.0
        assert _bin_line(series).counts[0] == 1.0

    def test_future_instants_are_excluded_and_counted(self):
        series = _build(sources=_landings(
            NOW_1347 - timedelta(hours=1), NOW_1347, NOW_1347 + timedelta(seconds=1),
            NOW_1347 + timedelta(hours=2),
        ))
        assert series.headline.total == 2.0
        assert series.diagnostics.future_excluded == 2

    @pytest.mark.parametrize('bad', [math.nan, math.inf, -math.inf])
    def test_non_finite_weights_are_excluded_and_counted(self, bad):
        sources = {'landings': (
            WeightedInstant(NOW_1347 - timedelta(hours=1)),
            WeightedInstant(NOW_1347 - timedelta(hours=2), bad),
        )}
        series = _build(sources=sources)
        assert series.headline.total == 1.0
        assert series.diagnostics.non_finite_excluded == 1


class TestWeightsAndSigns:
    def test_weights_are_summed(self):
        sources = {'cost': (
            WeightedInstant(NOW_1347 - timedelta(hours=3), 2.0),
            WeightedInstant(NOW_1347 - timedelta(hours=3), 3.0),
        )}
        series = _build(sources=sources, unit='usd/day')
        assert series.headline.total == 5.0
        assert series.headline.by_key['cost'].total == 5.0

    def test_a_negative_weight_on_an_unsigned_series_is_refused(self):
        at = NOW_1347 - timedelta(hours=3)
        with pytest.raises(ValueError) as caught:
            _build(sources={'cost': (WeightedInstant(at, -1.5),)}, unit='usd/day')
        message = str(caught.value)
        assert "'cost'" in message
        assert at.isoformat() in message
        assert '-1.5' in message

    def test_a_signed_series_carries_negative_values(self):
        at = NOW_1347 - timedelta(hours=3)
        series = _build(sources={'cost': (WeightedInstant(at, -1.5),)}, unit='usd/day', signed=True)
        assert series.headline.total == -1.5
        assert min(v for v in _bin_line(series, 'cost').values if v is not None) < 0


@pytest.mark.parametrize('seed', range(30))
def test_weighted_properties(seed):
    rng = random.Random(seed)
    for _ in range(4):
        now = _random_now(rng)
        window = _random_window(rng, now)
        reach = timedelta(days=rng.choice([1, 10, 120, 4000]))
        ats = [now - timedelta(seconds=rng.uniform(-3600, reach.total_seconds())) for _ in range(rng.randrange(0, 60))]
        grid_ats = [align_floor(now - timedelta(hours=rng.randrange(0, 48)), FixedStep(60)) for _ in range(5)]
        weights = [rng.choice([1.0, rng.uniform(0, 5)]) for _ in range(len(ats) + len(grid_ats))]
        sources = {
            'a': [WeightedInstant(at, w) for at, w in zip(ats + grid_ats, weights, strict=True)],
            'b': [],
        }
        snapshot = {key: list(value) for key, value in sources.items()}
        series = _build(sources=sources, now=now, **window)
        again = _build(sources=sources, now=now, **window)
        assert series == again
        assert sources == snapshot
        for line in series.bins.series:
            total = series.headline.by_key[line.key].total
            if total is None:
                assert all(count is None for count in line.counts)
                continue
            counted = math.fsum(count for count in line.counts if count is not None)
            assert counted == pytest.approx(total, rel=1e-9, abs=1e-9)
            assert all(v is None or v >= 0 for v in (*line.values, *line.counts, *line.projected_values))
        for line in series.smooth.series:
            assert all(v is None or v >= 0 for v in line.values)


class TestInputTypes:
    def test_weighted_instant_refuses_a_naive_at(self):
        with pytest.raises(ValueError, match=r'\bat\b'):
            WeightedInstant(datetime(2026, 12, 18, 12))

    def test_rate_mark_refuses_a_naive_at(self):
        with pytest.raises(ValueError, match=r'\bat\b'):
            RateMark('m', 'regime', 'cutover', datetime(2026, 12, 18, 12))

    def test_rate_mark_refuses_an_empty_kind(self):
        with pytest.raises(ValueError, match=r'\bkind\b'):
            RateMark('m', '', 'cutover', NOW_1347)


# --- Section 3: partial bins, the exposure floor and hourly_counts (D5, D6, §6 row 3)


NOW_1415 = datetime(2026, 12, 18, 14, 15, tzinfo=UTC)
NOW_140001 = datetime(2026, 12, 18, 14, 0, 1, tzinfo=UTC)
HOUR = timedelta(hours=1)


def _hourly_buckets(now: datetime, newest: tuple[float | None, float], **changes) -> tuple:
    """31 hourly buckets from align_floor(now - 30h) through align_floor(now): 60 ops per
    complete hour, *newest* as (count, covered_seconds) for the current hour. *changes*
    maps 'HHMM' of an hour today or yesterday ('y0900') to (count, covered) or None (absent).
    """
    first = align_floor(now - timedelta(hours=30), FixedStep(60))
    last = align_floor(now, FixedStep(60))
    buckets = []
    hour = first
    while hour <= last:
        tag = ('' if hour.date() == now.date() else 'y') + hour.strftime('%H%M')
        figures = newest if hour == last else (60.0, 3600.0)
        figures = changes.get(tag, figures)
        if figures is not None:
            buckets.append(HourlyCount(hour, figures[0], figures[1]))
        hour += HOUR
    return tuple(buckets)


def _hourly(now: datetime = NOW_1415, buckets: tuple | None = None, **overrides):
    if buckets is None:
        buckets = _hourly_buckets(now, (250.0, 900.0))
    return _build(
        sources={'ops': buckets}, source_kind='hourly_counts', unit='ops/hour',
        rate_scale_seconds=3600.0, now=now, **overrides,
    )


class TestHourlyAt1415:
    def test_newest_partial_bin_normalises_over_its_covered_quarter(self):
        series = _hourly()
        edge = series.bins.edges[-1]
        line = _bin_line(series, 'ops')
        assert (edge.start, edge.end) == (datetime(2026, 12, 18, 14, tzinfo=UTC), datetime(2026, 12, 18, 15, tzinfo=UTC))
        assert edge.partial is True
        assert edge.covered_fraction == 0.25
        assert edge.insufficient_exposure is False
        assert line.counts[-1] == 250.0
        assert line.values[-1] == 1000.0
        assert line.projected_values[-1] == 1000.0

    def test_headline_now_is_the_last_complete_hour(self):
        headline = _hourly().headline
        assert headline.now_basis == 'last_complete_hour'
        assert headline.now_as_of == datetime(2026, 12, 18, 14, tzinfo=UTC)
        assert headline.now == 60.0

    def test_the_31_hour_lead_in_supports_the_earliest_instant(self):
        series = _hourly()
        assert series.smooth.instants[0] == datetime(2026, 12, 17, 15, tzinfo=UTC)
        assert series.smooth.series[0].values[0] == 60.0
        assert series.smooth.series[0].holes == ()

    def test_first_bin_counts_pro_rata_and_conserves_the_total(self):
        series = _hourly()
        edge = series.bins.edges[0]
        line = _bin_line(series, 'ops')
        assert edge.start == datetime(2026, 12, 17, 14, tzinfo=UTC)
        assert edge.covered_fraction == 0.75
        assert line.counts[0] == 45.0
        total = series.headline.by_key['ops'].total
        assert total == pytest.approx(45.0 + 23 * 60.0 + 250.0)
        assert math.fsum(c for c in line.counts if c is not None) == pytest.approx(total)
        assert series.headline.total == pytest.approx(total)


class TestMicroEdge:
    """§6 row 3: one op in the first second of an hour must not spike the axis 3600x."""

    def _newest(self, series, key='ops'):
        return series.bins.edges[-1], _bin_line(series, key)

    def test_hourly_micro_edge_is_withheld_but_not_a_hole(self):
        series = _hourly(now=NOW_140001, buckets=_hourly_buckets(NOW_140001, (1.0, 1.0)))
        edge, line = self._newest(series)
        assert edge.insufficient_exposure is True
        assert edge.partial is True
        assert line.values[-1] is None
        assert line.counts[-1] == 1.0
        assert line.projected_values[-1] == 3600.0
        assert all(hole.end <= edge.start for hole in line.holes)

    def test_a_zero_floor_lets_the_micro_edge_through(self):
        series = _hourly(
            now=NOW_140001, buckets=_hourly_buckets(NOW_140001, (1.0, 1.0)), min_partial_exposure=0.0,
        )
        edge, line = self._newest(series)
        assert edge.insufficient_exposure is False
        assert line.values[-1] == 3600.0

    def test_weighted_micro_edge_behaves_identically(self):
        series = _build(
            sources={'ops': (WeightedInstant(NOW_140001),)}, now=NOW_140001, unit='ops/hour',
            rate_scale_seconds=3600.0,
        )
        edge, line = self._newest(series)
        assert edge.insufficient_exposure is True
        assert line.values[-1] is None
        assert line.counts[-1] == 1.0
        assert line.projected_values[-1] == 3600.0
        assert line.holes == ()


class TestMissingAndMalformedHours:
    @pytest.mark.parametrize('missing', [(None, 3600.0), None], ids=['count-none', 'absent'])
    def test_an_unreadable_hour_is_a_source_unavailable_hole(self, missing):
        series = _hourly(buckets=_hourly_buckets(NOW_1415, (250.0, 900.0), **{'1100': missing}))
        bins = _bin_line(series, 'ops')
        index = [edge.start for edge in series.bins.edges].index(datetime(2026, 12, 18, 11, tzinfo=UTC))
        assert bins.values[index] is None
        assert bins.counts[index] is None
        assert [(h.start, h.end, h.reason) for h in bins.holes] == [
            (datetime(2026, 12, 18, 11, tzinfo=UTC), datetime(2026, 12, 18, 12, tzinfo=UTC), 'source_unavailable'),
        ]
        smooth = series.smooth.series[0]
        assert [(h.start, h.end, h.reason) for h in smooth.holes] == [
            (datetime(2026, 12, 18, 12, tzinfo=UTC), datetime(2026, 12, 18, 14, tzinfo=UTC), 'source_unavailable'),
        ]
        assert series.headline.now is None

    def test_an_unaligned_hour_start_is_refused(self):
        with pytest.raises(ValueError, match='hour_start'):
            HourlyCount(datetime(2026, 12, 18, 14, 30, tzinfo=UTC), 1.0, 3600.0)

    @pytest.mark.parametrize('covered', [-1.0, 3600.5])
    def test_covered_seconds_outside_an_hour_is_refused(self, covered):
        with pytest.raises(ValueError, match='covered_seconds'):
            HourlyCount(datetime(2026, 12, 18, 14, tzinfo=UTC), 1.0, covered)

    def test_a_duplicate_hour_is_refused(self):
        buckets = _hourly_buckets(NOW_1415, (250.0, 900.0))
        with pytest.raises(ValueError) as caught:
            _hourly(buckets=(*buckets, buckets[3]))
        assert "'ops'" in str(caught.value)
        assert buckets[3].hour_start.isoformat() in str(caught.value)

    def test_covered_seconds_past_now_are_clamped(self):
        series = _hourly(buckets=_hourly_buckets(NOW_1415, (250.0, 3600.0)))
        line = _bin_line(series, 'ops')
        assert line.values[-1] == 1000.0
        assert line.counts[-1] == 250.0


# --- Section 3: producer coverage, holes and the headline rollup (C1 items 2-3)


T0 = datetime(2026, 12, 13, 10, tzinfo=UTC)  # the wire example's operator coverage_start
PIN_EVENTS = {
    'operator': (
        WeightedInstant(datetime(2026, 12, 13, 11, tzinfo=UTC)),
        WeightedInstant(datetime(2026, 12, 15, 12, tzinfo=UTC)),
        WeightedInstant(datetime(2026, 12, 17, 8, tzinfo=UTC)),
    ),
    'main_health_fix': (WeightedInstant(datetime(2026, 12, 16, 9, tzinfo=UTC)),),
    'starvation_watchdog': (WeightedInstant(datetime(2026, 12, 18, 9, tzinfo=UTC)),),
}


def _pins(**overrides):
    kwargs = {
        'sources': PIN_EVENTS, 'window_key': '7d', 'now': NOW_ALIGNED, 'unit': 'tasks/day',
        'primary_keys': ['operator', 'main_health_fix'],
    }
    kwargs.update(overrides)
    return _build(**kwargs)


def _smooth_line(series, key):
    return next(line for line in series.smooth.series if line.key == key)


def _hole_tuples(line) -> list[tuple[datetime, datetime, str]]:
    return [(hole.start, hole.end, hole.reason) for hole in line.holes]


def _smooth_reason(series, key: str, instant: datetime) -> str | None:
    line = _smooth_line(series, key)
    assert line.values[series.smooth.instants.index(instant)] is None
    for hole in line.holes:
        if hole.start <= instant <= hole.end:
            return hole.reason
    return None


class TestPerKeyCoverageStart:
    def test_smooth_before_and_just_after_the_producer_started(self):
        series = _pins(coverage_start={'operator': T0})
        assert _hole_tuples(_smooth_line(series, 'operator')) == [
            (datetime(2026, 12, 11, 14, tzinfo=UTC), datetime(2026, 12, 13, 9, tzinfo=UTC), 'no_producer'),
            (T0, datetime(2026, 12, 14, 9, tzinfo=UTC), 'trailing_warmup'),
        ]
        index = series.smooth.instants.index(T0 + timedelta(days=1))
        assert _smooth_line(series, 'operator').values[index] is not None

    def test_bins_before_the_producer_are_holes_and_its_first_bin_normalises(self):
        series = _pins(coverage_start={'operator': T0})
        line = _bin_line(series, 'operator')
        assert _hole_tuples(line) == [
            (datetime(2026, 12, 11, 12, tzinfo=UTC), datetime(2026, 12, 13, 6, tzinfo=UTC), 'no_producer'),
        ]
        index = [edge.start for edge in series.bins.edges].index(datetime(2026, 12, 13, 6, tzinfo=UTC))
        assert line.counts[index] == 1.0
        assert line.values[index] == 86400 / 7200

    def test_by_key_coverage_and_mean_denominator(self):
        series = _pins(coverage_start={'operator': T0})
        operator = series.headline.by_key['operator']
        assert operator.coverage_start == T0
        assert operator.coverage_through == NOW_ALIGNED
        assert operator.total == 3.0
        assert operator.mean == pytest.approx(3.0 / ((NOW_ALIGNED - T0).total_seconds() / 86400))

    def test_a_key_without_coverage_is_unaffected(self):
        series = _pins(coverage_start={'operator': T0})
        assert _smooth_line(series, 'main_health_fix').holes == ()
        assert _bin_line(series, 'main_health_fix').holes == ()
        assert series.headline.by_key['main_health_fix'].coverage_start == series.span.start


class TestOtherCoverageSources:
    def test_a_shared_coverage_start_applies_to_every_key(self):
        series = _pins(coverage_start=T0)
        assert {key: h.coverage_start for key, h in series.headline.by_key.items()} == dict.fromkeys(PIN_EVENTS, T0)

    def test_coverage_through_before_now_is_source_lag(self):
        through = datetime(2026, 12, 18, 12, tzinfo=UTC)
        series = _build(sources=_landings(NOW_1347 - timedelta(hours=3)), coverage_through=through)
        assert _hole_tuples(series.smooth.series[0]) == [
            (datetime(2026, 12, 18, 12, 15, tzinfo=UTC), datetime(2026, 12, 18, 13, 45, tzinfo=UTC), 'source_lag'),
        ]
        landings = series.headline.by_key['landings']
        assert landings.now is None
        assert landings.coverage_through == through
        assert series.headline.now is None

    def test_an_unavailable_key_is_unknown_everywhere(self):
        series = _build(sources={'k': (), 'other': ()}, unavailable_keys={'k'})
        smooth = _smooth_line(series, 'k')
        assert all(value is None for value in smooth.values)
        assert _hole_tuples(smooth) == [(series.smooth.instants[0], series.smooth.instants[-1], 'source_unavailable')]
        assert _hole_tuples(_bin_line(series, 'k')) == [
            (series.bins.edges[0].start, series.bins.edges[-1].end, 'source_unavailable'),
        ]
        assert series.headline.by_key['k'].state == 'unknown'
        assert series.headline.coverage_state == 'source_unavailable'
        assert _build(sources={'k': (), 'other': ()}, unavailable_keys={'k'},
                      primary_keys=['other']).headline.coverage_state == 'full'

    def test_all_window_warms_up_for_one_trailing_window(self):
        epoch = NOW_1347 - timedelta(days=30)
        series = _build(window_key='all', store_epoch=epoch)
        first_hole = series.smooth.series[0].holes[0]
        warm = [t for t in series.smooth.instants if t - timedelta(days=7) < epoch]
        assert (first_hole.start, first_hole.end, first_hole.reason) == (warm[0], warm[-1], 'trailing_warmup')
        assert len(series.smooth.series[0].holes) == 1

    def test_retention_bounds_the_first_trailing_window_on_90d(self):
        series = _build(window_key='90d', retention_horizon=timedelta(days=90))
        holes = series.smooth.series[0].holes
        expected = [t for t in series.smooth.instants if t - timedelta(days=7) < series.span.start]
        assert _hole_tuples(series.smooth.series[0]) == [(expected[0], expected[-1], 'retention_horizon')]
        assert len(holes) == 1

    def test_store_epoch_floors_a_fixed_window(self):
        epoch = NOW_ALIGNED - timedelta(days=3)
        series = _build(window_key='7d', now=NOW_ALIGNED, store_epoch=epoch)
        holes = _hole_tuples(series.smooth.series[0])
        assert holes[0] == (series.smooth.instants[0], epoch - timedelta(hours=1), 'no_producer')
        assert holes[1][2] == 'trailing_warmup'
        assert series.headline.by_key['landings'].coverage_start == epoch


# Each case makes one smooth point null for two causes at once; the reason
# reported must be the one higher in HOLE_PRECEDENCE.
_AT = NOW_1347 - timedelta(hours=13, minutes=2)  # 00:45 today, an on-grid 15m instant
_PRECEDENCE_CASES = [
    pytest.param(
        {'unavailable_keys': {'landings'}, 'coverage_start': NOW_1347 - timedelta(hours=6)},
        'source_unavailable', 'no_producer', id='unavailable-over-no_producer',
    ),
    pytest.param(
        {'coverage_start': NOW_1347 - timedelta(hours=6), 'retention_horizon': timedelta(hours=10)},
        'no_producer', 'retention_horizon', id='no_producer-over-retention',
    ),
    pytest.param(
        {'coverage_start': NOW_1347 - timedelta(hours=16), 'retention_horizon': timedelta(hours=15)},
        'retention_horizon', 'trailing_warmup', id='retention-over-warmup',
    ),
    pytest.param(
        {'coverage_start': NOW_1347 - timedelta(hours=6), 'coverage_through': NOW_1347 - timedelta(hours=20)},
        'no_producer', 'source_lag', id='no_producer-over-source_lag',
    ),
    pytest.param(
        {'coverage_through': NOW_1347 - timedelta(hours=20), 'coverage_start': NOW_1347 - timedelta(hours=18)},
        'source_lag', 'trailing_warmup', id='source_lag-over-warmup',
    ),
]


@pytest.mark.parametrize(('overrides', 'winner', 'loser'), _PRECEDENCE_CASES)
def test_hole_precedence(overrides, winner, loser):
    assert HOLE_PRECEDENCE.index(winner) < HOLE_PRECEDENCE.index(loser)
    series = _build(**overrides)
    assert _smooth_reason(series, 'landings', _AT) == winner


class TestHeadlineRollup:
    def test_opt_in_overlay_is_in_by_key_but_not_the_headline(self):
        series = _pins()
        by_key = series.headline.by_key
        assert list(by_key) == ['operator', 'main_health_fix', 'starvation_watchdog']
        assert series.headline.primary_keys == ('operator', 'main_health_fix')
        assert series.headline.total == 4.0
        assert by_key['starvation_watchdog'].total == 1.0
        operator_now, fix_now = by_key['operator'].now, by_key['main_health_fix'].now
        assert operator_now is not None and fix_now is not None
        assert series.headline.now == pytest.approx(operator_now + fix_now)

    def test_a_primary_key_without_now_nulls_the_headline_now(self):
        series = _pins(coverage_through={'main_health_fix': NOW_ALIGNED - timedelta(hours=2)})
        assert series.headline.by_key['main_health_fix'].now is None
        assert series.headline.now is None
        assert series.headline.total == 4.0

    def test_coverage_states(self):
        assert _pins().headline.coverage_state == 'full'
        assert _pins(coverage_start={'operator': T0}).headline.coverage_state == 'partial_producer'
        assert _pins(coverage_start={'operator': T0}, primary_keys=['main_health_fix']).headline.coverage_state == 'full'
        assert _pins(coverage_start={'operator': NOW_ALIGNED + timedelta(hours=1)}).headline.coverage_state == 'no_producer'

    def test_the_hull_is_the_mean_span(self):
        series = _pins(coverage_start={'operator': T0})
        assert series.headline.mean_span_seconds == (NOW_ALIGNED - series.span.start).total_seconds()
        series = _pins(coverage_start=T0)
        assert series.headline.mean_span_seconds == (NOW_ALIGNED - T0).total_seconds()

    def test_a_primary_key_naming_no_output_is_refused(self):
        with pytest.raises(ValueError, match="'operater'"):
            _pins(primary_keys=['operater'])

    @pytest.mark.parametrize('parameter', ['coverage_start', 'coverage_through'])
    def test_coverage_maps_naming_unknown_keys_are_refused(self, parameter):
        with pytest.raises(ValueError, match=rf"{parameter}.*'ghost'"):
            _pins(**{parameter: {'ghost': T0}})

    def test_unavailable_keys_naming_unknown_keys_are_refused(self):
        with pytest.raises(ValueError, match="unavailable_keys.*'ghost'"):
            _pins(unavailable_keys={'ghost'})


# --- Section 3: cumulative_samples (C1 item 4, §6 row 5) ---------------------


RAW = timedelta(seconds=600)


def _counter(start: datetime, values, step: timedelta = RAW) -> tuple[CumulativeSample, ...]:
    return tuple(CumulativeSample(start + i * step, float(value)) for i, value in enumerate(values))


def _steady(now: datetime, start: datetime, per_sample: float = 1.0, step: timedelta = RAW):
    """A counter rising *per_sample* every *step* from *start* through *now*."""
    count = (now - start) // step + 1
    return _counter(start, [i * per_sample for i in range(count)], step)


def _cumulative(**overrides):
    kwargs = {'source_kind': 'cumulative_samples', 'unit': 'tasks/day', 'now': NOW_ALIGNED}
    kwargs.update(overrides)
    return _build(**kwargs)


LEAD_IN = NOW_ALIGNED - timedelta(hours=31)


class TestNetModes:
    def test_net_clamped_drops_reopens_into_diagnostics(self):
        values = [0] * (((NOW_ALIGNED - LEAD_IN) // RAW) - 3) + [2, 5, 4, 7]
        series = _cumulative(sources={'done': _counter(LEAD_IN, values)})
        assert series.diagnostics.reopens == 1.0
        assert series.headline.by_key['done'].total == 8.0
        figures = [*series.smooth.series[0].values, *_bin_line(series, 'done').values,
                   *_bin_line(series, 'done').counts]
        assert all(value is None or value >= 0 for value in figures)

    def test_net_signed_carries_a_shrinking_backlog(self):
        series = _cumulative(sources={'pending': _steady(NOW_ALIGNED, LEAD_IN, per_sample=-1.0)}, signed=True)
        assert series.headline.total is not None and series.headline.total < 0
        assert series.headline.now == pytest.approx(-144.0)
        assert all(v is not None and v < 0 for v in series.smooth.series[0].values)
        assert all(v is not None and v < 0 for v in _bin_line(series, 'pending').values)
        assert series.diagnostics.reopens == 0.0

    def test_an_unsigned_net_signed_mode_is_refused(self):
        with pytest.raises(ValueError, match='signed.*cumulative_mode|cumulative_mode.*signed'):
            _cumulative(sources={'done': ()}, cumulative_mode='net_signed')

    def test_a_signed_net_clamped_mode_is_refused(self):
        with pytest.raises(ValueError, match='cumulative_mode'):
            _cumulative(sources={'done': ()}, signed=True, cumulative_mode='net_clamped')

    def test_a_consistent_explicit_mode_is_accepted(self):
        series = _cumulative(sources={'pending': ()}, signed=True, cumulative_mode='net_signed')
        assert series.signed is True


GAP_START = datetime(2026, 12, 18, 4, tzinfo=UTC)
GAP_END = datetime(2026, 12, 18, 8, tzinfo=UTC)


def _gapped_counter() -> tuple[CumulativeSample, ...]:
    """Every 600 s from the lead-in to now, rising 1 per sample, with no samples strictly
    inside [04:00, 08:00] today and a 100-task jump across that gap."""
    samples = []
    value = 0.0
    at = LEAD_IN
    while at <= NOW_ALIGNED:
        if not GAP_START < at < GAP_END:
            value += 100.0 if at == GAP_END else 1.0
            samples.append(CumulativeSample(at, value))
        at += RAW
    return tuple(samples)


class TestCollectorGaps:
    def test_thin_trailing_windows_are_collector_gaps(self):
        series = _cumulative(sources={'done': _gapped_counter()})
        line = series.smooth.series[0]
        nulls = [t for t, v in zip(series.smooth.instants, line.values, strict=True) if v is None]
        assert nulls == [t for t in series.smooth.instants
                         if datetime(2026, 12, 18, 7, tzinfo=UTC) < t < datetime(2026, 12, 18, 11, tzinfo=UTC)]
        assert _hole_tuples(line) == [(nulls[0], nulls[-1], 'collector_gap')]

    def test_partly_covered_windows_normalise_over_covered_seconds(self):
        series = _cumulative(sources={'done': _gapped_counter()})
        line = series.smooth.series[0]
        for hour in (7, 11):
            index = series.smooth.instants.index(datetime(2026, 12, 18, hour, tzinfo=UTC))
            assert line.values[index] == pytest.approx(144.0)

    def test_the_jump_across_a_gap_is_never_dumped_on_the_returning_point(self):
        series = _cumulative(sources={'done': _gapped_counter()})
        counts = _bin_line(series, 'done').counts
        # Six increments per hour; the first bin is left-closed and also holds the one at 14:00y.
        assert all(count is None or count <= 7.0 for count in counts)
        assert series.headline.by_key['done'].total == pytest.approx(
            math.fsum(count for count in counts if count is not None),
        )
        # 20 covered hours of 6 increments, plus the left-closed one at span.start: the
        # 100-task jump reported at 08:00 is in neither the bins nor the total.
        assert series.headline.by_key['done'].total == 121.0

    def test_a_lower_coverage_floor_admits_thin_windows(self):
        series = _cumulative(sources={'done': _gapped_counter()}, min_coverage_fraction=0.2)
        assert all(value is not None for value in series.smooth.series[0].values)

    def test_no_predecessor_sample_is_a_gap_up_to_the_first_sample(self):
        first = NOW_ALIGNED - timedelta(hours=12)
        series = _cumulative(sources={'done': _steady(NOW_ALIGNED, first)})
        smooth = series.smooth.series[0]
        assert smooth.holes[0].start == series.smooth.instants[0]
        assert smooth.holes[0].reason == 'collector_gap'
        assert _bin_line(series, 'done').holes[0].reason == 'collector_gap'
        assert series.headline.by_key['done'].coverage_start == series.span.start


class TestAgeDependentCadence:
    """§6 row 5: retention downsamples past 7d, which must not read as 1/6 coverage."""

    def _retained(self) -> tuple[CumulativeSample, ...]:
        boundary = NOW_ALIGNED - timedelta(days=7)
        hourly = _steady(boundary - timedelta(minutes=30), NOW_ALIGNED - timedelta(days=38), step=HOUR)
        raw_start = boundary + timedelta(minutes=20)
        offset = hourly[-1].value
        raw = tuple(CumulativeSample(s.at, s.value + offset + 1) for s in _steady(NOW_ALIGNED, raw_start))
        return hourly + raw

    def test_default_cadence_reads_hourly_history_as_covered(self):
        series = _cumulative(sources={'done': self._retained()}, window_key='30d')
        assert series.smooth.series[0].holes == ()
        assert _bin_line(series, 'done').holes == ()

    def test_a_raw_only_cadence_reads_hourly_history_as_gaps(self):
        series = _cumulative(sources={'done': self._retained()}, window_key='30d',
                             sample_cadence=((None, 600.0),))
        reasons = {hole.reason for hole in series.smooth.series[0].holes}
        assert reasons == {'collector_gap'}


class TestCumulativeInputs:
    @pytest.mark.parametrize('cadence', [
        pytest.param(((timedelta(days=7), 600.0), (timedelta(days=1), 3600.0)), id='descending'),
        pytest.param(((None, 600.0), (timedelta(days=7), 3600.0)), id='unbounded-not-last'),
        pytest.param(((None, 0.0),), id='zero'),
        pytest.param(((None, math.inf),), id='non-finite'),
        pytest.param((), id='empty'),
    ])
    def test_sample_cadence_is_validated(self, cadence):
        with pytest.raises(ValueError, match='sample_cadence'):
            _cumulative(sources={'done': ()}, sample_cadence=cadence)

    def test_a_naive_sample_is_refused(self):
        with pytest.raises(ValueError, match=r'\bat\b'):
            CumulativeSample(datetime(2026, 12, 18, 12), 1.0)

    def test_a_non_finite_value_is_excluded_and_counted(self):
        samples = list(_steady(NOW_ALIGNED, LEAD_IN))
        samples[-5] = CumulativeSample(samples[-5].at, math.nan)
        series = _cumulative(sources={'done': tuple(samples)})
        assert series.diagnostics.non_finite_excluded == 1
        assert series.headline.now is not None


class TestPerProjectIndependence:
    def test_a_project_joining_mid_window_never_reads_zero_before_it_joined(self):
        joined = NOW_ALIGNED - timedelta(hours=2)
        series = _cumulative(sources={
            'proj_a': _steady(NOW_ALIGNED, joined),
            'proj_b': _steady(NOW_ALIGNED, LEAD_IN),
        })
        proj_a = _smooth_line(series, 'proj_a')
        before = [v for t, v in zip(series.smooth.instants, proj_a.values, strict=True) if t < joined]
        assert before and all(value is None for value in before)
        assert _smooth_line(series, 'proj_b').holes == ()
        assert series.headline.by_key['proj_a'].now is None
        assert series.headline.by_key['proj_b'].now == pytest.approx(144.0)
        assert series.headline.now is None


# --- Section 3: derived ratios (C1 item 5, D3) -------------------------------


DONE_GAP = (datetime(2026, 12, 14, tzinfo=UTC), datetime(2026, 12, 15, 12, tzinfo=UTC))


def _every(start: datetime, step: timedelta, until: datetime, skip=None) -> tuple[WeightedInstant, ...]:
    events = []
    at = start
    while at <= until:
        if skip is None or not skip[0] <= at <= skip[1]:
            events.append(WeightedInstant(at))
        at += step
    return tuple(events)


ESCALATION_SOURCES = {
    'filings': _every(datetime(2026, 12, 10, 1, tzinfo=UTC), timedelta(hours=6), NOW_ALIGNED),
    'done': _every(datetime(2026, 12, 10, tzinfo=UTC), timedelta(hours=2), NOW_ALIGNED, skip=DONE_GAP),
}
ESC_PER_DONE = RatioSpec('esc_per_done', 'filings', 'done')


def _escalations(**overrides):
    kwargs = {
        'sources': ESCALATION_SOURCES, 'window_key': '7d', 'now': NOW_ALIGNED, 'unit': 'ratio',
        'ratios': [ESC_PER_DONE],
    }
    kwargs.update(overrides)
    return _build(**kwargs)


def _trailing_count(events, t: datetime, trailing: timedelta = timedelta(days=1)) -> int:
    return sum(1 for event in events if t - trailing < event.at <= t)


class TestRatioValues:
    def test_ratio_keys_are_the_default_primary_and_come_last(self):
        series = _escalations()
        assert series.headline.primary_keys == ('esc_per_done',)
        assert [line.key for line in series.smooth.series] == ['filings', 'done', 'esc_per_done']
        assert [line.key for line in series.bins.series] == ['filings', 'done', 'esc_per_done']
        assert list(series.headline.by_key) == ['filings', 'done', 'esc_per_done']

    def test_smooth_values_are_ratios_of_trailing_sums(self):
        series = _escalations()
        ratio = _smooth_line(series, 'esc_per_done')
        checked = 0
        for t, value in zip(series.smooth.instants, ratio.values, strict=True):
            done = _trailing_count(ESCALATION_SOURCES['done'], t)
            if done == 0:
                assert value is None
                continue
            assert value == pytest.approx(_trailing_count(ESCALATION_SOURCES['filings'], t) / done)
            checked += 1
        assert checked > 100

    def test_bin_values_are_ratios_of_bin_sums(self):
        series = _escalations()
        filings, done, ratio = (_bin_line(series, key) for key in ('filings', 'done', 'esc_per_done'))
        for f, d, value in zip(filings.counts, done.counts, ratio.values, strict=True):
            if d:
                assert f is not None
                assert value == pytest.approx(f / d)
            else:
                assert value is None
        assert all(count is None for count in ratio.counts)

    def test_headline_mean_is_the_ratio_of_totals_not_the_mean_of_bin_ratios(self):
        series = _escalations()
        by_key = series.headline.by_key
        filings_total, done_total = by_key['filings'].total, by_key['done'].total
        assert filings_total is not None and done_total is not None
        assert series.headline.mean == pytest.approx(filings_total / done_total)
        bin_ratios = [v for v in _bin_line(series, 'esc_per_done').values if v is not None]
        assert series.headline.mean != pytest.approx(math.fsum(bin_ratios) / len(bin_ratios))

    def test_headline_now_is_the_trailing_sum_ratio(self):
        series = _escalations()
        expected = (_trailing_count(ESCALATION_SOURCES['filings'], NOW_ALIGNED)
                    / _trailing_count(ESCALATION_SOURCES['done'], NOW_ALIGNED))
        assert series.headline.now == pytest.approx(expected)

    def test_a_ratio_has_no_total(self):
        series = _escalations()
        assert series.headline.by_key['esc_per_done'].total is None
        assert series.headline.total is None

    def test_fractions_are_not_rounded(self):
        values = [v for v in _bin_line(_escalations(), 'esc_per_done').values if v is not None]
        assert any(v == pytest.approx(1 / 3, rel=1e-12) for v in values)


class TestRatioHoles:
    def test_a_zero_denominator_is_a_hole(self):
        series = _escalations()
        reasons = {hole.reason for hole in _smooth_line(series, 'esc_per_done').holes}
        assert reasons == {'zero_denominator'}
        assert {hole.reason for hole in _bin_line(series, 'esc_per_done').holes} == {'zero_denominator'}

    def test_an_unavailable_component_outranks_a_zero_denominator(self):
        series = _escalations(unavailable_keys={'filings'})
        ratio = _smooth_line(series, 'esc_per_done')
        assert all(value is None for value in ratio.values)
        assert _hole_tuples(ratio) == [
            (series.smooth.instants[0], series.smooth.instants[-1], 'source_unavailable'),
        ]
        assert series.headline.by_key['esc_per_done'].state == 'unknown'
        assert series.headline.coverage_state == 'source_unavailable'


class TestRatioErrors:
    @pytest.mark.parametrize(('ratio', 'field'), [
        pytest.param(RatioSpec('done', 'filings', 'done'), 'key', id='collides-with-source'),
        pytest.param(RatioSpec('esc_per_done', 'filingz', 'done'), 'numerator_key', id='unknown-numerator'),
        pytest.param(RatioSpec('esc_per_done', 'done', 'done'), 'denominator_key', id='same-components'),
    ])
    def test_malformed_ratios_are_refused(self, ratio, field):
        with pytest.raises(ValueError, match=field):
            _escalations(ratios=[ratio])

    def test_two_ratios_with_one_key_are_refused(self):
        with pytest.raises(ValueError, match="'esc_per_done'"):
            _escalations(ratios=[ESC_PER_DONE, ESC_PER_DONE])

    def test_a_primary_set_mixing_ratio_and_rate_keys_is_refused(self):
        with pytest.raises(ValueError, match='primary_keys'):
            _escalations(primary_keys=['esc_per_done', 'filings'])


# --- Section 4: the wire and its validator (C1 items 6, 7 and 10) ------------


WIRE_KEYS = {
    '': {'schema_version', 'span', 'unit', 'signed', 'ticks', 'smooth', 'bins', 'headline', 'marks',
         'diagnostics'},
    'span': {'start', 'end', 'kind', 'requested_hours', 'truncated', 'truncated_at'},
    'tick': {'at', 'label'},
    'smooth': {'step_minutes', 'trailing_minutes', 'instants', 'series'},
    'smooth.series': {'key', 'values', 'holes'},
    'hole': {'start', 'end', 'reason'},
    'bins': {'width_minutes', 'width_months', 'edges', 'series'},
    'edge': {'start', 'end', 'covered_seconds', 'covered_fraction', 'partial', 'insufficient_exposure'},
    'bins.series': {'key', 'values', 'counts', 'projected_values', 'holes'},
    'headline': {'primary_keys', 'now', 'mean', 'total', 'trailing_minutes', 'now_basis', 'now_as_of',
                 'mean_span_seconds', 'coverage_state', 'by_key'},
    'by_key': {'now', 'mean', 'total', 'coverage_start', 'coverage_through', 'state'},
    'mark': {'key', 'kind', 'label', 'at'},
    'diagnostics': {'future_excluded', 'non_finite_excluded', 'reopens'},
}

WIRE_MARKS = (
    RateMark('cutover', 'regime', 'journal cutover', T0),
    RateMark('deploy', 'deploy', 'old deploy', datetime(2026, 11, 1, tzinfo=UTC)),
    RateMark('alpha', 'deploy', 'same instant', T0),
)


def _wire_example(**overrides) -> dict:
    """The C1 item 7 example: 7d, three pin keys covered from T0, two of them primary."""
    kwargs = {'coverage_start': T0, 'marks': WIRE_MARKS}
    kwargs.update(overrides)
    return _pins(**kwargs).to_wire()


def _instants_in(wire: dict) -> list[str]:
    found = [wire['span']['start'], wire['span']['end'], wire['headline']['now_as_of']]
    found += [tick['at'] for tick in wire['ticks']] + list(wire['smooth']['instants'])
    found += [mark['at'] for mark in wire['marks']]
    for edge in wire['bins']['edges']:
        found += [edge['start'], edge['end']]
    for line in (*wire['smooth']['series'], *wire['bins']['series']):
        for hole in line['holes']:
            found += [hole['start'], hole['end']]
    for entry in wire['headline']['by_key'].values():
        found += [entry['coverage_start'], entry['coverage_through']]
    return found


class TestWireShape:
    def test_key_sets_at_every_level(self):
        wire = _wire_example()
        assert set(wire) == WIRE_KEYS['']
        assert set(wire['span']) == WIRE_KEYS['span']
        assert all(set(tick) == WIRE_KEYS['tick'] for tick in wire['ticks'])
        assert set(wire['smooth']) == WIRE_KEYS['smooth']
        assert all(set(line) == WIRE_KEYS['smooth.series'] for line in wire['smooth']['series'])
        assert set(wire['bins']) == WIRE_KEYS['bins']
        assert all(set(edge) == WIRE_KEYS['edge'] for edge in wire['bins']['edges'])
        assert all(set(line) == WIRE_KEYS['bins.series'] for line in wire['bins']['series'])
        holes = [hole for line in (*wire['smooth']['series'], *wire['bins']['series']) for hole in line['holes']]
        assert holes and all(set(hole) == WIRE_KEYS['hole'] for hole in holes)
        assert set(wire['headline']) == WIRE_KEYS['headline']
        assert all(set(entry) == WIRE_KEYS['by_key'] for entry in wire['headline']['by_key'].values())
        assert all(set(mark) == WIRE_KEYS['mark'] for mark in wire['marks'])
        assert set(wire['diagnostics']) == WIRE_KEYS['diagnostics']

    def test_values_match_the_example(self):
        wire = _wire_example()
        assert wire['schema_version'] == 1
        assert wire['span']['kind'] == 'window'
        assert wire['span']['requested_hours'] == 168.0
        assert wire['bins']['width_minutes'] == 360
        assert wire['bins']['width_months'] is None
        assert wire['bins']['edges'][0]['covered_fraction'] == 0.6667
        assert wire['ticks'][0] == {'at': '2026-12-12T00:00:00+00:00', 'label': 'Sat 12'}
        assert wire['headline']['primary_keys'] == ['operator', 'main_health_fix']
        assert wire['headline']['coverage_state'] == 'partial_producer'
        assert wire['headline']['by_key']['operator']['state'] == 'fresh'
        assert wire['smooth']['series'][0]['holes'][0]['reason'] == 'no_producer'
        assert wire['diagnostics'] == {'future_excluded': 0, 'non_finite_excluded': 0, 'reopens': 0.0}

    def test_every_instant_is_iso_utc(self):
        instants = [at for at in _instants_in(_wire_example()) if at is not None]
        assert instants and all(isinstance(at, str) and at.endswith('+00:00') for at in instants)

    def test_marks_are_sorted_by_instant_then_key_and_kept_out_of_window(self):
        marks = _wire_example()['marks']
        assert [mark['key'] for mark in marks] == ['deploy', 'alpha', 'cutover']
        assert marks[0] == {'key': 'deploy', 'kind': 'deploy', 'label': 'old deploy',
                            'at': '2026-11-01T00:00:00+00:00'}

    def test_the_wire_is_json(self):
        json.dumps(_wire_example(), allow_nan=False)

    def test_calendar_bins_carry_months(self):
        bins = _build(window_key='all', store_epoch=NOW_1347 - timedelta(days=1000)).to_wire()['bins']
        assert isinstance(bins, dict)
        assert bins['width_minutes'] is None
        assert bins['width_months'] == 1


def _random_series(rng: random.Random):
    """A random build along one of the four source paths."""
    now = _random_now(rng)
    path = rng.choice(['weighted', 'hourly', 'cumulative', 'ratio'])
    window = _random_window(rng, now)
    extra: dict = {}
    if rng.random() < 0.3:
        extra['coverage_start'] = now - timedelta(hours=rng.uniform(0, 24 * 40))
    if rng.random() < 0.2:
        extra['coverage_through'] = now - timedelta(hours=rng.uniform(0, 30))
    if path == 'hourly':
        window = {'window_key': rng.choice(['24h', '7d'])}
        hours = [align_floor(now, FixedStep(60)) - i * HOUR for i in range(0, 24 * 8 + 8)]
        buckets = [
            HourlyCount(hour, rng.choice([None, float(rng.randrange(0, 90))]) if rng.random() < 0.1
                        else float(rng.randrange(0, 90)), 3600.0)
            for hour in hours if rng.random() < 0.97
        ]
        return _build(sources={'ops': buckets}, source_kind='hourly_counts', unit='ops/hour',
                      rate_scale_seconds=3600.0, now=now, **window, **extra)
    if path == 'cumulative':
        signed = rng.random() < 0.5
        samples, value, at = [], 0.0, now - timedelta(days=rng.choice([2, 10, 40]))
        while at <= now:
            value += rng.choice([-1.0, 0.0, 1.0, 2.0]) if signed or rng.random() < 0.9 else -1.0
            samples.append(CumulativeSample(at, value))
            at += timedelta(seconds=rng.choice([600, 600, 600, 3600, 9000]))
        if 'store_epoch' in window:
            window['store_epoch'] = min(window['store_epoch'], samples[0].at)
        return _build(sources={'done': samples}, source_kind='cumulative_samples', unit='tasks/day',
                      signed=signed, now=now, **window, **extra)
    reach = timedelta(days=rng.choice([2, 10, 120]))
    events = {
        key: [WeightedInstant(now - rng.random() * reach) for _ in range(rng.randrange(0, 80))]
        for key in ('filings', 'done')
    }
    if path == 'ratio':
        extra['ratios'] = [RatioSpec('per_done', 'filings', 'done')]
    if rng.random() < 0.2:
        extra['unavailable_keys'] = {'filings'}
    return _build(sources=events, unit='filings/day', now=now, **window, **extra)


@pytest.mark.parametrize('seed', range(40))
def test_validator_accepts_every_built_series(seed):
    rng = random.Random(seed)
    for _ in range(3):
        wire = _random_series(rng).to_wire()
        validate_rate_series(wire)
        json.dumps(wire, allow_nan=False)


def _first_value_index(values, wanted):
    return next(i for i, value in enumerate(values) if wanted(value))


def _mutate_now_basis(wire):
    wire['headline']['now_basis'] = 'whenever'


def _swap_instants(wire):
    instants = wire['smooth']['instants']
    instants[3], instants[4] = instants[4], instants[3]


def _instant_outside_span(wire):
    wire['smooth']['instants'][0] = '2026-12-01T00:00:00+00:00'


def _unknown_hole_reason(wire):
    wire['smooth']['series'][0]['holes'][0]['reason'] = 'gremlins'


def _negative_value(wire):
    values = wire['smooth']['series'][1]['values']
    values[_first_value_index(values, lambda v: v is not None and v > 0)] = -1.0


def _broken_conservation(wire):
    counts = wire['bins']['series'][0]['counts']
    counts[_first_value_index(counts, lambda c: c is not None)] += 1.0


def _too_many_instants(wire):
    wire['smooth']['instants'] = [wire['smooth']['instants'][0]] * 526


def _unexplained_null(wire):
    wire['smooth']['series'][1]['values'][-1] = None


def _non_contiguous_edges(wire):
    edge = wire['bins']['edges'][2]
    edge['end'] = '2026-12-12T01:00:00+00:00'


def _shorter_values(wire):
    wire['smooth']['series'][0]['values'].pop()


def _over_full_edge(wire):
    wire['bins']['edges'][3]['covered_fraction'] = 1.2


def _ghost_primary(wire):
    wire['headline']['primary_keys'] = ['operator', 'ghost']


def _schema_two(wire):
    wire['schema_version'] = 2


def _no_headline(wire):
    del wire['headline']


_MUTATIONS = [
    pytest.param(_schema_two, RateSeriesInvariant.SCHEMA, id='schema-version-2'),
    pytest.param(_no_headline, RateSeriesInvariant.SCHEMA, id='missing-headline'),
    pytest.param(_shorter_values, RateSeriesInvariant.ARRAY_LENGTH, id='values-one-short'),
    pytest.param(_swap_instants, RateSeriesInvariant.INSTANT_ORDER, id='instants-out-of-order'),
    pytest.param(_instant_outside_span, RateSeriesInvariant.INSTANT_ORDER, id='instant-outside-span'),
    pytest.param(_unknown_hole_reason, RateSeriesInvariant.HOLES, id='unknown-hole-reason'),
    pytest.param(_negative_value, RateSeriesInvariant.SIGN, id='negative-unsigned-value'),
    pytest.param(_broken_conservation, RateSeriesInvariant.CONSERVATION, id='broken-conservation'),
    pytest.param(_too_many_instants, RateSeriesInvariant.BOUNDS, id='526-instants'),
    pytest.param(_unexplained_null, RateSeriesInvariant.NULL_EXPLAINED, id='unexplained-null'),
    pytest.param(_mutate_now_basis, RateSeriesInvariant.HEADLINE, id='now-basis-whenever'),
    pytest.param(_ghost_primary, RateSeriesInvariant.HEADLINE, id='primary-key-absent'),
    pytest.param(_over_full_edge, RateSeriesInvariant.EDGES, id='covered-fraction-1.2'),
    pytest.param(_non_contiguous_edges, RateSeriesInvariant.EDGES, id='non-contiguous-edges'),
]


@pytest.mark.parametrize(('mutate', 'rule'), _MUTATIONS)
def test_validator_rejects_each_broken_rule(mutate, rule):
    wire = copy.deepcopy(_wire_example())
    validate_rate_series(wire)
    mutate(wire)
    with pytest.raises(RateSeriesContractError) as caught:
        validate_rate_series(wire)
    assert isinstance(caught.value, DatumContractError)
    assert caught.value.invariant is DatumInvariant.VALUE_CONTRACT
    assert caught.value.rule is rule
    assert str(caught.value).startswith(f'{rule.value}: ')


# --- Section 4: the Datum adapter --------------------------------------------


class TestRateSeriesDatum:
    def test_a_measured_series_is_fresh_at_its_span_end(self):
        series = _build(sources=_landings(NOW_1347 - timedelta(hours=2)))
        datum = rate_series_datum(series=series, as_of=None, freshness_bound_seconds=30)
        assert datum.state is DatumState.FRESH
        assert datum.value == series.to_wire()
        assert datum.as_of == series.span.end
        assert datum.reason is None
        assert datum.freshness_bound_seconds == 30
        assert datum.to_wire()['value'] == series.to_wire()
        validate_datum(datum, served_at=NOW_1347)

    def test_an_explicit_as_of_wins(self):
        series = _build()
        measured = NOW_1347 + timedelta(seconds=5)
        datum = rate_series_datum(series=series, as_of=measured, freshness_bound_seconds=30)
        assert datum.as_of == measured

    def test_no_series_is_unknown_with_its_reason(self):
        datum = rate_series_datum(series=None, as_of=None, freshness_bound_seconds=30,
                                  reason='runs.db unreadable')
        assert datum.state is DatumState.UNKNOWN
        assert (datum.value, datum.as_of, datum.reason) == (None, None, 'runs.db unreadable')
        validate_datum(datum, served_at=NOW_1347)

    @pytest.mark.parametrize('reason', [None, '', '   '])
    def test_an_unknown_datum_needs_a_reason(self, reason):
        with pytest.raises(ValueError, match='reason'):
            rate_series_datum(series=None, as_of=None, freshness_bound_seconds=30, reason=reason)

    def test_an_unknown_override_drops_the_value(self):
        datum = rate_series_datum(series=_build(), as_of=None, freshness_bound_seconds=30,
                                  state_override=DatumState.UNKNOWN, reason='peer runs.db unreadable')
        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.as_of is None

    def test_a_zero_span_is_unknown_with_a_reason_naming_the_span(self):
        datum = rate_series_datum(series=_build(window_key='all'), as_of=None, freshness_bound_seconds=30)
        assert datum.state is DatumState.UNKNOWN
        assert datum.value is None
        assert datum.reason and 'span' in datum.reason
        validate_datum(datum, served_at=NOW_1347)

    def test_a_lower_bound_keeps_its_value_and_joins_its_notes(self):
        series = _build()
        datum = rate_series_datum(series=series, as_of=None, freshness_bound_seconds=30,
                                  state_override=DatumState.LOWER_BOUND, reason='proj_b missing',
                                  bound_notes=('since 12-16',))
        assert datum.state is DatumState.LOWER_BOUND
        assert datum.value == series.to_wire()
        assert datum.reason == 'proj_b missing; since 12-16'
        validate_datum(datum, served_at=NOW_1347)

    def test_a_lower_bound_needs_a_reason(self):
        with pytest.raises(ValueError, match='reason'):
            rate_series_datum(series=_build(), as_of=None, freshness_bound_seconds=30,
                              state_override=DatumState.LOWER_BOUND)

    def test_a_stale_series_with_a_reason_is_a_valid_datum(self):
        datum = rate_series_datum(series=_build(), as_of=None, freshness_bound_seconds=30,
                                  state_override=DatumState.STALE, reason='collector paused')
        validate_datum(datum, served_at=NOW_1347 + timedelta(minutes=10))

    def test_the_adapter_validates_before_wrapping(self):
        series = _build(sources=_landings(NOW_1347 - timedelta(hours=2)))
        line = series.bins.series[0]
        broken_counts = tuple(None if c is None else c + 1.0 for c in line.counts)
        broken = dataclasses.replace(
            series, bins=dataclasses.replace(series.bins, series=(dataclasses.replace(line, counts=broken_counts),)),
        )
        with pytest.raises(RateSeriesContractError) as caught:
            rate_series_datum(series=broken, as_of=None, freshness_bound_seconds=30)
        assert caught.value.rule is RateSeriesInvariant.CONSERVATION
