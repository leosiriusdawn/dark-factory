"""Tests for dashboard.data.rate_window — the UTC time grid and window ladder.

Pins ``plans/dashboard-unified-rate-card-prd.md`` §5 C1's step types,
alignment and ``RATE_WINDOW_SPEC`` ladder table. The span, generated axes and
the per-call ``all`` rung are pinned through ``build_rate_series`` in
``test_rate_series.py``. Every instant here is a fixed tz-aware literal; the
property tests are seeded ``random.Random`` loops.
"""

from __future__ import annotations

import dataclasses
import random
from collections.abc import Mapping, MutableMapping
from datetime import UTC, datetime, timedelta, timezone

import pytest

from dashboard.data.rate_window import (
    DEFAULT_FIXED_ORIGIN,
    MONDAY_1970_EPOCH,
    RATE_WINDOW_SPEC,
    CalendarStep,
    CalendarUnit,
    FixedStep,
    TickLabel,
    align_ceil,
    align_floor,
    parse_enum,
)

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


# --- Section 1: UTC time grid ------------------------------------------------


class TestStepConstructors:
    @pytest.mark.parametrize('minutes', [0, -15])
    def test_fixed_step_rejects_non_positive_minutes(self, minutes):
        with pytest.raises(ValueError, match=rf'minutes.*{minutes}'):
            FixedStep(minutes=minutes)

    def test_fixed_step_rejects_naive_origin(self):
        with pytest.raises(ValueError, match='origin'):
            FixedStep(minutes=60, origin=datetime(1970, 1, 1))

    def test_parse_enum_rejects_an_unknown_calendar_unit(self):
        with pytest.raises(ValueError, match="unit.*'fortnight'"):
            parse_enum(CalendarUnit, 'unit', 'fortnight')

    def test_parse_enum_accepts_the_prd_plain_string(self):
        assert parse_enum(CalendarUnit, 'unit', 'quarter') is CalendarUnit.QUARTER

    def test_calendar_step_rejects_zero_count(self):
        with pytest.raises(ValueError, match='count.*0'):
            CalendarStep(unit=CalendarUnit.MONTH, count=0)

    def test_calendar_step_months(self):
        assert CalendarStep(unit=CalendarUnit.QUARTER).months == 3
        assert CalendarStep(unit=CalendarUnit.YEAR, count=1).months == 12
        assert CalendarStep(unit=CalendarUnit.MONTH, count=2).months == 2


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
        expected_origins = {
            '90d': MONDAY_1970_EPOCH,
            '28d': DEFAULT_FIXED_ORIGIN,
            '30d': DEFAULT_FIXED_ORIGIN,
        }
        for window_key, origin in expected_origins.items():
            tick_step = RATE_WINDOW_SPEC[window_key].tick_step
            assert isinstance(tick_step, FixedStep)
            assert tick_step.origin == origin

    def test_mapping_is_read_only(self):
        assert isinstance(RATE_WINDOW_SPEC, Mapping)
        assert not isinstance(RATE_WINDOW_SPEC, MutableMapping)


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
