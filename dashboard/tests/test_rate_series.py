"""Tests for dashboard.data.rate_series — the one pure rate-series builder.

Pins the contract declared in ``plans/dashboard-unified-rate-card-prd.md``
§5 C1 (public types, the ``RATE_WINDOW_SPEC`` ladder, the computation and
edge-case invariants, and the item 7 wire) and the §6 arithmetic of rows 1-6.

Every instant here is a fixed tz-aware literal: these tests read no clock,
exactly as the code under test does not. Property tests are seeded
``random.Random`` loops, so a failing case names its seed in the test id.
"""

from __future__ import annotations

import random
from datetime import UTC, datetime, timedelta, timezone

import pytest

from dashboard.data.rate_series import (
    DEFAULT_FIXED_ORIGIN,
    MONDAY_1970_EPOCH,
    CalendarStep,
    CalendarUnit,
    FixedStep,
    align_ceil,
    align_floor,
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
