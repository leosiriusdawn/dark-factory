"""Tests for scripts/_report_stats.py, the shared report statistics.

The hand-checked cases here moved from the suites of the reports that used to
carry their own copies: scripts/tests/test_merge_lane_throughput.py,
tests/scripts/test_verify_budget_census_aggregation.py,
scripts/tests/test_review_model_admission.py and
scripts/tests/test_audit_model_admission.py. Each CLI suite keeps the tests
that drive the shared grammar through its own ``--window`` flag.
"""
from __future__ import annotations

import argparse
from datetime import UTC, datetime, timedelta

import _report_stats
import pytest

NOW = datetime(2026, 9, 5, 12, 30, tzinfo=UTC)


# --- interpolated_percentile ---


def test_interpolated_percentile_of_nothing_is_none_never_zero():
    # NOT 0.0: "no run in this window" must never render as a p50 of zero.
    assert _report_stats.interpolated_percentile([], 50) is None


def test_interpolated_percentile_of_one_value_is_that_value():
    assert _report_stats.interpolated_percentile([10.0], 50) == 10.0
    assert _report_stats.interpolated_percentile([3300.0], 90) == 3300.0


def test_interpolated_percentile_interpolates_between_order_statistics():
    assert _report_stats.interpolated_percentile([0.0, 1.0, 3.0, 4.0], 50) == 2.0
    assert _report_stats.interpolated_percentile(
        [0.0, 1.0, 2.0, 3.0], 90,
    ) == pytest.approx(2.7)


def test_interpolated_percentile_sorts_its_input():
    assert _report_stats.interpolated_percentile([4.0, 0.0, 3.0, 1.0], 50) == 2.0
    assert _report_stats.interpolated_percentile(
        [500.0, 100.0, 400.0, 200.0, 300.0], 50,
    ) == 300.0


def test_interpolated_percentile_by_hand_checked_arithmetic():
    """values = [100, 200, 300, 400, 500], n=5.

    p50: k = (5-1) * 0.50 = 2.0      -> exactly s[2]           = 300
    p90: k = (5-1) * 0.90 = 3.6      -> s[3] + 0.6*(s[4]-s[3]) = 460
    """
    values = [100.0, 200.0, 300.0, 400.0, 500.0]
    assert _report_stats.interpolated_percentile(values, 50) == 300.0
    assert _report_stats.interpolated_percentile(values, 90) == pytest.approx(460.0)


def test_interpolated_percentile_of_an_even_length_series_interpolates_the_median():
    """values = [10, 20, 30, 40], n=4. p50: k = 3 * 0.5 = 1.5 -> 20 + 0.5*10 = 25."""
    assert _report_stats.interpolated_percentile([10.0, 20.0, 30.0, 40.0], 50) == 25.0


# --- nearest_rank_percentile ---


def test_nearest_rank_of_nothing_is_none():
    assert _report_stats.nearest_rank_percentile([], 50) is None


def test_nearest_rank_of_one_value_is_that_value():
    assert _report_stats.nearest_rank_percentile([7.5], 95) == 7.5


@pytest.mark.parametrize(('pct', 'expected'), [(50, 10), (95, 19)])
def test_nearest_rank_over_one_to_twenty(pct, expected):
    assert _report_stats.nearest_rank_percentile(list(range(1, 21)), pct) == expected


def test_nearest_rank_p95_of_eighteen_is_the_maximum():
    """ceil(0.95 * 18) = 18: on the D6 merger arm's n, p95 IS the worst run."""
    assert _report_stats.nearest_rank_percentile(list(range(1, 19)), 95) == 18


def test_nearest_rank_does_not_depend_on_input_order():
    assert _report_stats.nearest_rank_percentile([5, 1, 4, 2, 3], 50) == 3


@pytest.mark.parametrize('pct', [0, 1, 33, 50, 90, 95, 99, 100])
def test_nearest_rank_always_returns_an_observed_value(pct):
    values = [1.3, 7.25, 2.0, 11.5, 4.75]
    assert _report_stats.nearest_rank_percentile(values, pct) in values


# --- parse_instant ---


def test_a_naive_instant_reads_as_utc():
    parsed = _report_stats.parse_instant('2026-09-12T06:43:16')
    assert parsed == datetime(2026, 9, 12, 6, 43, 16, tzinfo=UTC)
    assert parsed is not None and parsed.utcoffset() == timedelta(0)


def test_an_offset_bearing_instant_is_converted_to_the_same_utc_instant():
    parsed = _report_stats.parse_instant('2026-09-12T07:43:16+01:00')
    assert parsed == datetime(2026, 9, 12, 6, 43, 16, tzinfo=UTC)
    assert parsed is not None and parsed.utcoffset() == timedelta(0)


def test_a_negative_offset_crosses_the_utc_day_boundary():
    parsed = _report_stats.parse_instant('2026-09-13T23:30:00-04:00')
    assert parsed == datetime(2026, 9, 14, 3, 30, tzinfo=UTC)


@pytest.mark.parametrize(
    'raw', [None, 42, '', 'not a date', '2026-13-45T99:99:99+00:00'],
)
def test_an_unparseable_instant_is_none_rather_than_a_default(raw):
    assert _report_stats.parse_instant(raw) is None


# --- parse_window ---


@pytest.mark.parametrize(
    ('spec', 'span'),
    [
        ('6h', timedelta(hours=6)),
        ('24h', timedelta(hours=24)),
        ('14d', timedelta(days=14)),
        ('30d', timedelta(days=30)),
    ],
)
def test_the_relative_form_ends_at_now(spec, span):
    lo, hi = _report_stats.parse_window(spec, NOW)
    assert (lo, hi) == (NOW - span, NOW)
    assert lo.utcoffset() == timedelta(0)
    assert hi.utcoffset() == timedelta(0)


def test_the_dated_form_is_exactly_those_two_instants():
    lo, hi = _report_stats.parse_window(
        '2026-08-20T16:10:00+00:00..2026-09-03T16:10:00+00:00', NOW,
    )
    assert lo == datetime(2026, 8, 20, 16, 10, tzinfo=UTC)
    assert hi == datetime(2026, 9, 3, 16, 10, tzinfo=UTC)


def test_naive_endpoints_are_read_as_utc():
    lo, hi = _report_stats.parse_window('2026-08-20T16:10:00..2026-09-03T16:10:00', NOW)
    assert lo == datetime(2026, 8, 20, 16, 10, tzinfo=UTC)
    assert hi == datetime(2026, 9, 3, 16, 10, tzinfo=UTC)
    assert lo.utcoffset() == timedelta(0)


def test_mixed_naive_and_aware_endpoints_are_both_utc():
    lo, hi = _report_stats.parse_window(
        '2026-08-20T16:10:00..2026-09-03T16:10:00+00:00', NOW,
    )
    assert lo == datetime(2026, 8, 20, 16, 10, tzinfo=UTC)
    assert hi == datetime(2026, 9, 3, 16, 10, tzinfo=UTC)


def test_date_only_endpoints_are_midnight_utc():
    lo, hi = _report_stats.parse_window('2026-08-20..2026-09-03', NOW)
    assert lo == datetime(2026, 8, 20, 0, 0, tzinfo=UTC)
    assert hi == datetime(2026, 9, 3, 0, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    'spec',
    [
        '', 'd', 'h', '14', '14x', '24hours', '24h ', '24 h', '24H', '1.5d',
        '0d', '0h', '-3d', '-1h', 'fortnight', '..', 'a..b',
        '2026-09-14T00:00:00+00:00..', 'nonsense..alsononsense', '24h\n',
        # out of range: the span overflows datetime or C int arithmetic
        '999999999d', '9999999999h', '99999999999d',
    ],
)
def test_a_malformed_spec_is_rejected_echoing_the_spec(spec):
    # The offending text must be echoed back: a bare "bad window" would make
    # the operator guess which of several --window flags was wrong.
    with pytest.raises(argparse.ArgumentTypeError) as caught:
        _report_stats.parse_window(spec, NOW)
    assert repr(spec) in str(caught.value)


@pytest.mark.parametrize(
    'spec',
    [
        # reversed: far more often a pasted-backwards pair than a request
        '2026-09-03T16:10:00+00:00..2026-08-20T16:10:00+00:00',
        # lo == hi: an empty window
        '2026-09-03T16:10:00+00:00..2026-09-03T16:10:00+00:00',
        # three parts
        '2026-08-20..2026-08-25..2026-09-03',
    ],
)
def test_a_bad_dated_range_is_rejected_echoing_the_spec(spec):
    with pytest.raises(argparse.ArgumentTypeError) as caught:
        _report_stats.parse_window(spec, NOW)
    assert repr(spec) in str(caught.value)


# --- format_stat ---


def test_an_absent_statistic_renders_not_available():
    assert _report_stats.format_stat(None) == 'n/a'


def test_a_statistic_renders_to_the_requested_digits():
    assert _report_stats.format_stat(2.345, digits=1) == '2.3'


def test_a_real_zero_statistic_renders_as_zero_not_as_not_available():
    assert _report_stats.format_stat(0.0) == '0.0'
