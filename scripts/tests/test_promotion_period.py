"""Tests for _promotion_period.py — the promotion-period arithmetic the gate scripts share.

A window is half-open [end - days, end), the p95 is linear interpolation, and
the period is that p95 rounded up to the whole hour.
"""
from __future__ import annotations

import argparse
import sqlite3
import statistics
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import _promotion_period as pp
import pytest

END = datetime(2026, 11, 30, tzinfo=UTC)
WINDOW = pp.window_ending(END, days=14)
START = END - timedelta(days=14)


def test_the_window_ends_at_end_and_spans_days():
    assert (WINDOW.start, WINDOW.end) == (START, END)


def test_the_window_is_half_open():
    assert WINDOW.holds(START)
    assert not WINDOW.holds(END)
    assert not WINDOW.holds(START - timedelta(seconds=1))


def test_a_grace_extends_the_window_end():
    grace = timedelta(days=1)

    assert WINDOW.holds(END + timedelta(hours=23), grace=grace)
    assert not WINDOW.holds(END + timedelta(days=1), grace=grace)


@pytest.mark.parametrize('values', [[0.0, 100.0], [float(v) for v in range(1, 101)], [5.0, 1.0, 3.0, 9.0]])
def test_the_p95_is_linear_interpolation(values):
    assert pp.p95(values) == pytest.approx(statistics.quantiles(values, n=100, method='inclusive')[94])


def test_the_p95_of_two_points_interpolates_between_them():
    assert pp.p95([0.0, 100.0]) == pytest.approx(95.0)


def test_one_value_is_its_own_p95():
    assert pp.p95([42.0]) == 42.0


@pytest.mark.parametrize(('p95_secs', 'period'), [
    (13135.0, 14400), (14400.0, 14400), (3600.5, 7200), (1.0, 3600),
])
def test_the_period_is_the_p95_rounded_up_to_the_hour(p95_secs, period):
    assert pp.promotion_period(p95_secs) == period


def test_a_naive_instant_is_read_as_utc():
    parsed = pp.parse_instant('2026-11-30T12:00:00')

    assert parsed.tzinfo is not None
    assert parsed == datetime(2026, 11, 30, 12, tzinfo=UTC)


def test_an_offset_instant_keeps_its_instant():
    parsed = pp.parse_instant('2026-11-30T12:00:00+02:00')

    assert parsed == datetime(2026, 11, 30, 12, tzinfo=timezone(timedelta(hours=2)))
    assert parsed == datetime(2026, 11, 30, 10, tzinfo=UTC)


@pytest.mark.parametrize('value', ['0', '-1'])
def test_days_must_be_positive(value):
    with pytest.raises(argparse.ArgumentTypeError):
        pp.positive_days(value)


def test_positive_days_parses_a_number():
    assert pp.positive_days('14') == 14.0


def test_an_end_that_is_not_an_instant_is_an_argument_error():
    with pytest.raises(argparse.ArgumentTypeError):
        pp.end_instant('not-a-date')


def _recording_report(calls: list):
    def report(db: Path, window: pp.Window) -> int:
        calls.append((db, window))
        return 0
    return report


def test_run_cli_hands_the_report_the_db_and_the_window_ending_at_end():
    calls: list = []

    rc = pp.run_cli(
        ['--db', 'runs.db', '--end', END.isoformat(), '--days', '14'],
        description='d', report=_recording_report(calls),
    )

    assert rc == 0
    assert calls == [(Path('runs.db'), WINDOW)]


def test_run_cli_defaults_to_fourteen_days_ending_now():
    calls: list = []
    before = datetime.now(UTC)

    pp.run_cli(['--db', 'runs.db'], description='d', report=_recording_report(calls))

    (_, window), = calls
    assert before <= window.end <= datetime.now(UTC)
    assert window.end - window.start == timedelta(days=pp.DEFAULT_DAYS)


def test_run_cli_requires_a_db():
    with pytest.raises(SystemExit):
        pp.run_cli([], description='d', report=_recording_report([]))


def test_run_cli_reports_a_store_error_on_stderr_and_exits_non_zero(capsys):
    def report(db: Path, window: pp.Window) -> int:
        raise sqlite3.OperationalError('unable to open database file')

    rc = pp.run_cli(['--db', 'absent.db'], description='d', report=report)

    assert rc == 1
    assert 'absent.db: unable to open database file' in capsys.readouterr().err
