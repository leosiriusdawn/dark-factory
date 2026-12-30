"""Tests for verify_admission_promotion_period.py — the p95 task-leg admission wait, rounded up to the hour.

A task-role leg's wait is ``granted_at - arrived_at`` from its ISO stamps. Rows
count when their event timestamp is in [start, end + 1 day), legs when their
arrival is in [start, end).
"""
from __future__ import annotations

from datetime import UTC, datetime, timedelta

import _promotion_period
import pytest
import verify_admission_promotion_period as mod
from shared.tasks_db_readonly import TaskDbProblem, TaskDbUnreadable

END = datetime(2026, 11, 30, tzinfo=UTC)
WINDOW = _promotion_period.window_ending(END, days=14)
START = END - timedelta(days=14)
MID = START + timedelta(days=7)


def _leg(arrived_at: datetime, wait_secs: float | None, *, waited_secs: float = 1.0) -> dict:
    granted_at = None if wait_secs is None else (arrived_at + timedelta(seconds=wait_secs)).isoformat()
    return {
        'plan_id': 'p', 'module': 'm', 'scope_kind': 'full_suite', 'order': 'arrival',
        'arrived_at': arrived_at.isoformat(), 'granted_at': granted_at, 'waited_secs': waited_secs,
        'depth_at_arrival': 0, 'slot_held': True, 'flock_wait_secs': 0.01, 'held_secs': 5.0,
        'rc': 0, 'timed_out': False,
    }


def _row(timestamp: datetime, legs: list[dict], *, role: str = 'task') -> dict:
    return {
        'timestamp': timestamp.isoformat(), 'event_type': 'verify_admission_plan',
        'task_id': '42' if role == 'task' else None, 'phase': 'verify', 'role': role,
        'data': {
            'plan_id': 'p', 'task_id': '42' if role == 'task' else None, 'role': role,
            'outcome': 'returned', 'order': 'arrival', 'plan_arrival_at': timestamp.isoformat(),
            'completed_at': timestamp.isoformat(), 'legs': legs,
        },
    }


def test_a_task_legs_wait_is_granted_minus_arrived_not_its_waited_secs(make_runs_db):
    db = make_runs_db([_row(MID + timedelta(hours=1), [_leg(MID, 600.0, waited_secs=1.0)])])

    assert mod.load_task_waits(db, WINDOW).waits == (600.0,)


def test_background_legs_are_excluded_and_counted(make_runs_db):
    db = make_runs_db([
        _row(MID, [_leg(MID, 60.0)]),
        _row(MID, [_leg(MID, 9000.0), _leg(MID, 9000.0)], role='background'),
    ])

    sample = mod.load_task_waits(db, WINDOW)

    assert sample.waits == (60.0,)
    assert sample.background_legs == 2


def test_a_leg_never_granted_does_not_count(make_runs_db):
    db = make_runs_db([_row(MID, [_leg(MID, None), _leg(MID, 30.0)])])

    sample = mod.load_task_waits(db, WINDOW)

    assert sample.waits == (30.0,)
    assert sample.ungranted_legs == 1


def test_legs_count_by_arrival_in_the_half_open_window(make_runs_db):
    db = make_runs_db([_row(END, [
        _leg(START - timedelta(seconds=1), 1.0),
        _leg(START, 2.0),
        _leg(END - timedelta(seconds=1), 3.0),
        _leg(END, 4.0),
    ])])

    assert mod.load_task_waits(db, WINDOW).waits == (2.0, 3.0)


def test_rows_count_by_timestamp_up_to_a_day_past_the_window(make_runs_db):
    late_leg = END - timedelta(hours=1)
    db = make_runs_db([
        _row(START - timedelta(seconds=1), [_leg(START, 1.0)]),
        _row(END + timedelta(hours=23), [_leg(late_leg, 2.0)]),
        _row(END + timedelta(days=1), [_leg(late_leg, 3.0)]),
    ])

    assert mod.load_task_waits(db, WINDOW).waits == (2.0,)


def test_the_report_names_n_the_window_the_raw_p95_and_the_config_line(make_runs_db, capsys):
    db = make_runs_db([_row(MID, [_leg(MID, 13135.0) for _ in range(21)])])

    rc = mod.main(['--db', str(db), '--end', END.isoformat(), '--days', '14'])

    out = capsys.readouterr().out
    assert rc == 0
    assert 'n=21' in out
    assert START.isoformat() in out and END.isoformat() in out
    assert '13135' in out
    assert out.rstrip().splitlines()[-1] == 'verify_admission_priority_age_secs: 14400'


def test_no_qualifying_legs_says_so_and_exits_non_zero(make_runs_db, capsys):
    db = make_runs_db([_row(MID, [_leg(MID, 60.0)], role='background')])

    rc = mod.main(['--db', str(db), '--end', END.isoformat()])

    assert rc != 0
    captured = capsys.readouterr()
    assert 'no task-role legs' in captured.out + captured.err
    assert 'verify_admission_priority_age_secs' not in captured.out


def test_the_db_is_opened_read_only_so_a_missing_db_is_an_error_not_a_new_file(tmp_path):
    missing = tmp_path / 'absent.db'

    with pytest.raises(TaskDbUnreadable) as refused:
        mod.load_task_waits(missing, WINDOW)
    assert refused.value.reason is TaskDbProblem.ABSENT
    assert not missing.exists()
