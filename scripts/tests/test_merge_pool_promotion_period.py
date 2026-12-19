"""Tests for merge_pool_promotion_period.py — the p95 merge-queue wait to first pick, rounded up to the hour.

A request's wait runs from its first ``merge_queued`` row to its first
``merge_dequeued`` row under the same ``data.request_id``. Requests count by
their first merge_queued in [start, end); picks count up to end + 3 days.
"""
from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta

import _promotion_period
import merge_pool_promotion_period as mod
import pytest

END = datetime(2026, 12, 11, tzinfo=UTC)
WINDOW = _promotion_period.window_ending(END, days=14)
START = END - timedelta(days=14)
MID = START + timedelta(days=7)


def _event(event_type: str, at: datetime, request_id: str | None, task_id: str) -> dict:
    data = {'branch': task_id, 'lane': 'normal'}
    if request_id is not None:
        data['request_id'] = request_id
    return {
        'timestamp': at.isoformat(), 'event_type': event_type, 'task_id': task_id,
        'phase': 'merge', 'data': data,
    }


def _queued(at: datetime, request_id: str | None, task_id: str = '42') -> dict:
    return _event('merge_queued', at, request_id, task_id)


def _dequeued(at: datetime, request_id: str, task_id: str = '42') -> dict:
    return _event('merge_dequeued', at, request_id, task_id)


def test_a_requests_wait_is_its_first_dequeue_minus_its_queue(make_runs_db):
    db = make_runs_db([_queued(MID, 'mr-a'), _dequeued(MID + timedelta(seconds=600), 'mr-a')])

    assert mod.load_pick_waits(db, WINDOW).waits == (600.0,)


def test_a_re_queued_request_counts_once_from_its_first_queue(make_runs_db):
    db = make_runs_db([
        _queued(MID, 'mr-a'),
        _queued(MID + timedelta(hours=1), 'mr-a'),
        _dequeued(MID + timedelta(hours=5), 'mr-a'),
    ])

    assert mod.load_pick_waits(db, WINDOW).waits == (18000.0,)


def test_a_request_dequeued_twice_counts_once_at_its_first_dequeue(make_runs_db):
    db = make_runs_db([
        _queued(MID, 'mr-a'),
        _dequeued(MID + timedelta(seconds=60), 'mr-a'),
        _dequeued(MID + timedelta(seconds=900), 'mr-a'),
    ])

    assert mod.load_pick_waits(db, WINDOW).waits == (60.0,)


def test_rows_pair_by_request_id_not_task_id(make_runs_db):
    later = MID + timedelta(hours=1)
    db = make_runs_db([
        _queued(MID, 'mr-a'),
        _dequeued(MID + timedelta(seconds=100), 'mr-a'),
        _queued(later, 'mr-b'),
        _dequeued(later + timedelta(seconds=50), 'mr-b'),
    ])

    assert mod.load_pick_waits(db, WINDOW).waits == (100.0, 50.0)


def test_a_request_never_dequeued_is_counted_not_a_wait(make_runs_db):
    db = make_runs_db([
        _queued(MID, 'mr-a'),
        _queued(MID, 'mr-b'),
        _dequeued(MID + timedelta(seconds=30), 'mr-b'),
        _dequeued(MID + timedelta(seconds=40), 'mr-chain'),
    ])

    sample = mod.load_pick_waits(db, WINDOW)

    assert sample.waits == (30.0,)
    assert sample.never_picked == 1


def test_requests_count_by_their_first_queue_in_the_half_open_window(make_runs_db):
    db = make_runs_db([
        _queued(START - timedelta(seconds=1), 'mr-early'),
        _queued(MID, 'mr-early'),
        _dequeued(MID + timedelta(seconds=1), 'mr-early'),
        _queued(START, 'mr-start'),
        _dequeued(START + timedelta(seconds=2), 'mr-start'),
        _queued(END, 'mr-end'),
        _dequeued(END + timedelta(seconds=3), 'mr-end'),
    ])

    assert mod.load_pick_waits(db, WINDOW).waits == (2.0,)


def test_picks_count_up_to_three_days_past_the_window(make_runs_db):
    late = END - timedelta(hours=1)
    db = make_runs_db([
        _queued(late, 'mr-in'),
        _dequeued(END + timedelta(days=2), 'mr-in'),
        _queued(late, 'mr-out'),
        _dequeued(END + timedelta(days=3), 'mr-out'),
    ])

    sample = mod.load_pick_waits(db, WINDOW)

    assert sample.waits == ((timedelta(days=2, hours=1)).total_seconds(),)
    assert sample.never_picked == 1


def test_a_queued_row_with_no_request_id_is_skipped_and_counted(make_runs_db):
    db = make_runs_db([
        _queued(MID, None),
        _queued(MID, 'mr-a'),
        _dequeued(MID + timedelta(seconds=5), 'mr-a'),
    ])

    sample = mod.load_pick_waits(db, WINDOW)

    assert sample.waits == (5.0,)
    assert sample.unkeyed == 1


def test_a_dequeue_before_the_first_queue_is_not_its_pick(make_runs_db):
    db = make_runs_db([
        _dequeued(MID - timedelta(seconds=10), 'mr-a'),
        _queued(MID, 'mr-a'),
        _dequeued(MID + timedelta(seconds=60), 'mr-a'),
        _dequeued(MID - timedelta(seconds=10), 'mr-b'),
        _queued(MID, 'mr-b'),
    ])

    sample = mod.load_pick_waits(db, WINDOW)

    assert sample.waits == (60.0,)
    assert sample.never_picked == 1


def test_a_queued_row_with_no_request_id_outside_the_window_is_not_counted(make_runs_db):
    db = make_runs_db([
        _queued(START - timedelta(seconds=1), None),
        _queued(MID, 'mr-a'),
        _dequeued(MID + timedelta(seconds=5), 'mr-a'),
    ])

    assert mod.load_pick_waits(db, WINDOW).unkeyed == 0


def test_the_report_names_n_the_window_the_raw_p95_and_the_config_line(make_runs_db, capsys):
    rows = []
    for i in range(21):
        rows += [_queued(MID, f'mr-{i}'), _dequeued(MID + timedelta(seconds=34277), f'mr-{i}')]
    db = make_runs_db(rows)

    rc = mod.main(['--db', str(db), '--end', END.isoformat(), '--days', '14'])

    out = capsys.readouterr().out
    assert rc == 0
    assert 'n=21' in out
    assert START.isoformat() in out and END.isoformat() in out
    assert '34277' in out
    assert out.rstrip().splitlines()[-1] == 'merge_pool.promote_after_secs: 36000'


def test_no_qualifying_waits_says_so_and_exits_non_zero(make_runs_db, capsys):
    db = make_runs_db([_queued(MID, 'mr-a')])

    rc = mod.main(['--db', str(db), '--end', END.isoformat()])

    assert rc != 0
    captured = capsys.readouterr()
    assert 'no merge requests' in captured.out + captured.err
    assert 'merge_pool.promote_after_secs' not in captured.out


def test_the_db_is_opened_read_only_so_a_missing_db_is_an_error_not_a_new_file(tmp_path):
    missing = tmp_path / 'absent.db'

    with pytest.raises(sqlite3.OperationalError):
        mod.load_pick_waits(missing, WINDOW)
    assert not missing.exists()
