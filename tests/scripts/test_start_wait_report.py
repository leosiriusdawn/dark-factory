"""scripts/start_wait_report.py: the wait from ready to first start (task 12593).

Drives the script's public seam, ``main(argv)`` and what it prints, over a
fixture runs.db written by ``shared.runs_read.fixture.write_runs_db_fixture``
and a fixture tasks.db built from ``shared.task_store_schema.TASK_STORE_DDL``.
The definitions under test are the script's module docstring.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import start_wait_report
from shared.run_events import EventType
from shared.runs_read.fixture import write_runs_db_fixture
from shared.task_store_schema import TASK_STORE_DDL

SINCE = datetime(2026, 12, 1, tzinfo=UTC)
UNTIL = datetime(2026, 12, 15, tzinfo=UTC)
START = datetime(2026, 12, 10, tzinfo=UTC)
"""When the window's starts happen."""


def _iso(value: datetime) -> str:
    return value.isoformat()


def _files(n: int) -> list[str]:
    return [f'm{i}/f.py' for i in range(n)]


def _dispatch(task_id: int, at: datetime, modules: int, priority: str) -> dict:
    return {
        'timestamp': _iso(at), 'task_id': str(task_id), 'event_type': EventType.lock_acquired,
        'data': {'modules': _files(modules), 'priority': priority},
    }


# (id, priority, status, created_at, metadata, dependencies)
TASKS = [
    # A: high, 9 files, filed 48 h before its first start.
    (1, 'high', 'in-progress', START - timedelta(hours=48), {'files': _files(9)}, []),
    # B: medium, 2 files; its dependency C landed 5 h before B started.
    (2, 'medium', 'in-progress', START - timedelta(days=5), {'files': _files(2)}, [3]),
    (3, 'medium', 'done', START - timedelta(days=6), {}, []),
    # D: dispatched before the window and again inside it.
    (4, 'high', 'in-progress', SINCE - timedelta(days=3), {}, []),
    # E: only a plan_refinement acquire, which is not a start.
    (5, 'high', 'in-progress', START - timedelta(hours=10), {}, []),
    # F: pending, 12 files, ready 30 h before the window's end, never started.
    (6, 'high', 'pending', UNTIL - timedelta(hours=30), {'files': _files(12)}, []),
    # G deterministic, H milestone, I no filing time: each excluded.
    (7, 'low', 'in-progress', START - timedelta(hours=2), {'task_kind': 'deterministic'}, []),
    (8, 'low', 'in-progress', START - timedelta(hours=2), {'milestone': {'due': '2026-12-31'}}, []),
    (9, 'low', 'in-progress', None, {}, []),
    # J: medium, 3 files, started before its dependency K landed.
    (10, 'medium', 'in-progress', START - timedelta(hours=20), {'files': _files(3)}, [11]),
    (11, 'medium', 'done', START - timedelta(days=2), {}, []),
    # L: pending, depends on M, which never landed: not ready at the end.
    (12, 'medium', 'pending', START - timedelta(hours=10), {'files': _files(2)}, [13]),
    # M: in progress with no landing and no dispatch, so in neither population.
    (13, 'medium', 'in-progress', SINCE, {}, []),
]

LANDINGS = [
    (3, START - timedelta(hours=5)),
    (11, START + timedelta(hours=4)),
]

EVENTS = [
    _dispatch(4, SINCE - timedelta(days=1), 1, 'high'),
    _dispatch(1, START, 9, 'high'),
    _dispatch(2, START, 2, 'medium'),
    _dispatch(4, START, 1, 'high'),
    {
        'timestamp': _iso(START), 'task_id': '5', 'event_type': EventType.lock_acquired,
        'data': {'modules': _files(1), 'priority': 'high', 'reason': 'plan_refinement'},
    },
    _dispatch(7, START, 1, 'low'),
    _dispatch(8, START, 1, 'low'),
    _dispatch(9, START, 1, 'low'),
    _dispatch(10, START, 3, 'medium'),
]


def _write_tasks_db(path: Path, *, tasks: list = TASKS, landings: list = LANDINGS) -> Path:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(TASK_STORE_DDL)
        for task_id, priority, status, created, metadata, deps in tasks:
            conn.execute(
                'INSERT INTO tasks (id, title, status, priority, metadata, updated_at, created_at)'
                ' VALUES (?, ?, ?, ?, ?, ?, ?)',
                (task_id, f'task {task_id}', status, priority,
                 metadata if isinstance(metadata, str) else json.dumps(metadata), _iso(UNTIL),
                 created if created is None or isinstance(created, str) else _iso(created)),
            )
            for dep in deps:
                conn.execute('INSERT INTO dependencies (task_id, depends_on) VALUES (?, ?)', (task_id, dep))
        for task_id, landed in landings:
            conn.execute(
                'INSERT INTO task_landings (task_id, commit_sha, landed_at) VALUES (?, ?, ?)',
                (task_id, f'sha{task_id}', _iso(landed)),
            )
        conn.commit()
    finally:
        conn.close()
    return path


@pytest.fixture
def stores(tmp_path: Path) -> tuple[Path, Path]:
    events = write_runs_db_fixture(tmp_path / 'runs.db', events=EVENTS)
    return events, _write_tasks_db(tmp_path / 'tasks.db')


def _run(stores: tuple[Path, Path], capsys: pytest.CaptureFixture[str], *extra: str) -> tuple[int, str]:
    events, tasks = stores
    code = start_wait_report.main([
        '--events-db', str(events), '--tasks-db', str(tasks), '--until', _iso(UNTIL), *extra,
    ])
    return code, capsys.readouterr().out


def _table(out: str, title: str) -> list[list[str]]:
    """The data rows of the table headed *title*, each split on whitespace."""
    lines = out.splitlines()
    start = lines.index(title)
    rows = []
    for line in lines[start + 2:]:
        if not line.strip():
            break
        rows.append(line.split())
    return rows


def test_the_printed_tables_and_counts(stores, capsys):
    code, out = _run(stores, capsys, '--since', _iso(SINCE))

    assert code == 0, out
    assert _table(out, 'By priority') == [
        ['high', '1', '48.0', '48.0', '48.0', '1', '30.0'],
        ['medium', '2', '0.0', '5.0', '5.0', '0', '-'],
    ]
    assert _table(out, 'By declared files') == [
        ['0-3', '2', '0.0', '5.0', '5.0', '0', '-'],
        ['8-15', '1', '48.0', '48.0', '48.0', '1', '30.0'],
    ]
    assert 'Excluded: deterministic 1, milestone 1, ready unknown 1' in out
    assert 'Started before its dependencies landed: 1' in out
    assert 'Starts with no task-store row: 0' in out
    assert 'Not ready at the end (an unfinished dependency never landed): 1' in out


def test_json_carries_the_same_figures(stores, capsys):
    code, out = _run(stores, capsys, '--since', _iso(SINCE), '--json')

    assert code == 0, out
    report = json.loads(out)
    assert report['since'] == _iso(SINCE)
    assert report['until'] == _iso(UNTIL)
    assert report['by_priority'] == [
        {'group': 'high', 'started': 1, 'median_hours': 48.0, 'p90_hours': 48.0, 'max_hours': 48.0,
         'waiting': 1, 'waiting_median_hours': 30.0},
        {'group': 'medium', 'started': 2, 'median_hours': 0.0, 'p90_hours': 5.0, 'max_hours': 5.0,
         'waiting': 0, 'waiting_median_hours': None},
    ]
    assert [row['group'] for row in report['by_files']] == ['0-3', '8-15']
    assert report['excluded'] == {'deterministic': 1, 'milestone': 1, 'ready_unknown': 1}
    assert report['started_before_dependencies_landed'] == 1
    assert report['starts_without_task_row'] == 0
    assert report['not_ready_at_end'] == 1


def test_priority_restricts_both_tables(stores, capsys):
    code, out = _run(stores, capsys, '--since', _iso(SINCE), '--priority', 'high')

    assert code == 0, out
    assert _table(out, 'By priority') == [['high', '1', '48.0', '48.0', '48.0', '1', '30.0']]
    assert _table(out, 'By declared files') == [['8-15', '1', '48.0', '48.0', '48.0', '1', '30.0']]


def test_days_with_until_is_the_matching_since(stores, capsys):
    _code, by_since = _run(stores, capsys, '--since', _iso(UNTIL - timedelta(days=14)), '--json')
    _code, by_days = _run(stores, capsys, '--days', '14', '--json')

    assert json.loads(by_days) == json.loads(by_since)


def test_a_missing_events_db_exits_non_zero_naming_it_and_creates_nothing(stores, tmp_path, capsys):
    _events, tasks = stores
    missing = tmp_path / 'absent' / 'runs.db'

    code = start_wait_report.main([
        '--events-db', str(missing), '--tasks-db', str(tasks), '--until', _iso(UNTIL), '--days', '14',
    ])

    assert code != 0
    assert str(missing) in capsys.readouterr().err
    assert not missing.exists()
    assert not missing.parent.exists()


@pytest.mark.defect('review:12593:3d8a97eac5df')
def test_a_task_first_started_after_the_window_counts_as_waiting(tmp_path, capsys):
    """A task ready inside the window whose first start falls after its end is
    still waiting at the end: its first start must be known to the report."""
    tasks_db = _write_tasks_db(
        tmp_path / 'tasks.db',
        tasks=[(21, 'high', 'in-progress', UNTIL - timedelta(hours=30), {'files': _files(9)}, [])],
        landings=[],
    )
    events_db = write_runs_db_fixture(
        tmp_path / 'runs.db', events=[_dispatch(21, UNTIL + timedelta(hours=5), 9, 'high')],
    )
    argv = [
        '--events-db', str(events_db), '--tasks-db', str(tasks_db),
        '--since', _iso(SINCE), '--until', _iso(UNTIL),
    ]

    code = start_wait_report.main([*argv, '--json'])
    out = capsys.readouterr().out

    assert code == 0, out
    report = json.loads(out)
    row = {'started': 0, 'median_hours': None, 'p90_hours': None, 'max_hours': None,
           'waiting': 1, 'waiting_median_hours': 30.0}
    assert report['by_priority'] == [{'group': 'high', **row}]
    assert report['by_files'] == [{'group': '8-15', **row}]
    assert report['starts_without_task_row'] == 0

    code = start_wait_report.main(argv)
    out = capsys.readouterr().out

    assert code == 0, out
    assert _table(out, 'By priority') == [['high', '0', '-', '-', '-', '1', '30.0']]


# --- the rules each fixture above leaves unexercised -------------------------------


def _report(tmp_path: Path, capsys, *, tasks: list, landings: Sequence = (), events: list) -> dict:
    """main()'s JSON report over a dedicated pair of stores for [SINCE, UNTIL)."""
    tasks_db = _write_tasks_db(tmp_path / 'tasks.db', tasks=tasks, landings=list(landings))
    events_db = write_runs_db_fixture(tmp_path / 'runs.db', events=events)
    code = start_wait_report.main([
        '--events-db', str(events_db), '--tasks-db', str(tasks_db),
        '--since', _iso(SINCE), '--until', _iso(UNTIL), '--json',
    ])
    out = capsys.readouterr().out
    assert code == 0, out
    return json.loads(out)


def _row(group: str, *, started=(0, None, None, None), waiting=(0, None)) -> dict:
    n, median, p90, high = started
    return {'group': group, 'started': n, 'median_hours': median, 'p90_hours': p90, 'max_hours': high,
            'waiting': waiting[0], 'waiting_median_hours': waiting[1]}


def test_a_start_with_an_unfinished_unlanded_dependency_has_wait_zero(tmp_path, capsys):
    """Rule (a): READY := first start when an unfinished dependency has no landing."""
    report = _report(tmp_path, capsys, tasks=[
        (30, 'medium', 'in-progress', START - timedelta(hours=10), {'files': _files(2)}, [31]),
        (31, 'medium', 'in-progress', START - timedelta(days=3), {}, []),
    ], events=[_dispatch(30, START, 2, 'medium')])

    assert report['by_priority'] == [_row('medium', started=(1, 0.0, 0.0, 0.0))]
    assert report['started_before_dependencies_landed'] == 1


@pytest.mark.parametrize('status', ['done', 'cancelled'])
def test_a_settled_dependency_with_no_landing_adds_no_constraint(tmp_path, capsys, status):
    """Rule (b): the wait runs from filing, and the start is not counted as early."""
    report = _report(tmp_path, capsys, tasks=[
        (32, 'medium', 'in-progress', START - timedelta(hours=6), {'files': _files(2)}, [33]),
        (33, 'medium', status, START - timedelta(days=3), {}, []),
        (34, 'medium', 'pending', UNTIL - timedelta(hours=4), {'files': _files(2)}, [33]),
    ], events=[_dispatch(32, START, 2, 'medium')])

    assert report['by_priority'] == [_row('medium', started=(1, 6.0, 6.0, 6.0), waiting=(1, 4.0))]
    assert report['started_before_dependencies_landed'] == 0
    assert report['not_ready_at_end'] == 0


def test_a_waiting_task_whose_dependency_landed_after_the_window_is_left_out(tmp_path, capsys):
    """Rule (c): ready at or after --until is in no table and no count."""
    report = _report(tmp_path, capsys, tasks=[
        (35, 'high', 'pending', START, {'files': _files(1)}, [36]),
        (36, 'high', 'done', START - timedelta(days=1), {}, []),
    ], landings=[(36, UNTIL + timedelta(hours=2))], events=[])

    assert report['by_priority'] == []
    assert report['by_files'] == []
    assert report['not_ready_at_end'] == 0
    assert report['excluded'] == {'deterministic': 0, 'milestone': 0, 'ready_unknown': 0}


def test_window_starts_with_no_task_row_are_counted(tmp_path, capsys):
    """Rule (d): only a first start inside the window counts."""
    report = _report(tmp_path, capsys, tasks=[], events=[
        _dispatch(98, SINCE - timedelta(hours=1), 1, 'high'),
        _dispatch(99, START, 1, 'high'),
        _dispatch(97, START, 1, 'high'),
        _dispatch(96, UNTIL, 1, 'high'),
    ])

    assert report['starts_without_task_row'] == 2
    assert report['by_priority'] == []


def test_priority_rows_order_known_tiers_then_other_tiers_then_unset(tmp_path, capsys):
    """Rule (e): PRIORITY_TIERS order, then unknown tiers by name, then 'unset' last."""
    tiers = [None, 'zeta', 'low', 'alpha', 'critical']
    tasks = [
        (40 + i, tier, 'in-progress', START - timedelta(hours=1), {'files': _files(1)}, [])
        for i, tier in enumerate(tiers)
    ]
    report = _report(tmp_path, capsys, tasks=tasks, events=[
        _dispatch(40 + i, START, 1, tier or 'medium') for i, tier in enumerate(tiers)
    ])

    assert [row['group'] for row in report['by_priority']] == ['critical', 'low', 'alpha', 'zeta', 'unset']


def test_a_missing_tasks_db_exits_non_zero_naming_it_and_creates_nothing(stores, tmp_path, capsys):
    """Rule (f), for the task store."""
    events, _tasks = stores
    missing = tmp_path / 'absent' / 'tasks.db'

    code = start_wait_report.main([
        '--events-db', str(events), '--tasks-db', str(missing), '--until', _iso(UNTIL), '--days', '14',
    ])

    assert code == 2
    assert str(missing) in capsys.readouterr().err
    assert not missing.exists()
    assert not missing.parent.exists()


def test_an_unreadable_tasks_db_exits_non_zero_naming_it(stores, tmp_path, capsys):
    events, _tasks = stores
    garbage = tmp_path / 'garbage.db'
    garbage.write_bytes(b'this is not a sqlite database' * 64)

    code = start_wait_report.main([
        '--events-db', str(events), '--tasks-db', str(garbage), '--until', _iso(UNTIL), '--days', '14',
    ])

    assert code == 2
    assert str(garbage) in capsys.readouterr().err


@pytest.mark.parametrize(('metadata', 'created'), [
    ('{not json', START),
    ('{}', 'not a timestamp'),
])
def test_an_undecodable_task_row_exits_non_zero_naming_the_store_and_task(tmp_path, capsys, metadata, created):
    tasks_db = _write_tasks_db(
        tmp_path / 'tasks.db', tasks=[(50, 'high', 'pending', created, metadata, [])], landings=[],
    )
    events_db = write_runs_db_fixture(tmp_path / 'runs.db', events=[])

    code = start_wait_report.main([
        '--events-db', str(events_db), '--tasks-db', str(tasks_db), '--until', _iso(UNTIL), '--days', '14',
    ])

    assert code == 2
    err = capsys.readouterr().err
    assert str(tasks_db) in err
    assert 'task 50' in err


def test_an_unparseable_landing_exits_non_zero_naming_the_task(tmp_path, capsys):
    tasks_db = _write_tasks_db(tmp_path / 'tasks.db', tasks=[], landings=[])
    conn = sqlite3.connect(tasks_db)
    conn.execute("INSERT INTO task_landings (task_id, commit_sha, landed_at) VALUES (51, 'sha51', 'yesterday')")
    conn.commit()
    conn.close()
    events_db = write_runs_db_fixture(tmp_path / 'runs.db', events=[])

    code = start_wait_report.main([
        '--events-db', str(events_db), '--tasks-db', str(tasks_db), '--until', _iso(UNTIL), '--days', '14',
    ])

    assert code == 2
    assert 'task 51' in capsys.readouterr().err
