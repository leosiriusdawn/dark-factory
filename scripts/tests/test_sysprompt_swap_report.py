"""Tests for scripts/sysprompt_swap_report.py (task 4944).

Stores are written through the production writer, CostStore.save_invocation,
so the fixture schema is the producer's real one.
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import sysprompt_swap_report as report
from shared.cost_store import CostStore
from shared.sysprompt_digest import sysprompt_sha

SHA_A = sysprompt_sha('charter A')
SHA_B = sysprompt_sha('charter B')
SINCE = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
UNTIL = datetime(2026, 12, 16, 11, 0, tzinfo=UTC)


def _row(completed_at: datetime, **overrides) -> dict:
    row = {
        'run_id': 'run-1',
        'task_id': '42',
        'project_id': 'dark_factory',
        'account_name': 'acct',
        'model': 'opus',
        'role': 'architect',
        'cost_usd': 0.0,
        'input_tokens': None,
        'output_tokens': None,
        'cache_read_tokens': None,
        'cache_create_tokens': None,
        'duration_ms': 0,
        'capped': False,
        'started_at': (completed_at - timedelta(seconds=1)).isoformat(),
        'completed_at': completed_at.isoformat(),
        'resumed': False,
        'session_id': 'sess-1',
        'sysprompt_sha': SHA_A,
    }
    row.update(overrides)
    return row


def _store(path: Path, rows: list[dict]) -> Path:
    async def write() -> None:
        async with CostStore(path) as store:
            for row in rows:
                await store.save_invocation(**row)

    asyncio.run(write())
    return path


@pytest.fixture
def kept_and_swapped(tmp_path) -> Path:
    """Session sess-kept resumes with its charter; sess-swap resumes with another."""
    t = SINCE + timedelta(minutes=1)
    return _store(
        tmp_path / 'runs.db',
        [
            _row(t, session_id='sess-kept'),
            _row(t, session_id='sess-swap'),
            _row(t + timedelta(minutes=1), session_id='sess-kept', resumed=True),
            _row(
                t + timedelta(minutes=2),
                session_id='sess-swap',
                resumed=True,
                sysprompt_sha=SHA_B,
            ),
        ],
    )


def _window_args() -> list[str]:
    return ['--since', SINCE.isoformat(), '--until', UNTIL.isoformat()]


def test_report_counts_per_role_and_lists_swaps(kept_and_swapped, capsys):
    status = report.main(['--db', str(kept_and_swapped), *_window_args()])
    out = capsys.readouterr().out

    assert status == report.EXIT_REPORT
    (architect,) = [
        line for line in out.splitlines() if line.lstrip().startswith('architect')
    ]
    assert 'kept=1' in architect
    assert 'swapped=1' in architect
    assert 'verified=2/2' in architect
    swapped_section = out.split('SWAPPED', 1)[1]
    assert 'sess-kept' not in swapped_section
    (listing,) = [line for line in swapped_section.splitlines() if 'sess-swap' in line]
    assert 'id=4' in listing.split()
    assert SHA_A[:12] in listing
    assert SHA_B[:12] in listing


def test_header_names_the_resolved_window(kept_and_swapped, capsys):
    status = report.main(
        [
            '--db',
            str(kept_and_swapped),
            '--since',
            # SINCE at +02:00: the header names the UTC bound actually queried.
            '2026-12-16T12:00:00+02:00',
            '--until',
            UNTIL.isoformat(),
        ]
    )
    header = capsys.readouterr().out.split('SWAPPED', 1)[0]

    assert status == report.EXIT_REPORT
    assert SINCE.isoformat() in header
    assert UNTIL.isoformat() in header
    assert str(kept_and_swapped) in header


def test_pre_3986_store_is_refused_not_reported(tmp_path, capsys):
    db = tmp_path / 'runs.db'
    conn = sqlite3.connect(db)
    conn.execute(
        'CREATE TABLE invocations (id INTEGER PRIMARY KEY, role TEXT, '
        'task_id TEXT, completed_at TEXT)'
    )
    conn.commit()
    conn.close()

    status = report.main(['--db', str(db), *_window_args()])
    captured = capsys.readouterr()

    assert status == report.EXIT_UNSTAMPED_STORE
    for column in ('resumed', 'session_id', 'sysprompt_sha'):
        assert column in captured.err
    assert 'kept=' not in captured.out
    assert 'verified=' not in captured.out


def test_absent_store_is_unreadable(tmp_path, capsys):
    db = tmp_path / 'nope' / 'runs.db'

    status = report.main(['--db', str(db), *_window_args()])
    captured = capsys.readouterr()

    assert status == report.EXIT_UNREADABLE_STORE
    assert str(db) in captured.err
    assert 'kept=' not in captured.out


@pytest.mark.parametrize('flag', ['--since', '--until'])
def test_timezone_less_bound_is_a_usage_error(tmp_path, flag):
    with pytest.raises(SystemExit) as excinfo:
        report.main(['--db', str(tmp_path / 'runs.db'), flag, '2026-12-16T10:00:00'])
    assert excinfo.value.code == 2


def test_exit_codes_are_distinct():
    codes = {
        report.EXIT_REPORT,
        report.EXIT_UNSTAMPED_STORE,
        report.EXIT_UNREADABLE_STORE,
    }
    assert len(codes) == 3
    assert report.EXIT_REPORT == 0
