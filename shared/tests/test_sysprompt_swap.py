"""Tests for shared/src/shared/sysprompt_swap.py (task 4944).

A resumed dispatch is compared with its session's FIRST recorded dispatch by
the sysprompt_sha stamps on ``invocations`` rows.
"""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared.cost_store import CostStore
from shared.sysprompt_digest import sysprompt_sha
from shared.sysprompt_swap import (
    CharterVerdict,
    NoInvocationsTable,
    SessionDispatch,
    UnstampedStore,
    check_resumes,
    read_resume_checks,
)
from shared.tasks_db_readonly import connect_readonly

SHA_A = sysprompt_sha('charter A')
SHA_B = sysprompt_sha('charter B')


def _dispatch(
    row_id: int,
    *,
    session_id: str | None = 'sess-1',
    resumed: bool = False,
    sha: str | None = SHA_A,
    role: str = 'architect',
    task_id: str | None = '42',
) -> SessionDispatch:
    return SessionDispatch(
        row_id=row_id,
        role=role,
        task_id=task_id,
        session_id=session_id,
        resumed=resumed,
        sysprompt_sha=sha,
        completed_at=f'2026-12-16T10:00:{row_id:02d}+00:00',
    )


def _verdicts(checks) -> list[tuple[int, CharterVerdict, str | None]]:
    return [(c.dispatch.row_id, c.verdict, c.expected_sha) for c in checks]


class TestCheckResumes:
    def test_resume_with_same_stamp_is_kept(self):
        checks = check_resumes(
            [_dispatch(1), _dispatch(2, resumed=True, sha=SHA_A)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.KEPT, SHA_A)]

    def test_resume_with_different_stamp_is_swapped(self):
        checks = check_resumes(
            [_dispatch(1), _dispatch(2, resumed=True, sha=SHA_B)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.SWAPPED, SHA_A)]

    def test_every_resume_compares_with_first_dispatch_not_previous(self):
        # Passed out of row_id order: ordering must be by row_id.
        checks = check_resumes(
            [
                _dispatch(3, resumed=True, sha=SHA_B),
                _dispatch(2, resumed=True, sha=SHA_B),
                _dispatch(1, sha=SHA_A),
            ]
        )
        assert _verdicts(checks) == [
            (2, CharterVerdict.SWAPPED, SHA_A),
            (3, CharterVerdict.SWAPPED, SHA_A),
        ]

    def test_resume_that_is_its_sessions_first_row_has_no_prior_dispatch(self):
        checks = check_resumes(
            [
                _dispatch(5, resumed=True, sha=SHA_A),
                _dispatch(9, resumed=True, sha=SHA_A),
            ]
        )
        assert _verdicts(checks) == [
            (5, CharterVerdict.NO_PRIOR_DISPATCH, None),
            (9, CharterVerdict.KEPT, SHA_A),
        ]

    def test_unstamped_first_row_is_unstamped(self):
        checks = check_resumes(
            [_dispatch(1, sha=None), _dispatch(2, resumed=True, sha=SHA_A)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.UNSTAMPED, None)]

    def test_unstamped_resume_is_unstamped(self):
        checks = check_resumes(
            [_dispatch(1, sha=SHA_A), _dispatch(2, resumed=True, sha=None)]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.UNSTAMPED, SHA_A)]

    def test_resume_without_session_id(self):
        checks = check_resumes(
            [_dispatch(1, session_id=None, resumed=True, sha=SHA_A)]
        )
        assert _verdicts(checks) == [(1, CharterVerdict.NO_SESSION_ID, None)]

    def test_fresh_rows_yield_no_check(self):
        assert check_resumes([_dispatch(1), _dispatch(2), _dispatch(3)]) == []

    def test_sessions_never_cross_pair(self):
        checks = check_resumes(
            [
                _dispatch(1, session_id='sess-X', sha=SHA_A),
                _dispatch(2, session_id='sess-Y', resumed=True, sha=SHA_A),
            ]
        )
        assert _verdicts(checks) == [(2, CharterVerdict.NO_PRIOR_DISPATCH, None)]

    def test_check_carries_the_dispatch(self):
        resumed = _dispatch(2, resumed=True, sha=SHA_B, role='reviewer')
        (check,) = check_resumes([_dispatch(1), resumed])
        assert check.dispatch == resumed


class TestCharterVerdict:
    def test_verified_is_true_for_exactly_kept_and_swapped(self):
        verified = {v for v in CharterVerdict if v.verified}
        assert verified == {CharterVerdict.KEPT, CharterVerdict.SWAPPED}

    def test_values(self):
        assert [v.value for v in CharterVerdict] == [
            'kept',
            'swapped',
            'no_prior_dispatch',
            'unstamped',
            'no_session_id',
        ]


# -- read_resume_checks over real stores (step-3) -----------------------------

SINCE = datetime(2026, 12, 16, 10, 0, tzinfo=UTC)
UNTIL = datetime(2026, 12, 16, 11, 0, tzinfo=UTC)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat()


async def _write(store: CostStore, **row) -> None:
    completed_at = row.pop('completed_at')
    fields = {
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
        'started_at': _iso(completed_at - timedelta(seconds=1)),
        'completed_at': _iso(completed_at),
        'resumed': False,
        'session_id': 'sess-1',
        'sysprompt_sha': SHA_A,
    }
    fields.update(row)
    await store.save_invocation(**fields)


async def _store(path: Path, rows: list[dict]) -> Path:
    async with CostStore(path) as store:
        for row in rows:
            await _write(store, **row)
    return path


def _read(path: Path, **window):
    conn = connect_readonly(path)
    try:
        return read_resume_checks(conn, **window)
    finally:
        conn.close()


class TestReadResumeChecks:
    async def test_out_of_window_first_row_serves_as_expectation(self, tmp_path):
        db = await _store(
            tmp_path / 'runs.db',
            [
                {'completed_at': SINCE - timedelta(hours=2)},
                {
                    'completed_at': SINCE + timedelta(minutes=5),
                    'resumed': True,
                    'sysprompt_sha': SHA_B,
                },
            ],
        )
        checks = _read(db, since=SINCE, until=UNTIL)
        assert [(c.dispatch.row_id, c.verdict, c.expected_sha) for c in checks] == [
            (2, CharterVerdict.SWAPPED, SHA_A)
        ]

    async def test_window_is_half_open(self, tmp_path):
        db = await _store(
            tmp_path / 'runs.db',
            [
                {'completed_at': SINCE - timedelta(hours=2)},
                {
                    'completed_at': SINCE - timedelta(microseconds=1),
                    'resumed': True,
                },
                {'completed_at': SINCE, 'resumed': True},
                {'completed_at': UNTIL, 'resumed': True},
            ],
        )
        checks = _read(db, since=SINCE, until=UNTIL)
        assert [(c.dispatch.row_id, c.verdict) for c in checks] == [
            (3, CharterVerdict.KEPT)
        ]

    async def test_no_upper_bound_when_until_is_none(self, tmp_path):
        db = await _store(
            tmp_path / 'runs.db',
            [
                {'completed_at': SINCE},
                {'completed_at': UNTIL + timedelta(days=30), 'resumed': True},
            ],
        )
        checks = _read(db, since=SINCE)
        assert [(c.dispatch.row_id, c.verdict) for c in checks] == [
            (2, CharterVerdict.KEPT)
        ]

    async def test_empty_session_id_reads_no_session_id(self, tmp_path):
        db = await _store(
            tmp_path / 'runs.db',
            [
                {
                    'completed_at': SINCE + timedelta(minutes=1),
                    'resumed': True,
                    'session_id': '',
                },
                # Outside the half-open window on either side: the
                # sessionless scan's own window clause must exclude them.
                {
                    'completed_at': SINCE - timedelta(microseconds=1),
                    'resumed': True,
                    'session_id': '',
                },
                {'completed_at': UNTIL, 'resumed': True, 'session_id': ''},
            ],
        )
        checks = _read(db, since=SINCE, until=UNTIL)
        assert [(c.dispatch.row_id, c.verdict, c.dispatch.session_id) for c in checks] == [
            (1, CharterVerdict.NO_SESSION_ID, None)
        ]

    async def test_check_carries_row_id_role_and_task(self, tmp_path):
        db = await _store(
            tmp_path / 'runs.db',
            [
                {'completed_at': SINCE, 'role': 'reviewer', 'task_id': '7'},
                {'completed_at': SINCE, 'role': 'architect', 'task_id': '8',
                 'session_id': 'other'},
                {
                    'completed_at': SINCE + timedelta(minutes=1),
                    'resumed': True,
                    'role': 'reviewer',
                    'task_id': '7',
                },
            ],
        )
        (check,) = _read(db, since=SINCE, until=UNTIL)
        assert check.dispatch.row_id == 3
        assert check.dispatch.role == 'reviewer'
        assert check.dispatch.task_id == '7'
        assert check.dispatch.session_id == 'sess-1'
        assert check.dispatch.resumed is True

    @pytest.mark.parametrize(
        'window',
        [
            {'since': datetime(2026, 12, 16, 10, 0)},
            {'since': SINCE, 'until': datetime(2026, 12, 16, 11, 0)},
        ],
    )
    async def test_naive_datetime_raises(self, tmp_path, window):
        db = await _store(tmp_path / 'runs.db', [{'completed_at': SINCE}])
        with pytest.raises(ValueError, match='since' if len(window) == 1 else 'until'):
            _read(db, **window)

    def test_pre_3986_store_raises_unstamped_store(self, tmp_path):
        db = tmp_path / 'runs.db'
        conn = sqlite3.connect(db)
        conn.execute(
            'CREATE TABLE invocations (id INTEGER PRIMARY KEY, role TEXT, '
            'task_id TEXT, completed_at TEXT)'
        )
        conn.commit()
        conn.close()
        with pytest.raises(UnstampedStore) as excinfo:
            _read(db, since=SINCE)
        assert set(excinfo.value.missing_columns) == {
            'resumed',
            'session_id',
            'sysprompt_sha',
        }
        assert len(excinfo.value.missing_columns) == 3

    def test_store_without_invocations_table_is_not_unstamped(self, tmp_path):
        db = tmp_path / 'tasks.db'
        conn = sqlite3.connect(db)
        conn.execute('CREATE TABLE tasks (id INTEGER PRIMARY KEY)')
        conn.commit()
        conn.close()
        with pytest.raises(NoInvocationsTable, match='invocations'):
            _read(db, since=SINCE)

    async def test_every_attempt_is_a_dispatch(self, tmp_path):
        db = await _store(
            tmp_path / 'runs.db',
            [
                {
                    'completed_at': SINCE + timedelta(minutes=1),
                    'invocation_id': 'inv-1',
                    'attempt': 1,
                    'returned': False,
                },
                {
                    'completed_at': SINCE + timedelta(minutes=2),
                    'resumed': True,
                    'sysprompt_sha': SHA_B,
                    'invocation_id': 'inv-1',
                    'attempt': 2,
                    'returned': True,
                },
                {
                    'completed_at': SINCE + timedelta(minutes=3),
                    'resumed': True,
                    'sysprompt_sha': SHA_A,
                    'invocation_id': 'inv-1',
                    'attempt': 3,
                    'returned': False,
                },
            ],
        )
        checks = _read(db, since=SINCE, until=UNTIL)
        assert [(c.dispatch.row_id, c.verdict, c.expected_sha) for c in checks] == [
            (2, CharterVerdict.SWAPPED, SHA_A),
            (3, CharterVerdict.KEPT, SHA_A),
        ]
