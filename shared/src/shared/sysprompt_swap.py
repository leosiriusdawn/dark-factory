"""Detect a resumed dispatch that sent different system-prompt bytes than its
session's first recorded dispatch (task 4944).

It compares the ``sysprompt_sha`` stamps on ``invocations`` rows; the stamp is
``shared/src/shared/sysprompt_digest.py::sysprompt_sha``.
"""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

STAMP_COLUMNS = ('resumed', 'session_id', 'sysprompt_sha')
"""The task-3986 ``invocations`` columns the detector reads."""


class CharterVerdict(StrEnum):
    """What comparing one resumed dispatch with its session's origin concluded."""

    KEPT = 'kept'
    SWAPPED = 'swapped'
    NO_PRIOR_DISPATCH = 'no_prior_dispatch'
    UNSTAMPED = 'unstamped'
    NO_SESSION_ID = 'no_session_id'

    @property
    def verified(self) -> bool:
        """True when the comparison could be made, whatever it found."""
        return self in (CharterVerdict.KEPT, CharterVerdict.SWAPPED)


@dataclass(frozen=True)
class SessionDispatch:
    """One ``invocations`` row: one CLI process that received system-prompt bytes.

    ``row_id`` is the ``invocations.id`` primary key, not the
    ``invocations.invocation_id`` column that links one call's attempts.
    """

    row_id: int
    role: str
    task_id: str | None
    session_id: str | None
    resumed: bool
    sysprompt_sha: str | None
    completed_at: str


@dataclass(frozen=True)
class ResumeCheck:
    """A resumed dispatch, the stamp it was expected to carry, and the verdict."""

    dispatch: SessionDispatch
    expected_sha: str | None
    verdict: CharterVerdict


def check_resumes(dispatches: Iterable[SessionDispatch]) -> list[ResumeCheck]:
    """Classify every resumed dispatch against its session's first dispatch.

    A session's first dispatch is its lowest ``row_id`` (insertion order).
    Returns the checks in ``row_id`` order; fresh dispatches yield none.
    """
    sessions: dict[str, list[SessionDispatch]] = defaultdict(list)
    checks: list[ResumeCheck] = []
    for dispatch in dispatches:
        if dispatch.session_id is not None:
            sessions[dispatch.session_id].append(dispatch)
        elif dispatch.resumed:
            checks.append(
                ResumeCheck(dispatch, None, CharterVerdict.NO_SESSION_ID)
            )
    for rows in sessions.values():
        checks.extend(_check_session(rows))
    return sorted(checks, key=lambda check: check.dispatch.row_id)


def _check_session(rows: list[SessionDispatch]) -> list[ResumeCheck]:
    first, *later = sorted(rows, key=lambda row: row.row_id)
    checks = []
    if first.resumed:
        checks.append(ResumeCheck(first, None, CharterVerdict.NO_PRIOR_DISPATCH))
    for row in later:
        if row.resumed:
            verdict = _compare(first.sysprompt_sha, row.sysprompt_sha)
            checks.append(ResumeCheck(row, first.sysprompt_sha, verdict))
    return checks


def _compare(expected: str | None, sent: str | None) -> CharterVerdict:
    if expected is None or sent is None:
        return CharterVerdict.UNSTAMPED
    return CharterVerdict.KEPT if expected == sent else CharterVerdict.SWAPPED


class UnstampedStore(Exception):
    """The ``invocations`` table predates task 3986's stamp columns."""

    def __init__(self, missing_columns: tuple[str, ...]) -> None:
        self.missing_columns = missing_columns
        super().__init__(
            f'invocations lacks {", ".join(missing_columns)}: the store predates '
            "task 3986's sysprompt_sha stamp, so no resume is verifiable yet. "
            'The columns appear once a CostStore writer next opens the store.'
        )


class NoInvocationsTable(Exception):
    """The store has no ``invocations`` table, so it is not a runs.db.

    Distinct from :class:`UnstampedStore`: no CostStore migration will ever
    add the stamp columns to a store that is the wrong file.
    """

    def __init__(self) -> None:
        super().__init__(
            'no invocations table: this is not a runs.db (a tasks.db, or '
            "another tool's database?), so no migration will make it readable "
            'here. Point --db at the runs.db a CostStore writes.'
        )


_COLUMNS = (
    'id AS row_id, role, task_id, session_id, resumed, sysprompt_sha, completed_at'
)


def read_resume_checks(
    conn: sqlite3.Connection,
    *,
    since: datetime,
    until: datetime | None = None,
) -> list[ResumeCheck]:
    """Check every resumed dispatch that completed in ``[since, until)``.

    A session's earlier rows outside the window still serve as its origin.
    Every row is a dispatch, whatever its ``returned`` flag: a discarded
    attempt was still a process that received system-prompt bytes.
    Raises :class:`NoInvocationsTable` when the store has no ``invocations``
    table, :class:`UnstampedStore` when the stamp columns are absent, and
    ValueError for a naive datetime.
    """
    bounds = _window_bounds(since=since, until=until)
    _require_stamp_columns(conn)
    window_sql, window_params = _window_clause(*bounds)
    rows = _session_rows(conn, window_sql, window_params)
    rows += _sessionless_rows(conn, window_sql, window_params)
    in_window = {dispatch.row_id for dispatch, flag in rows if flag}
    checks = check_resumes(dispatch for dispatch, _ in rows)
    return [check for check in checks if check.dispatch.row_id in in_window]


def _window_bounds(
    *, since: datetime, until: datetime | None
) -> tuple[str, str | None]:
    """The canonical UTC isoformat bounds; naive datetimes are refused."""
    for name, moment in (('since', since), ('until', until)):
        if moment is not None and moment.utcoffset() is None:
            raise ValueError(f'{name} must be timezone-aware, got {moment!r}')
    end = None if until is None else until.astimezone(UTC).isoformat()
    return since.astimezone(UTC).isoformat(), end


def _window_clause(start: str, end: str | None) -> tuple[str, list[str]]:
    if end is None:
        return 'completed_at >= ?', [start]
    return 'completed_at >= ? AND completed_at < ?', [start, end]


def _require_stamp_columns(conn: sqlite3.Connection) -> None:
    present = {row[1] for row in conn.execute('PRAGMA table_info(invocations)')}
    if not present:
        raise NoInvocationsTable()
    missing = tuple(column for column in STAMP_COLUMNS if column not in present)
    if missing:
        raise UnstampedStore(missing)


def _session_rows(
    conn: sqlite3.Connection, window_sql: str, params: list[str]
) -> list[tuple[SessionDispatch, bool]]:
    """Every row of every session with a resumed row completed in the window."""
    sql = (
        f'SELECT {_COLUMNS}, ({window_sql}) AS in_window FROM invocations '
        'WHERE session_id IN (SELECT session_id FROM invocations '
        f'WHERE resumed = 1 AND session_id IS NOT NULL AND {window_sql})'
    )
    return _dispatches(conn.execute(sql, [*params, *params]))


def _sessionless_rows(
    conn: sqlite3.Connection, window_sql: str, params: list[str]
) -> list[tuple[SessionDispatch, bool]]:
    """Resumed rows completed in the window that recorded no session id."""
    sql = (
        f'SELECT {_COLUMNS}, 1 AS in_window FROM invocations '
        f'WHERE resumed = 1 AND session_id IS NULL AND {window_sql}'
    )
    return _dispatches(conn.execute(sql, params))


def _dispatches(cursor: sqlite3.Cursor) -> list[tuple[SessionDispatch, bool]]:
    return [
        (
            SessionDispatch(
                row_id=row_id,
                role=role,
                task_id=task_id,
                session_id=session_id,
                resumed=bool(resumed),
                sysprompt_sha=sha,
                completed_at=completed_at,
            ),
            bool(in_window),
        )
        for row_id, role, task_id, session_id, resumed, sha, completed_at, in_window
        in cursor
    ]
