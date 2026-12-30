"""Durable per-test outcomes of verify legs.

One sqlite file per project, at ``shared.project_layout.verify_outcomes_db``,
holds what every recorded verify leg ran: one row per verify run, daily
per-test aggregates, per-file aggregates per run, and one row per failing or
erroring execution. Its tables, keys and the queries a reader runs are in
OPERATIONS.md, "The per-test outcome store".

Two contracts, as in orchestrator/src/orchestrator/flake_ledger.py:

1. Writes go only through :func:`record_leg` and :func:`record_worktree_session`.
2. No public entry point raises. A store failure logs a warning naming the db
   and answers ``False`` or ``None``, so recording can never fail a verify.
"""

from __future__ import annotations

import json
import logging
import math
import sqlite3
import uuid
from collections import defaultdict
from collections.abc import Callable, Iterable, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from enum import StrEnum
from pathlib import Path
from typing import TypeVar

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

__all__ = [
    'LOCAL_RUNNER',
    'NON_PASSING_OUTCOMES',
    'FileLastRun',
    'FileRunTotals',
    'NodeExecution',
    'NodeTotals',
    'NonPassingExecution',
    'Outcome',
    'RunIdentity',
    'RunStamp',
    'Stage',
    'WorktreeSession',
    'WorktreeSessionRecord',
    'failing_node_ids',
    'file_last_runs',
    'file_run_totals',
    'new_run_key',
    'node_totals',
    'non_passing',
    'record_leg',
    'record_worktree_session',
    'run_identity',
    'worktree_sessions',
]

logger = logging.getLogger(__name__)

_T = TypeVar('_T')

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS verify_run (
    id              INTEGER PRIMARY KEY,
    run_key         TEXT    NOT NULL UNIQUE,
    stage           TEXT    NOT NULL,
    runner          TEXT    NOT NULL,
    task_id         TEXT,
    attempt         INTEGER NOT NULL,
    sha             TEXT,
    base_sha        TEXT,
    chain_task_ids  TEXT,   -- JSON array of task ids, NULL when unknown or not a merge
    recorded_at     TEXT    NOT NULL,
    dispatch_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_verify_run_recorded_at ON verify_run(recorded_at);

CREATE TABLE IF NOT EXISTS test_file (
    id    INTEGER PRIMARY KEY,
    path  TEXT    NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS test_node (
    id        INTEGER PRIMARY KEY,
    node_id   TEXT    NOT NULL UNIQUE,
    file      INTEGER NOT NULL REFERENCES test_file(id),
    function  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS test_day (
    test        INTEGER NOT NULL REFERENCES test_node(id),
    day         TEXT    NOT NULL,
    stage       TEXT    NOT NULL,
    runner      TEXT    NOT NULL,
    leg         TEXT    NOT NULL,
    executions  INTEGER NOT NULL,
    failures    INTEGER NOT NULL,
    errors      INTEGER NOT NULL,
    skips       INTEGER NOT NULL,
    seconds     REAL    NOT NULL,
    PRIMARY KEY (test, day, stage, runner, leg)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS test_file_run (
    file        INTEGER NOT NULL REFERENCES test_file(id),
    run         INTEGER NOT NULL REFERENCES verify_run(id),
    leg         TEXT    NOT NULL,
    executions  INTEGER NOT NULL,
    failures    INTEGER NOT NULL,
    errors      INTEGER NOT NULL,
    skips       INTEGER NOT NULL,
    seconds     REAL    NOT NULL,
    PRIMARY KEY (file, run, leg)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_test_file_run_run ON test_file_run(run);

CREATE TABLE IF NOT EXISTS test_non_passing (
    id           INTEGER PRIMARY KEY,
    run          INTEGER NOT NULL REFERENCES verify_run(id),
    test         INTEGER NOT NULL REFERENCES test_node(id),
    leg          TEXT    NOT NULL,
    segment      TEXT,
    outcome      TEXT    NOT NULL CHECK (outcome IN ('fail', 'error')),
    exc_type     TEXT,
    message      TEXT,
    recorded_at  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_test_non_passing_recorded_at ON test_non_passing(recorded_at);
CREATE INDEX IF NOT EXISTS idx_test_non_passing_test ON test_non_passing(test);
CREATE INDEX IF NOT EXISTS idx_test_non_passing_run ON test_non_passing(run);

CREATE TABLE IF NOT EXISTS worktree_session (
    run               INTEGER PRIMARY KEY REFERENCES verify_run(id),
    agent_session_id  TEXT,
    agent_role        TEXT    NOT NULL,
    args              TEXT    NOT NULL,   -- JSON array
    invocation_dir    TEXT    NOT NULL,
    rootdir           TEXT    NOT NULL,
    dirty_files       TEXT,               -- JSON array, NULL when unknown
    exit_status       INTEGER
);
"""

_ID_LOOKUP_CHUNK = 500

#: The runner name of a verify run in the recording process.
LOCAL_RUNNER = 'local'


class Stage(StrEnum):
    TASK = 'task'
    MERGE = 'merge'
    WORKTREE = 'worktree'


class Outcome(StrEnum):
    PASS = 'pass'
    FAIL = 'fail'
    ERROR = 'error'
    SKIP = 'skip'


NON_PASSING_OUTCOMES = frozenset({Outcome.FAIL, Outcome.ERROR})


def new_run_key() -> str:
    return uuid.uuid4().hex


@dataclass(frozen=True)
class RunIdentity:
    run_key: str
    stage: Stage
    runner: str
    task_id: str | None
    attempt: int
    sha: str | None
    base_sha: str | None
    chain_task_ids: tuple[str, ...] | None
    #: Why the run ran on its runner, in its dispatcher's own vocabulary.
    dispatch_reason: str | None = None

    def __post_init__(self) -> None:
        if not self.run_key:
            raise ValueError(f'a verify run needs a run_key, got {self.run_key!r}')
        if self.dispatch_reason is not None:
            if not self.dispatch_reason:
                raise ValueError(
                    f'run {self.run_key}: a dispatch reason is a non-empty string or None, '
                    f'got {self.dispatch_reason!r}'
                )
            object.__setattr__(self, 'dispatch_reason', str.__str__(self.dispatch_reason))
        object.__setattr__(self, 'stage', Stage(self.stage))
        if self.attempt < 0:
            raise ValueError(f'run {self.run_key}: attempt must be non-negative, got {self.attempt!r}')
        if self.chain_task_ids is not None:
            object.__setattr__(self, 'chain_task_ids', tuple(self.chain_task_ids))
            if self.stage is Stage.TASK:
                raise ValueError(
                    f'run {self.run_key}: a task-stage run has no merge chain, '
                    f'got chain_task_ids={self.chain_task_ids!r}'
                )
        if self.stage is Stage.MERGE and self.base_sha is not None:
            raise ValueError(
                f'run {self.run_key}: a merge-stage run has no base sha, got base_sha={self.base_sha!r}'
            )
        if self.stage is Stage.WORKTREE:
            self._require_no_dispatcher()

    def _require_no_dispatcher(self) -> None:
        dispatcher_fields = {
            'chain_task_ids': self.chain_task_ids,
            'base_sha': self.base_sha,
            'dispatch_reason': self.dispatch_reason,
        }
        for name, value in dispatcher_fields.items():
            if value is not None:
                raise ValueError(f'run {self.run_key}: a worktree-stage run has no {name}, got {name}={value!r}')
        if self.attempt != 0:
            raise ValueError(f'run {self.run_key}: a worktree-stage run has attempt 0, got attempt={self.attempt!r}')


@dataclass(frozen=True)
class NodeExecution:
    node_id: str
    outcome: Outcome
    seconds: float
    exc_type: str | None = None
    message: str | None = None

    def __post_init__(self) -> None:
        if not self.node_id:
            raise ValueError(f'an execution needs a node_id, got {self.node_id!r}')
        object.__setattr__(self, 'outcome', Outcome(self.outcome))
        if not math.isfinite(self.seconds) or self.seconds < 0:
            raise ValueError(f'{self.node_id}: seconds must be finite and non-negative, got {self.seconds!r}')
        if self.outcome not in NON_PASSING_OUTCOMES and (self.exc_type is not None or self.message is not None):
            raise ValueError(
                f'{self.node_id}: a {self.outcome} carries no failure summary, '
                f'got exc_type={self.exc_type!r}, message={self.message!r}'
            )

    @property
    def file(self) -> str:
        return self.node_id.partition('::')[0]

    @property
    def function(self) -> str:
        file, separator, rest = self.node_id.partition('::')
        return file + separator + rest.partition('[')[0]


@dataclass(frozen=True)
class WorktreeSession:
    """What an agent's own pytest session in its task worktree was: who ran it, how, and on what tree."""

    agent_session_id: str | None
    agent_role: str
    args: tuple[str, ...]
    invocation_dir: str
    rootdir: str
    #: Tracked files differing from HEAD at session start; ``None`` when git could not say.
    dirty_files: tuple[str, ...] | None
    #: pytest's exit status; ``None`` when the session never finished.
    exit_status: int | None

    def __post_init__(self) -> None:
        if not self.agent_role:
            raise ValueError(f'a worktree session needs an agent_role, got {self.agent_role!r}')
        object.__setattr__(self, 'args', tuple(self.args))
        if self.dirty_files is not None:
            object.__setattr__(self, 'dirty_files', tuple(self.dirty_files))


@dataclass(frozen=True)
class WorktreeSessionRecord:
    run_key: str
    task_id: str | None
    sha: str | None
    recorded_at: datetime
    session: WorktreeSession


@dataclass(frozen=True)
class NodeTotals:
    stage: Stage
    runner: str
    leg: str
    executions: int
    failures: int
    errors: int
    skips: int
    seconds: float


@dataclass(frozen=True)
class RunStamp:
    run_key: str
    sha: str | None
    recorded_at: datetime


@dataclass(frozen=True)
class FileLastRun:
    stage: Stage
    last: RunStamp
    last_green: RunStamp | None


@dataclass(frozen=True)
class FileRunTotals:
    file: str
    stage: Stage
    runner: str
    runs: int
    executions: int
    seconds: float


@dataclass(frozen=True)
class NonPassingExecution:
    run_key: str
    task_id: str | None
    attempt: int
    leg: str
    segment: str | None
    stage: Stage
    runner: str
    sha: str | None
    base_sha: str | None
    chain_task_ids: tuple[str, ...] | None
    dispatch_reason: str | None
    node_id: str
    outcome: Outcome
    exc_type: str | None
    message: str | None
    recorded_at: datetime


@dataclass(frozen=True)
class _Tally:
    executions: int
    failures: int
    errors: int
    skips: int
    seconds: float

    @classmethod
    def of(cls, executions: Sequence[NodeExecution]) -> _Tally:
        return cls(
            executions=len(executions),
            failures=sum(e.outcome is Outcome.FAIL for e in executions),
            errors=sum(e.outcome is Outcome.ERROR for e in executions),
            skips=sum(e.outcome is Outcome.SKIP for e in executions),
            seconds=math.fsum(e.seconds for e in executions),
        )

    def counters(self) -> tuple[int, int, int, int, float]:
        return (self.executions, self.failures, self.errors, self.skips, self.seconds)


_ADD_COUNTERS = """
    executions = executions + excluded.executions,
    failures = failures + excluded.failures,
    errors = errors + excluded.errors,
    skips = skips + excluded.skips,
    seconds = seconds + excluded.seconds
"""


def record_leg(
    db_path: Path,
    run: RunIdentity,
    *,
    leg: str,
    segment: str | None,
    executions: Iterable[NodeExecution],
    recorded_at: datetime,
) -> bool:
    """Add one leg's (or one segment's) executions to *run*'s rows; ``False`` when nothing was written.

    A run key names one identity: a leg offered under a known key with a
    different identity is refused.
    """
    try:
        recorded = list(executions)
        _require_types('record_leg', run, recorded)
        if run.stage is Stage.WORKTREE:
            raise ValueError(f'run {run.run_key}: a worktree-stage run is written only with its session')
        moment = _utc(recorded_at)
        with closing(_open(db_path)) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            run_id = _upsert_run(conn, run, _stamp(moment))
            _write_leg(conn, run, run_id, leg, segment, recorded, moment)
        return True
    except Exception:
        logger.warning(
            'verify_outcome_store: recording leg %r of run %s into %s failed',
            leg, getattr(run, 'run_key', run), db_path, exc_info=True,
        )
        return False


def record_worktree_session(
    db_path: Path,
    run: RunIdentity,
    session: WorktreeSession,
    *,
    leg: str,
    executions: Iterable[NodeExecution],
    recorded_at: datetime,
) -> bool:
    """Record one agent pytest session in its worktree, once per run key; ``False`` when nothing could be written.

    A session already recorded under *run*'s key answers ``True`` and adds
    nothing, so a repeated ingestion never double-counts.
    """
    try:
        recorded = list(executions)
        _require_types('record_worktree_session', run, recorded)
        if run.stage is not Stage.WORKTREE:
            raise ValueError(f'run {run.run_key}: a worktree session needs a worktree-stage run, got {run.stage}')
        if not isinstance(session, WorktreeSession):
            raise TypeError(f'record_worktree_session needs a WorktreeSession, got {type(session).__name__}')
        moment = _utc(recorded_at)
        with closing(_open(db_path)) as conn, conn:
            conn.execute('BEGIN IMMEDIATE')
            if _session_recorded(conn, run):
                return True
            run_id = _upsert_run(conn, run, _stamp(moment))
            _insert_session(conn, run_id, session)
            _write_leg(conn, run, run_id, leg, None, recorded, moment)
        return True
    except Exception:
        logger.warning(
            'verify_outcome_store: recording worktree session %s into %s failed',
            getattr(run, 'run_key', run), db_path, exc_info=True,
        )
        return False


def node_totals(db_path: Path, node_id: str, *, since: date, until: date) -> list[NodeTotals] | None:
    """One row per (stage, runner, leg): *node_id*'s counters summed over the UTC days in [since, until]."""

    def read(conn: sqlite3.Connection) -> list[NodeTotals]:
        rows = conn.execute(
            """
            SELECT d.stage, d.runner, d.leg, SUM(d.executions), SUM(d.failures),
                   SUM(d.errors), SUM(d.skips), SUM(d.seconds)
            FROM test_day d JOIN test_node n ON n.id = d.test
            WHERE n.node_id = ? AND d.day BETWEEN ? AND ?
            GROUP BY d.stage, d.runner, d.leg
            ORDER BY d.stage, d.runner, d.leg
            """,
            (node_id, _day(since), _day(until)),
        )
        return [NodeTotals(Stage(stage), runner, leg, *counters) for stage, runner, leg, *counters in rows]

    return _read(db_path, f'node_totals({node_id!r})', read)


def file_last_runs(db_path: Path, file: str) -> list[FileLastRun] | None:
    """Per stage, the last run that ran *file* and the last in which no leg failed or errored it."""

    def read(conn: sqlite3.Connection) -> list[FileLastRun]:
        rows = conn.execute(
            """
            SELECT r.stage, r.run_key, r.sha, r.recorded_at, SUM(fr.failures + fr.errors)
            FROM test_file_run fr
            JOIN test_file f ON f.id = fr.file
            JOIN verify_run r ON r.id = fr.run
            WHERE f.path = ?
            GROUP BY r.id
            ORDER BY r.recorded_at, r.id
            """,
            (file,),
        )
        last: dict[Stage, RunStamp] = {}
        last_green: dict[Stage, RunStamp] = {}
        for stage, run_key, sha, recorded_at, non_passing_count in rows:
            stamp = RunStamp(run_key, sha, datetime.fromisoformat(recorded_at))
            last[Stage(stage)] = stamp
            if non_passing_count == 0:
                last_green[Stage(stage)] = stamp
        return [FileLastRun(stage, last[stage], last_green.get(stage)) for stage in sorted(last)]

    return _read(db_path, f'file_last_runs({file!r})', read)


def file_run_totals(db_path: Path, *, since: date, until: date) -> list[FileRunTotals] | None:
    """One row per (file, stage, runner): the runs recorded on the UTC days in [since, until] that ran the file, with their executions and seconds."""

    def read(conn: sqlite3.Connection) -> list[FileRunTotals]:
        rows = conn.execute(
            """
            SELECT f.path, r.stage, r.runner, COUNT(DISTINCT fr.run),
                   SUM(fr.executions), SUM(fr.seconds)
            FROM verify_run r
            JOIN test_file_run fr ON fr.run = r.id
            JOIN test_file f ON f.id = fr.file
            WHERE r.recorded_at BETWEEN ? AND ?
            GROUP BY f.path, r.stage, r.runner
            ORDER BY f.path, r.stage, r.runner
            """,
            _days_window(since, until),
        )
        return [
            FileRunTotals(path, Stage(stage), runner, runs, executions, seconds)
            for path, stage, runner, runs, executions, seconds in rows
        ]

    return _read(db_path, 'file_run_totals', read)


def non_passing(
    db_path: Path, *, since: datetime, until: datetime, node_id: str | None = None,
) -> list[NonPassingExecution] | None:
    """Every fail and error recorded in [since, until], oldest first, optionally of one node."""

    def read(conn: sqlite3.Connection) -> list[NonPassingExecution]:
        rows = conn.execute(
            """
            SELECT r.run_key, r.task_id, r.attempt, np.leg, np.segment, r.stage, r.runner,
                   r.sha, r.base_sha, r.chain_task_ids, r.dispatch_reason, n.node_id, np.outcome,
                   np.exc_type, np.message, np.recorded_at
            FROM test_non_passing np
            JOIN verify_run r ON r.id = np.run
            JOIN test_node n ON n.id = np.test
            WHERE np.recorded_at BETWEEN :since AND :until
              AND (:node_id IS NULL OR n.node_id = :node_id)
            ORDER BY np.recorded_at, np.id
            """,
            {'since': _stamp(since), 'until': _stamp(until), 'node_id': node_id},
        )
        return [
            NonPassingExecution(
                run_key, task_id, attempt, leg, segment, Stage(stage), runner, sha, base_sha,
                _chain_from_json(chain), dispatch_reason, node, Outcome(outcome), exc_type, message,
                datetime.fromisoformat(recorded_at),
            )
            for (
                run_key, task_id, attempt, leg, segment, stage, runner, sha, base_sha,
                chain, dispatch_reason, node, outcome, exc_type, message, recorded_at,
            ) in rows
        ]

    return _read(db_path, 'non_passing', read)


def worktree_sessions(
    db_path: Path, *, since: datetime, until: datetime, task_id: str | None = None,
) -> list[WorktreeSessionRecord] | None:
    """Every agent worktree session recorded in [since, until], oldest first, optionally of one task."""

    def read(conn: sqlite3.Connection) -> list[WorktreeSessionRecord]:
        rows = conn.execute(
            """
            SELECT r.run_key, r.task_id, r.sha, r.recorded_at, s.agent_session_id, s.agent_role,
                   s.args, s.invocation_dir, s.rootdir, s.dirty_files, s.exit_status
            FROM worktree_session s
            JOIN verify_run r ON r.id = s.run
            WHERE r.recorded_at BETWEEN :since AND :until
              AND (:task_id IS NULL OR r.task_id = :task_id)
            ORDER BY r.recorded_at, r.id
            """,
            {'since': _stamp(since), 'until': _stamp(until), 'task_id': task_id},
        )
        return [
            WorktreeSessionRecord(
                run_key, row_task_id, sha, datetime.fromisoformat(recorded_at),
                WorktreeSession(
                    agent_session_id, agent_role, tuple(json.loads(args)), invocation_dir, rootdir,
                    None if dirty is None else tuple(json.loads(dirty)), exit_status,
                ),
            )
            for (
                run_key, row_task_id, sha, recorded_at, agent_session_id, agent_role,
                args, invocation_dir, rootdir, dirty, exit_status,
            ) in rows
        ]

    return _read(db_path, 'worktree_sessions', read)


def run_identity(db_path: Path, run_key: str) -> RunIdentity | None:
    """The identity recorded under *run_key*; ``None`` when no leg of that run was recorded."""

    def read(conn: sqlite3.Connection) -> RunIdentity | None:
        return _identity_under(conn, run_key)

    return _read(db_path, f'run_identity({run_key!r})', read)


def failing_node_ids(db_path: Path, run_key: str) -> tuple[str, ...] | None:
    """The distinct node ids the run failed or errored, sorted; ``None`` when no leg of that run was recorded or the read failed."""

    def read(conn: sqlite3.Connection) -> tuple[str, ...] | None:
        if _identity_under(conn, run_key) is None:
            return None
        rows = conn.execute(
            """
            SELECT DISTINCT n.node_id
            FROM test_non_passing np
            JOIN verify_run r ON r.id = np.run
            JOIN test_node n ON n.id = np.test
            WHERE r.run_key = ?
            ORDER BY n.node_id
            """,
            (run_key,),
        )
        return tuple(node_id for (node_id,) in rows)

    return _read(db_path, f'failing_node_ids({run_key!r})', read)


def _connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    try:
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
    except BaseException:
        conn.close()
        raise
    return conn


def _open(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = _connect(db_path)
    try:
        conn.executescript(_SCHEMA)
        _add_dispatch_reason_column(conn)
    except BaseException:
        conn.close()
        raise
    return conn


def _add_dispatch_reason_column(conn: sqlite3.Connection) -> None:
    columns = {name for _, name, *_ in conn.execute('PRAGMA table_info(verify_run)')}
    if 'dispatch_reason' in columns:
        return
    try:
        conn.execute('ALTER TABLE verify_run ADD COLUMN dispatch_reason TEXT')
    except sqlite3.OperationalError as exc:
        if 'duplicate column name' not in str(exc):
            raise


def _read(db_path: Path, what: str, read: Callable[[sqlite3.Connection], _T]) -> _T | None:
    try:
        with closing(_open(db_path)) as conn:
            return read(conn)
    except Exception:
        logger.warning('verify_outcome_store: %s failed for %s', what, db_path, exc_info=True)
        return None


def _require_types(writer: str, run: object, executions: Sequence[object]) -> None:
    if not isinstance(run, RunIdentity):
        raise TypeError(f'{writer} needs a RunIdentity, got {type(run).__name__}')
    strays = [e for e in executions if not isinstance(e, NodeExecution)]
    if strays:
        raise TypeError(f'{writer} needs NodeExecutions, got {strays[:3]!r}')


def _utc(moment: datetime) -> datetime:
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError(f'a store timestamp must be timezone-aware, got {moment!r}')
    return moment.astimezone(UTC)


def _stamp(moment: datetime) -> str:
    return _utc(moment).isoformat(timespec='microseconds')


def _as_day(value: date) -> date:
    if isinstance(value, datetime):
        raise TypeError(f'a day bound is a date, got the datetime {value!r}')
    return value


def _day(value: date) -> str:
    return _as_day(value).isoformat()


def _days_window(since: date, until: date) -> tuple[str, str]:
    return (
        _stamp(datetime.combine(_as_day(since), time.min, tzinfo=UTC)),
        _stamp(datetime.combine(_as_day(until), time.max, tzinfo=UTC)),
    )


def _chain_to_json(chain: tuple[str, ...] | None) -> str | None:
    return None if chain is None else json.dumps(list(chain))


def _chain_from_json(text: str | None) -> tuple[str, ...] | None:
    return None if text is None else tuple(json.loads(text))


def _identity_under(conn: sqlite3.Connection, run_key: str) -> RunIdentity | None:
    row = conn.execute(
        'SELECT stage, runner, task_id, attempt, sha, base_sha, chain_task_ids, dispatch_reason '
        'FROM verify_run WHERE run_key = ?',
        (run_key,),
    ).fetchone()
    if row is None:
        return None
    stage, runner, task_id, attempt, sha, base_sha, chain, dispatch_reason = row
    return RunIdentity(
        run_key, Stage(stage), runner, task_id, attempt, sha, base_sha, _chain_from_json(chain),
        dispatch_reason,
    )


def _require_stored_identity(conn: sqlite3.Connection, run: RunIdentity) -> None:
    """Raise ``ValueError`` unless *run*'s key is stored with exactly *run*'s identity."""
    stored = _identity_under(conn, run.run_key)
    if stored != run:
        raise ValueError(f'run key {run.run_key} is recorded as {stored!r}, not {run!r}')


def _upsert_run(conn: sqlite3.Connection, run: RunIdentity, stamp: str) -> int:
    conn.execute(
        """
        INSERT INTO verify_run
            (run_key, stage, runner, task_id, attempt, sha, base_sha, chain_task_ids,
             recorded_at, dispatch_reason)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (run_key) DO NOTHING
        """,
        (
            run.run_key, str(run.stage), run.runner, run.task_id, run.attempt,
            run.sha, run.base_sha, _chain_to_json(run.chain_task_ids), stamp,
            run.dispatch_reason,
        ),
    )
    _require_stored_identity(conn, run)
    (run_id,) = conn.execute('SELECT id FROM verify_run WHERE run_key = ?', (run.run_key,)).fetchone()
    return run_id


def _session_recorded(conn: sqlite3.Connection, run: RunIdentity) -> bool:
    row = conn.execute(
        'SELECT 1 FROM worktree_session s JOIN verify_run r ON r.id = s.run WHERE r.run_key = ?',
        (run.run_key,),
    ).fetchone()
    if row is None:
        return False
    _require_stored_identity(conn, run)
    return True


def _insert_session(conn: sqlite3.Connection, run_id: int, session: WorktreeSession) -> None:
    conn.execute(
        """
        INSERT INTO worktree_session
            (run, agent_session_id, agent_role, args, invocation_dir, rootdir, dirty_files, exit_status)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            run_id, session.agent_session_id, session.agent_role, json.dumps(list(session.args)),
            session.invocation_dir, session.rootdir,
            None if session.dirty_files is None else json.dumps(list(session.dirty_files)),
            session.exit_status,
        ),
    )


def _write_leg(
    conn: sqlite3.Connection,
    run: RunIdentity,
    run_id: int,
    leg: str,
    segment: str | None,
    executions: Sequence[NodeExecution],
    recorded_at: datetime,
) -> None:
    by_node: defaultdict[str, list[NodeExecution]] = defaultdict(list)
    by_file: defaultdict[str, list[NodeExecution]] = defaultdict(list)
    for execution in executions:
        by_node[execution.node_id].append(execution)
        by_file[execution.file].append(execution)
    file_ids = _intern_files(conn, by_file)
    node_ids = _intern_nodes(conn, by_node, file_ids)
    stamp = _stamp(recorded_at)
    day = _utc(recorded_at).date().isoformat()
    conn.executemany(
        f"""
        INSERT INTO test_day
            (test, day, stage, runner, leg, executions, failures, errors, skips, seconds)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (test, day, stage, runner, leg) DO UPDATE SET {_ADD_COUNTERS}
        """,
        [
            (node_ids[node], day, str(run.stage), run.runner, leg, *_Tally.of(group).counters())
            for node, group in by_node.items()
        ],
    )
    conn.executemany(
        f"""
        INSERT INTO test_file_run
            (file, run, leg, executions, failures, errors, skips, seconds)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (file, run, leg) DO UPDATE SET {_ADD_COUNTERS}
        """,
        [
            (file_ids[file], run_id, leg, *_Tally.of(group).counters())
            for file, group in by_file.items()
        ],
    )
    conn.executemany(
        """
        INSERT INTO test_non_passing
            (run, test, leg, segment, outcome, exc_type, message, recorded_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (run_id, node_ids[e.node_id], leg, segment, str(e.outcome), e.exc_type, e.message, stamp)
            for e in executions
            if e.outcome in NON_PASSING_OUTCOMES
        ],
    )


def _intern_files(conn: sqlite3.Connection, files: Iterable[str]) -> dict[str, int]:
    paths = list(files)
    conn.executemany('INSERT OR IGNORE INTO test_file (path) VALUES (?)', [(path,) for path in paths])
    return _ids_of(conn, 'SELECT path, id FROM test_file WHERE path IN ({})', paths)


def _intern_nodes(
    conn: sqlite3.Connection,
    by_node: dict[str, list[NodeExecution]],
    file_ids: dict[str, int],
) -> dict[str, int]:
    conn.executemany(
        'INSERT OR IGNORE INTO test_node (node_id, file, function) VALUES (?, ?, ?)',
        [(node, file_ids[group[0].file], group[0].function) for node, group in by_node.items()],
    )
    return _ids_of(conn, 'SELECT node_id, id FROM test_node WHERE node_id IN ({})', list(by_node))


def _ids_of(conn: sqlite3.Connection, query: str, keys: Sequence[str]) -> dict[str, int]:
    ids: dict[str, int] = {}
    for start in range(0, len(keys), _ID_LOOKUP_CHUNK):
        chunk = keys[start:start + _ID_LOOKUP_CHUNK]
        ids.update(conn.execute(query.format(', '.join('?' * len(chunk))), chunk).fetchall())
    return ids
