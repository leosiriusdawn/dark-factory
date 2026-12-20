"""The landing test probe's store: one row per probed landing, one per pre-edit test function it ran.

It lives at ``shared/src/shared/project_layout.py::landing_test_probe_db``,
beside the per-test outcome store (``orchestrator/src/orchestrator/verify_outcome_store.py``),
and names a test function the way that store does (``NodeExecution.function``:
the repo-relative file path and the parameter-free qualname, joined by ``::``),
so the two join by function id. What each table and status means, and how a
reader may use them, is docs/landing-test-probe.md.

Synchronous, connect-per-call (the pattern of
``orchestrator/src/orchestrator/park_eviction_requests.py``); the async probe
pass calls it through ``asyncio.to_thread``.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.landing_probe.outcomes import FunctionResult, ProbeOutcome

__all__ = [
    'BROKEN_OUTCOMES',
    'FileSummary',
    'FunctionRecord',
    'FunctionSummary',
    'LandingProbeStatus',
    'LandingProbeStore',
    'LandingRecord',
    'ProbedLanding',
    'function_id_for',
]


class LandingProbeStatus(StrEnum):
    """How one landing's probe ended; each member IS the stored value."""

    PROBED = 'probed'
    NO_MODIFIED_TESTS = 'no_modified_tests'
    UNMEASURABLE = 'unmeasurable'
    ERROR = 'error'


#: The outcomes a summary counts as broken: the pre-edit test did not pass against the landed source.
BROKEN_OUTCOMES = frozenset({ProbeOutcome.FAILED, ProbeOutcome.ERRORED, ProbeOutcome.COULD_NOT_COLLECT})


def function_id_for(file_path: str, qualname: str) -> str:
    """The one spelling of a test function's id: ``<file_path>::<qualname>``, no parameters."""
    return f'{file_path}::{qualname}'


def _require_aware(name: str, value: datetime) -> None:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f'{name} must carry a timezone, got {value!r}')


@dataclass(frozen=True)
class LandingRecord:
    merge_sha: str
    base_sha: str | None
    task_ids: tuple[str, ...]
    landed_at: datetime
    probed_at: datetime
    status: LandingProbeStatus
    detail: str | None
    modified_functions: int
    support_files_changed: int
    wall_secs: float
    attempts: int

    def __post_init__(self) -> None:
        _require_aware('landed_at', self.landed_at)
        _require_aware('probed_at', self.probed_at)
        object.__setattr__(self, 'status', LandingProbeStatus(self.status))
        object.__setattr__(self, 'task_ids', tuple(self.task_ids))


@dataclass(frozen=True)
class FunctionRecord:
    file_path: str
    old_path: str
    function_id: str
    outcome: ProbeOutcome
    exc_type: str | None
    message: str | None
    module: str | None
    symbol: str | None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'outcome', ProbeOutcome(self.outcome))

    @classmethod
    def for_function(cls, *, file_path: str, old_path: str, qualname: str, result: FunctionResult) -> FunctionRecord:
        """The record of test function *qualname* in *file_path* (its landed path), pre-edit at *old_path*."""
        return cls(
            file_path=file_path,
            old_path=old_path,
            function_id=function_id_for(file_path, qualname),
            outcome=result.outcome,
            exc_type=result.exc_type,
            message=result.message,
            module=result.module,
            symbol=result.symbol,
        )


@dataclass(frozen=True)
class ProbedLanding:
    landing: LandingRecord
    results: tuple[FunctionRecord, ...]


@dataclass(frozen=True)
class FunctionSummary:
    function_id: str
    file_path: str
    landings_probed: int
    landings_broken: int
    broken_by_exc_type: Mapping[str | None, int] = field(default_factory=dict)


@dataclass(frozen=True)
class FileSummary:
    file_path: str
    landings_probed: int
    landings_broken: int
    broken_by_exc_type: Mapping[str | None, int] = field(default_factory=dict)


_SCHEMA = """\
CREATE TABLE IF NOT EXISTS landings (
    merge_sha              TEXT PRIMARY KEY,
    base_sha               TEXT,
    task_ids               TEXT NOT NULL,
    landed_at              TEXT NOT NULL,
    probed_at              TEXT NOT NULL,
    status                 TEXT NOT NULL,
    detail                 TEXT,
    modified_functions     INTEGER NOT NULL,
    support_files_changed  INTEGER NOT NULL,
    wall_secs              REAL NOT NULL,
    attempts               INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS results (
    merge_sha    TEXT NOT NULL REFERENCES landings(merge_sha) ON DELETE CASCADE,
    function_id  TEXT NOT NULL,
    file_path    TEXT NOT NULL,
    old_path     TEXT NOT NULL,
    outcome      TEXT NOT NULL,
    exc_type     TEXT,
    message      TEXT,
    module       TEXT,
    symbol       TEXT,
    PRIMARY KEY (merge_sha, function_id)
);
CREATE INDEX IF NOT EXISTS results_file_path ON results (file_path);
CREATE INDEX IF NOT EXISTS results_function_id ON results (function_id);
"""

_LANDING_COLUMNS = (
    'merge_sha, base_sha, task_ids, landed_at, probed_at, status, detail, '
    'modified_functions, support_files_changed, wall_secs, attempts'
)
_RESULT_COLUMNS = 'file_path, old_path, function_id, outcome, exc_type, message, module, symbol'

_BROKEN_SQL = ', '.join(f"'{outcome.value}'" for outcome in sorted(BROKEN_OUTCOMES))


class LandingProbeStore:
    """Synchronous sqlite store at *db_path*; its directory is created on init."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as conn:
            conn.executescript(_SCHEMA)

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path))
        try:
            apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
            conn.execute('PRAGMA foreign_keys=ON')
            yield conn
        finally:
            conn.close()

    def record_landing(self, landing: LandingRecord, results: Sequence[FunctionRecord]) -> None:
        """Write *landing* and its *results* in one transaction, replacing any earlier record of its merge_sha."""
        with self._connection() as conn, conn:
            conn.execute('DELETE FROM results WHERE merge_sha = ?', (landing.merge_sha,))
            conn.execute('DELETE FROM landings WHERE merge_sha = ?', (landing.merge_sha,))
            conn.execute(
                f'INSERT INTO landings ({_LANDING_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    landing.merge_sha,
                    landing.base_sha,
                    json.dumps(list(landing.task_ids)),
                    landing.landed_at.isoformat(),
                    landing.probed_at.isoformat(),
                    landing.status.value,
                    landing.detail,
                    landing.modified_functions,
                    landing.support_files_changed,
                    landing.wall_secs,
                    landing.attempts,
                ),
            )
            conn.executemany(
                f'INSERT INTO results (merge_sha, {_RESULT_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                [
                    (
                        landing.merge_sha, r.file_path, r.old_path, r.function_id, r.outcome.value,
                        r.exc_type, r.message, r.module, r.symbol,
                    )
                    for r in results
                ],
            )

    def settled_shas(self, max_attempts: int) -> frozenset[str]:
        """Every landing a pass should not probe again: any non-error one, and errors at *max_attempts* or more."""
        with self._connection() as conn:
            rows = conn.execute(
                'SELECT merge_sha FROM landings WHERE status != ? OR attempts >= ?',
                (LandingProbeStatus.ERROR.value, max_attempts),
            ).fetchall()
        return frozenset(row[0] for row in rows)

    def landing(self, merge_sha: str) -> ProbedLanding | None:
        """The landing recorded for *merge_sha* with its results by function id, or None."""
        with self._connection() as conn:
            row = conn.execute(f'SELECT {_LANDING_COLUMNS} FROM landings WHERE merge_sha = ?', (merge_sha,)).fetchone()
            if row is None:
                return None
            result_rows = conn.execute(
                f'SELECT {_RESULT_COLUMNS} FROM results WHERE merge_sha = ? ORDER BY function_id', (merge_sha,)
            ).fetchall()
        return ProbedLanding(landing=_landing_from_row(row), results=tuple(_result_from_row(r) for r in result_rows))

    def test_function_summary(self, file_path: str | None = None) -> tuple[FunctionSummary, ...]:
        """Per test function: landings it was probed in, landings it broke in, and the broken ones by exc_type."""
        where, params = ('WHERE file_path = ?', (file_path,)) if file_path is not None else ('', ())
        with self._connection() as conn:
            totals = conn.execute(
                f'SELECT function_id, MIN(file_path), COUNT(*), SUM(outcome IN ({_BROKEN_SQL})) '
                f'FROM results {where} GROUP BY function_id ORDER BY function_id',
                params,
            ).fetchall()
            by_exc = _broken_by_exc_type(conn, 'function_id', where, params)
        return tuple(
            FunctionSummary(function_id, path, probed, broken or 0, by_exc.get(function_id, {}))
            for function_id, path, probed, broken in totals
        )

    def test_file_summary(self) -> tuple[FileSummary, ...]:
        """Per test file: distinct landings it was probed in, those where any of its functions broke, and broken results by exc_type."""
        with self._connection() as conn:
            totals = conn.execute(
                f'SELECT file_path, COUNT(DISTINCT merge_sha), '
                f'COUNT(DISTINCT CASE WHEN outcome IN ({_BROKEN_SQL}) THEN merge_sha END) '
                'FROM results GROUP BY file_path ORDER BY file_path'
            ).fetchall()
            by_exc = _broken_by_exc_type(conn, 'file_path', '', ())
        return tuple(
            FileSummary(path, probed, broken, by_exc.get(path, {})) for path, probed, broken in totals
        )

    def exception_type_counts(self) -> dict[str | None, int]:
        """Broken results by exc_type, over every landing."""
        with self._connection() as conn:
            rows = conn.execute(
                f'SELECT exc_type, COUNT(*) FROM results WHERE outcome IN ({_BROKEN_SQL}) '
                'GROUP BY exc_type ORDER BY exc_type'
            ).fetchall()
        return {exc_type: count for exc_type, count in rows}


def _broken_by_exc_type(
    conn: sqlite3.Connection, key: str, where: str, params: tuple[str, ...],
) -> dict[str, dict[str | None, int]]:
    clause = f'{where} AND' if where else 'WHERE'
    rows = conn.execute(
        f'SELECT {key}, exc_type, COUNT(*) FROM results {clause} outcome IN ({_BROKEN_SQL}) '
        f'GROUP BY {key}, exc_type ORDER BY {key}, exc_type',
        params,
    ).fetchall()
    grouped: dict[str, dict[str | None, int]] = {}
    for group, exc_type, count in rows:
        grouped.setdefault(group, {})[exc_type] = count
    return grouped


def _landing_from_row(row: tuple) -> LandingRecord:
    (
        merge_sha, base_sha, task_ids, landed_at, probed_at, status, detail,
        modified_functions, support_files_changed, wall_secs, attempts,
    ) = row
    return LandingRecord(
        merge_sha=merge_sha,
        base_sha=base_sha,
        task_ids=tuple(json.loads(task_ids)),
        landed_at=datetime.fromisoformat(landed_at),
        probed_at=datetime.fromisoformat(probed_at),
        status=LandingProbeStatus(status),
        detail=detail,
        modified_functions=modified_functions,
        support_files_changed=support_files_changed,
        wall_secs=wall_secs,
        attempts=attempts,
    )


def _result_from_row(row: tuple) -> FunctionRecord:
    file_path, old_path, function_id, outcome, exc_type, message, module, symbol = row
    return FunctionRecord(
        file_path=file_path,
        old_path=old_path,
        function_id=function_id,
        outcome=ProbeOutcome(outcome),
        exc_type=exc_type,
        message=message,
        module=module,
        symbol=symbol,
    )
