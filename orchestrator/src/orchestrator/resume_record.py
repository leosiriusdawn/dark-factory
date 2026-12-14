"""The resume record: one durable row per task that holds file locks through a workflow.

Contract: plans/resume-interrupted-tasks-prd.md section 5.1 and section 7.  A row
names the task, the lock keys it holds, when its attempt first started, how many
unclean stops it has had since its last outcome, the ``lock_depth`` the keys were
shaped by, and whether it was restored but not yet started.  The scheduler keeps
the row equal to the task's held keys after every lock change, and removes it on
every release except one made while the process shuts down.

Restart disposition (INV-15 (a)): restored from this store, its own SQLite file
``resume_record.db`` beside the scheduler's other stores.  Its consumer is the
start-up restore step (task 13856), which reads and clears the previous process's
rows with ``take_rows_for_restart``.  Each row carries the schema version of the
process that wrote it; rows of another version are discarded, never guessed at.

Every operation raises on a store fault: the caller decides what a fault means.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.config import OrchestratorConfig
from orchestrator.id_tie_break import id_tie_break
from orchestrator.time_sources import resolve_wall_time_source

logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS resume_rows (
    task_id               TEXT PRIMARY KEY,
    keys                  TEXT NOT NULL,
    first_started_at      TEXT NOT NULL,
    unclean_stops         INTEGER NOT NULL,
    lock_depth            INTEGER NOT NULL,
    restored_not_started  INTEGER NOT NULL,
    schema_version        INTEGER NOT NULL
);
"""

_COLUMNS = (
    'task_id, keys, first_started_at, unclean_stops, lock_depth, '
    'restored_not_started, schema_version'
)


def _require_keys(task_id: str, keys: frozenset[str]) -> frozenset[str]:
    if not keys:
        raise ValueError(f'resume row for task {task_id}: keys must be non-empty, got []')
    return keys


@dataclass(frozen=True)
class ResumeRow:
    task_id: str
    keys: frozenset[str]
    first_started_at: datetime
    unclean_stops: int
    lock_depth: int
    restored_not_started: bool

    def __post_init__(self) -> None:
        _require_keys(self.task_id, self.keys)
        if self.first_started_at.utcoffset() is None:
            raise ValueError(
                f'resume row for task {self.task_id}: first_started_at must be '
                f'timezone-aware, got {self.first_started_at.isoformat()}',
            )
        if self.unclean_stops < 0:
            raise ValueError(
                f'resume row for task {self.task_id}: unclean_stops must be >= 0, '
                f'got {self.unclean_stops}',
            )


class ResumeRowUnreadable(ValueError):
    """A stored row could not be read back as a ResumeRow."""

    def __init__(self, task_id: str, detail: str) -> None:
        super().__init__(f'resume row for task {task_id} is unreadable: {detail}')
        self.task_id = task_id


def _stored_instant(at: datetime) -> str:
    return at.astimezone(UTC).isoformat()


def _stored_keys(keys: frozenset[str]) -> str:
    return json.dumps(sorted(keys))


def _parsed_keys(stored: str) -> frozenset[str]:
    decoded = json.loads(stored)
    if not isinstance(decoded, list) or not all(isinstance(key, str) for key in decoded):
        raise ValueError(f'keys {stored!r} is not a JSON list of strings')
    return frozenset(decoded)


def _parsed_row(stored: tuple) -> ResumeRow:
    task_id, keys, first_started_at, unclean_stops, lock_depth, restored_not_started, _ = stored
    try:
        return ResumeRow(
            task_id=task_id,
            keys=_parsed_keys(keys),
            first_started_at=datetime.fromisoformat(first_started_at),
            unclean_stops=int(unclean_stops),
            lock_depth=int(lock_depth),
            restored_not_started=bool(restored_not_started),
        )
    except (ValueError, TypeError) as exc:
        raise ResumeRowUnreadable(str(task_id), str(exc)) from exc


def _restart_order(row: ResumeRow) -> tuple[datetime, tuple[float, str]]:
    return (row.first_started_at, id_tie_break(row.task_id))


class ResumeRecord:
    """Connect-per-call SQLite persistence for the resume rows of one project."""

    def __init__(
        self, db_path: Path, *, lock_depth: int,
        wall_time_source: Callable[[], datetime] | None = None,
        schema_version: int = SCHEMA_VERSION,
    ) -> None:
        self.db_path = db_path
        self._lock_depth = lock_depth
        self._now = resolve_wall_time_source(wall_time_source)
        self._schema_version = schema_version
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.executescript(_SCHEMA)
        finally:
            conn.close()

    @classmethod
    def from_config(cls, config: OrchestratorConfig) -> ResumeRecord:
        return cls(config.resume_record_db_path, lock_depth=config.lock_depth)

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.db_path))
        apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
        return conn

    def _write(self, *statements: tuple[str, tuple]) -> None:
        """Run *statements* in one transaction."""
        conn = self._connect()
        try:
            with conn:
                for sql, params in statements:
                    conn.execute(sql, params)
        finally:
            conn.close()

    def record_held(self, task_id: str, keys: Iterable[str]) -> None:
        """Create the task's row (first start now, no stops, unmarked) or replace its keys.

        A row another schema version wrote is replaced whole, so every column
        of a row is its stamped version's.
        """
        held = _require_keys(task_id, frozenset(keys))
        self._write(
            (
                'DELETE FROM resume_rows WHERE task_id=? AND schema_version<>?',
                (task_id, self._schema_version),
            ),
            (
                f'INSERT INTO resume_rows ({_COLUMNS}) VALUES (?, ?, ?, 0, ?, 0, ?) '
                'ON CONFLICT(task_id) DO UPDATE SET '
                'keys=excluded.keys, lock_depth=excluded.lock_depth',
                (
                    task_id, _stored_keys(held), _stored_instant(self._now()),
                    self._lock_depth, self._schema_version,
                ),
            ),
        )

    def record_restored(self, row: ResumeRow, *, unclean_stop: bool) -> None:
        """Write an old row back marked restored-not-started, one more stop if *unclean_stop*."""
        self._write((
            f'INSERT OR REPLACE INTO resume_rows ({_COLUMNS}) VALUES (?, ?, ?, ?, ?, 1, ?)',
            (
                row.task_id, _stored_keys(row.keys), _stored_instant(row.first_started_at),
                row.unclean_stops + (1 if unclean_stop else 0), row.lock_depth,
                self._schema_version,
            ),
        ))

    def record_started(self, task_id: str) -> None:
        self._write(('UPDATE resume_rows SET restored_not_started=0 WHERE task_id=?', (task_id,)))

    def record_released(self, task_id: str, *, shutting_down: bool) -> bool:
        """Remove the task's row, unless the release is part of the process shutting down.

        Returns whether the store was written: True once the DELETE ran (a
        task with no row included), False when the row was kept untouched.
        """
        if shutting_down:
            return False
        self._write(('DELETE FROM resume_rows WHERE task_id=?', (task_id,)))
        return True

    def record_outcome(self, task_id: str) -> None:
        self._write(('UPDATE resume_rows SET unclean_stops=0 WHERE task_id=?', (task_id,)))

    def take_rows_for_restart(self) -> list[ResumeRow]:
        """Every row, oldest first start first, read and cleared in one transaction.

        The table is cleared before any row is parsed, so it is empty afterwards
        even when this returns nothing (a row of an unknown schema version: one
        warning) or raises ResumeRowUnreadable naming the first unreadable row.
        """
        conn = self._connect()
        try:
            with conn:
                conn.execute('BEGIN IMMEDIATE')
                stored = conn.execute(f'SELECT {_COLUMNS} FROM resume_rows').fetchall()
                conn.execute('DELETE FROM resume_rows')
        finally:
            conn.close()
        unknown_versions = sorted({row[-1] for row in stored} - {self._schema_version})
        if unknown_versions:
            logger.warning(
                'resume record: rows of schema version(s) %s in %s, this process '
                'reads version %d; all %d row(s) discarded',
                unknown_versions, self.db_path, self._schema_version, len(stored),
            )
            return []
        return sorted((_parsed_row(row) for row in stored), key=_restart_order)
