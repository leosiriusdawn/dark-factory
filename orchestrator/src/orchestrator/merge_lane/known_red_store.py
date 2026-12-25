"""The known-red book's two runs.db tables: ``main_known_red`` and ``main_known_red_release``.

Contract: plans/rotating-merge-test-schedule-prd.md §6.7 (State; K9, K10). Every method opens
its own connection and provisions the schema on it, as ``orchestrator/flake_ledger.py::_open``
does, so the operator CLI can write the tables with no orchestrator running. Every write to an
existing row is guarded by ``cleared_at IS NULL``, so nothing here reopens a cleared row. A write
the database refuses raises :class:`KnownRedWriteError`, never a raw sqlite3 error. The methods
block; the book calls them through ``asyncio.to_thread``.
"""
from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import Collection, Iterator, Mapping
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any

from shared.merge_evidence import Check, CheckKind
from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from orchestrator.merge_lane.known_red import (
    ArmSource,
    BookLoad,
    BookRow,
    ClearReason,
    KnownRed,
    KnownRedLoadError,
    KnownRedWriteError,
)
from orchestrator.merge_lane.root_control import FileCheck

_SCHEMA = """\
CREATE TABLE IF NOT EXISTS main_known_red (
    entry_id        INTEGER PRIMARY KEY,
    file            TEXT    NOT NULL,   -- repo-relative test file
    test_id         TEXT    NOT NULL,   -- module-relative node id
    collects        INTEGER NOT NULL,
    episode_id      TEXT    NOT NULL,
    first_red_sha   TEXT    NOT NULL,
    last_green_sha  TEXT,
    armed_by        TEXT    NOT NULL,   -- an ArmSource value
    armed_at        TEXT    NOT NULL,   -- ISO-8601 with offset
    fix_task_id     TEXT,
    passed_over     INTEGER NOT NULL DEFAULT 0,
    expired_at      TEXT,
    search_done_at  TEXT,
    brief_note      TEXT,
    cleared_at      TEXT,
    cleared_reason  TEXT,               -- a ClearReason value
    cleared_by      TEXT,
    cleared_note    TEXT,
    replacements    INTEGER NOT NULL DEFAULT 0,
    cause_hint      TEXT                -- the causing landing's sha, once the search names one
);
CREATE UNIQUE INDEX IF NOT EXISTS main_known_red_one_open
    ON main_known_red (file, test_id) WHERE cleared_at IS NULL;
CREATE TABLE IF NOT EXISTS main_known_red_release (
    request_id  TEXT PRIMARY KEY,
    releases    INTEGER NOT NULL
);
"""

#: The columns update_open may change; the check itself (file, test_id) and its arming never change.
UPDATABLE_COLUMNS = frozenset({
    'collects', 'episode_id', 'first_red_sha', 'last_green_sha', 'fix_task_id', 'passed_over', 'expired_at',
    'search_done_at', 'brief_note', 'replacements', 'cleared_at', 'cleared_reason', 'cleared_by', 'cleared_note',
    'cause_hint',
})

#: Columns a table made by an earlier schema lacks, added on the provisioning connection.
_ADDED_COLUMNS = (('cause_hint', 'TEXT'),)

_COLUMNS = (
    'entry_id', 'file', 'test_id', 'collects', 'episode_id', 'first_red_sha', 'last_green_sha', 'armed_by',
    'armed_at', 'fix_task_id', 'passed_over', 'expired_at', 'search_done_at', 'brief_note', 'cleared_at',
    'cleared_reason', 'cleared_by', 'cleared_note', 'replacements', 'cause_hint',
)
_SELECT = f'SELECT {", ".join(_COLUMNS)} FROM main_known_red'


def _encode(value: object) -> object:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, bool):
        return int(value)
    return value


def _when(raw: object, column: str) -> datetime | None:
    if raw is None:
        return None
    when = datetime.fromisoformat(str(raw))
    if when.tzinfo is None:
        raise ValueError(f'{column} {raw!r} has no UTC offset')
    return when


def _armed_at(raw: object) -> datetime:
    when = _when(raw, 'armed_at')
    if when is None:
        raise ValueError('armed_at is null')
    return when


def _decode(row: sqlite3.Row) -> BookRow:
    check = FileCheck(Check(CheckKind.TEST, None, str(row['test_id'])), str(row['file']))
    entry = KnownRed(
        check=check,
        collects=bool(row['collects']),
        episode_id=str(row['episode_id']),
        first_red_sha=str(row['first_red_sha']),
        last_green_sha=row['last_green_sha'],
        armed_by=ArmSource(row['armed_by']),
        armed_at=_armed_at(row['armed_at']),
        fix_task_id=row['fix_task_id'],
        passed_over=int(row['passed_over']),
        expired_at=_when(row['expired_at'], 'expired_at'),
    )
    reason = row['cleared_reason']
    return BookRow(
        entry_id=int(row['entry_id']),
        entry=entry,
        search_done_at=_when(row['search_done_at'], 'search_done_at'),
        brief_note=row['brief_note'],
        replacements=int(row['replacements']),
        cleared_at=_when(row['cleared_at'], 'cleared_at'),
        cleared_reason=None if reason is None else ClearReason(reason),
        cleared_by=row['cleared_by'],
        cleared_note=row['cleared_note'],
        cause_hint=row['cause_hint'],
    )


def _decode_all(rows: list[sqlite3.Row]) -> tuple[BookRow, ...]:
    decoded: list[BookRow] = []
    for row in rows:
        try:
            decoded.append(_decode(row))
        except (ValueError, TypeError, KeyError) as exc:
            raise KnownRedLoadError(f'main_known_red row {row["entry_id"]} is not a known-red entry: {exc}') from exc
    return tuple(decoded)


def _migrate(conn: sqlite3.Connection) -> None:
    """Additive only: give a main_known_red made by an earlier schema the columns it lacks, keeping its rows."""
    present = {row[1] for row in conn.execute('PRAGMA table_info(main_known_red)')}
    for name, kind in _ADDED_COLUMNS:
        if name not in present:
            conn.execute(f'ALTER TABLE main_known_red ADD COLUMN {name} {kind}')


class KnownRedStore:
    """The book's tables in the runs.db at *db_path*; satisfies ``known_red.py::KnownRedTables``."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path))
        try:
            apply_full_durability_pragmas_sync(conn, busy_timeout_ms=5000)
            conn.row_factory = sqlite3.Row
            conn.executescript(_SCHEMA)
            _migrate(conn)
            with conn:
                yield conn
        finally:
            conn.close()

    @contextlib.contextmanager
    def _writing(self) -> Iterator[sqlite3.Connection]:
        """A write transaction; a refused write raises KnownRedWriteError, an IntegrityError passes through."""
        try:
            with self._connect() as conn:
                yield conn
        except sqlite3.IntegrityError:
            raise
        except (sqlite3.Error, RuntimeError) as exc:
            raise KnownRedWriteError(f'{self.db_path}: {type(exc).__name__}: {exc}') from exc

    def load(self, *, armed_since: datetime | None = None, keep: Collection[int] = ()) -> BookLoad:
        """The rows and every release count; raises KnownRedLoadError naming the cause when they cannot be read.

        With *armed_since* None every row; otherwise the open rows, the rows armed after
        *armed_since*, and the rows *keep* names, whatever their state.
        """
        where, params = self._load_filter(armed_since, keep)
        try:
            with self._connect() as conn:
                rows = conn.execute(f'{_SELECT}{where} ORDER BY entry_id', params).fetchall()
                releases = conn.execute('SELECT request_id, releases FROM main_known_red_release').fetchall()
        except (sqlite3.Error, RuntimeError) as exc:
            raise KnownRedLoadError(f'{self.db_path}: {type(exc).__name__}: {exc}') from exc
        return BookLoad(
            rows=_decode_all(rows),
            releases={str(row['request_id']): int(row['releases']) for row in releases},
        )

    @staticmethod
    def _load_filter(armed_since: datetime | None, keep: Collection[int]) -> tuple[str, list[object]]:
        if armed_since is None:
            return '', []
        # julianday() reads the stored ISO-8601 offsets, so the comparison is in UTC whatever the offset.
        where = ' WHERE cleared_at IS NULL OR julianday(armed_at) > julianday(?)'
        ids = sorted(set(keep))
        if ids:
            where += f' OR entry_id IN ({", ".join("?" for _ in ids)})'
        return where, [armed_since.isoformat(), *ids]

    def insert_open(
        self,
        entry: KnownRed,
        *,
        search_done_at: datetime | None = None,
        brief_note: str | None = None,
        replacements: int = 0,
        cause_hint: str | None = None,
    ) -> BookRow | None:
        """A new open row for *entry*; None when its check already has an open row."""
        values = {
            'file': entry.check.file,
            'test_id': entry.check.test_id,
            'collects': entry.collects,
            'episode_id': entry.episode_id,
            'first_red_sha': entry.first_red_sha,
            'last_green_sha': entry.last_green_sha,
            'armed_by': entry.armed_by,
            'armed_at': entry.armed_at,
            'fix_task_id': entry.fix_task_id,
            'passed_over': entry.passed_over,
            'expired_at': entry.expired_at,
            'search_done_at': search_done_at,
            'brief_note': brief_note,
            'replacements': replacements,
            'cause_hint': cause_hint,
        }
        names = ', '.join(values)
        marks = ', '.join('?' for _ in values)
        try:
            with self._writing() as conn:
                cursor = conn.execute(
                    f'INSERT INTO main_known_red ({names}) VALUES ({marks})', [_encode(v) for v in values.values()],
                )
        except sqlite3.IntegrityError:
            return None
        entry_id = cursor.lastrowid
        assert entry_id is not None  # an INSERT that did not raise has a rowid
        return BookRow(
            entry_id=entry_id, entry=entry, search_done_at=search_done_at, brief_note=brief_note,
            replacements=replacements, cause_hint=cause_hint,
        )

    def update_open(self, entry_id: int, changes: Mapping[str, Any]) -> bool:
        """Apply *changes* to the open row *entry_id*; False when it is cleared or absent."""
        unknown = sorted(set(changes) - UPDATABLE_COLUMNS)
        if unknown:
            raise ValueError(f'main_known_red columns {unknown} cannot be updated')
        if not changes:
            return False
        assignments = ', '.join(f'{column} = ?' for column in changes)
        with self._writing() as conn:
            cursor = conn.execute(
                f'UPDATE main_known_red SET {assignments} WHERE entry_id = ? AND cleared_at IS NULL',
                [*(_encode(value) for value in changes.values()), entry_id],
            )
        return cursor.rowcount == 1

    def bump_release(self, request_id: str) -> int:
        """Count one more release of *request_id* and return the persisted total."""
        with self._writing() as conn:
            row = conn.execute(
                'INSERT INTO main_known_red_release (request_id, releases) VALUES (?, 1) '
                'ON CONFLICT (request_id) DO UPDATE SET releases = releases + 1 RETURNING releases',
                (request_id,),
            ).fetchone()
        return int(row['releases'])

    def clear_open(
        self, file: str, *, test_id: str | None = None, reason: ClearReason, by: str, note: str | None, at: datetime,
    ) -> tuple[BookRow, ...]:
        """Close every open row of *file* (or only *test_id*'s) and return them as cleared.

        One UPDATE ... RETURNING, so a row another writer inserts meanwhile is either cleared and
        returned or left open, never cleared unreported.
        """
        where = 'file = ? AND cleared_at IS NULL' + ('' if test_id is None else ' AND test_id = ?')
        params: list[object] = [file] if test_id is None else [file, test_id]
        with self._writing() as conn:
            rows = conn.execute(
                f'UPDATE main_known_red SET cleared_at = ?, cleared_reason = ?, cleared_by = ?, cleared_note = ? '
                f'WHERE {where} RETURNING {", ".join(_COLUMNS)}',
                [_encode(at), _encode(reason), by, note, *params],
            ).fetchall()
        return tuple(sorted(_decode_all(rows), key=lambda row: row.entry_id))
