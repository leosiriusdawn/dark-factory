"""The write-triage rollout's durable state: epochs, transitions, reports, trial joins and transient pair text.

One owner-only SQLite file, ``<data_dir>/write_triage.db``. On restart every
record is restored from this file (INV-15 (a)): a new process opens the same
file and reads the epoch, its history, the trials and the pending work as the
last committed unit left them. The records and the phase-edge table are in
``fused_memory/services/triage_evidence.py``.

Every public call is one bounded unit; any failure raises
:class:`TriageStoreUnavailable`, which a caller reads as "use baseline".
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import sqlite3
import stat
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path

import aiosqlite
from shared.async_sqlite_base import (
    AtomicConnection,
    apply_full_durability_pragmas,
    connect_daemon,
)

from fused_memory.services.triage_evidence import EpochState, Phase, TriageLimits

STORE_FILENAME = 'write_triage.db'
SCHEMA_VERSION = 1

#: The v1 schema, one statement each, so creating it runs inside one transaction.
_DDL: tuple[str, ...] = (
    # A consumed release never re-arms: kept apart from everything purge or erase touches.
    """CREATE TABLE consumed_releases (
        release_id TEXT PRIMARY KEY,
        epoch_id TEXT NOT NULL,
        consumed_at TEXT NOT NULL
    )""",
    """CREATE TABLE epochs (
        seq INTEGER PRIMARY KEY,
        epoch_id TEXT NOT NULL UNIQUE,
        phase TEXT NOT NULL,
        version INTEGER NOT NULL,
        routing_salt TEXT NOT NULL,
        policy_digest TEXT NOT NULL,
        release_id TEXT NOT NULL,
        phase_started_at TEXT NOT NULL,
        armed_at TEXT NOT NULL,
        live INTEGER NOT NULL
    )""",
    # At most one epoch is live, whatever a code path forgets to check.
    'CREATE UNIQUE INDEX epochs_one_live ON epochs (live) WHERE live = 1',
    """CREATE TABLE transitions (
        epoch_id TEXT NOT NULL,
        version INTEGER NOT NULL,
        from_phase TEXT NOT NULL,
        to_phase TEXT NOT NULL,
        cause TEXT NOT NULL,
        at TEXT NOT NULL,
        report_id TEXT,
        PRIMARY KEY (epoch_id, version)
    )""",
    """CREATE TABLE reports (
        report_id TEXT PRIMARY KEY,
        epoch_id TEXT NOT NULL,
        version INTEGER NOT NULL,
        metrics_json TEXT NOT NULL,
        frozen_at TEXT NOT NULL
    )""",
    """CREATE TABLE watermarks (
        epoch_id TEXT NOT NULL,
        source TEXT NOT NULL,
        position INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (epoch_id, source)
    )""",
    """CREATE TABLE gaps (
        epoch_id TEXT NOT NULL,
        reason TEXT NOT NULL,
        count INTEGER NOT NULL,
        PRIMARY KEY (epoch_id, reason)
    )""",
    """CREATE TABLE trials (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        epoch_id TEXT NOT NULL,
        phase_version INTEGER NOT NULL,
        write_op_id TEXT NOT NULL UNIQUE,
        project_id TEXT NOT NULL,
        bucket INTEGER NOT NULL,
        priority TEXT NOT NULL,
        state TEXT NOT NULL,
        work TEXT NOT NULL,
        offered_at TEXT NOT NULL,
        settled_at TEXT,
        stored_id TEXT,
        parent_id TEXT,
        parent_sha256 TEXT,
        child_sha256 TEXT,
        PRIMARY KEY (write_key, lifetime)
    )""",
    'CREATE INDEX trials_by_work ON trials (work, priority, offered_at)',
    'CREATE INDEX trials_by_state ON trials (state, offered_at)',
    # The only table holding note text; secure_delete zeroes it when a row goes.
    """CREATE TABLE trial_pairs (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        parent_id TEXT NOT NULL,
        child_id TEXT,
        parent_text TEXT NOT NULL,
        child_text TEXT NOT NULL,
        captured_at TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    'CREATE INDEX trial_pairs_by_parent ON trial_pairs (parent_id)',
    'CREATE INDEX trial_pairs_by_child ON trial_pairs (child_id)',
    'CREATE INDEX trial_pairs_by_captured ON trial_pairs (captured_at)',
)

REQUIRED_TABLES: frozenset[str] = frozenset(
    match.group(1)
    for statement in _DDL
    if (match := re.match(r'CREATE TABLE (\w+)', statement)) is not None
)

_EPOCH_COLUMNS = (
    'epoch_id, phase, version, routing_salt, policy_digest, release_id, phase_started_at, armed_at'
)


class UnavailableReason(StrEnum):
    CLOSED = 'closed'
    PERMISSIONS = 'permissions'
    SCHEMA_MISMATCH = 'schema_mismatch'
    BUSY = 'busy'
    TIMEOUT = 'timeout'
    STORAGE = 'storage'


class TriageStoreUnavailable(RuntimeError):
    """The store could not answer *operation*; the caller keeps baseline.

    The message carries the operation, the reason and the cause's class name
    only: never a cause's message or any stored value, so no note text can
    ride an error into a log.
    """

    def __init__(
        self, reason: UnavailableReason, operation: str, cause: BaseException | None = None,
    ) -> None:
        self.reason = reason
        self.operation = operation
        detail = '' if cause is None else f' ({type(cause).__name__})'
        super().__init__(f'triage store {operation}: {reason.value}{detail}')


def _stamp(at: datetime) -> str:
    """A fixed-width UTC instant, so stored instants compare and sort as text."""
    if at.tzinfo is None:
        raise ValueError('the triage store keeps aware instants only')
    return at.astimezone(UTC).isoformat(timespec='microseconds')


def _instant(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp)


def _epoch_state(row: aiosqlite.Row) -> EpochState:
    return EpochState(
        epoch_id=row['epoch_id'],
        phase=Phase(row['phase']),
        version=row['version'],
        routing_salt=row['routing_salt'],
        policy_digest=row['policy_digest'],
        release_id=row['release_id'],
        phase_started_at=_instant(row['phase_started_at']),
        armed_at=_instant(row['armed_at']),
    )


def _prepare_private_file(path: Path) -> None:
    """Create *path* owner-only, or refuse an existing one that is not.

    Blocking filesystem work: callers reach it through ``asyncio.to_thread``.
    An existing file is never re-permissioned, so a copied or tampered file is
    surfaced rather than adopted.
    """
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
        except FileExistsError:
            info = os.lstat(path)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_mode & 0o077
                or info.st_uid != os.geteuid()
            ):
                raise TriageStoreUnavailable(UnavailableReason.PERMISSIONS, 'open') from None
        else:
            os.close(fd)
    except PermissionError as exc:
        raise TriageStoreUnavailable(UnavailableReason.PERMISSIONS, 'open', exc) from exc
    except OSError as exc:
        raise TriageStoreUnavailable(UnavailableReason.STORAGE, 'open', exc) from exc


async def _ensure_schema(unit: aiosqlite.Connection) -> None:
    """Create the v1 schema in a fresh file, accept a complete v1 file, refuse anything else."""
    await unit.execute('BEGIN IMMEDIATE')
    version_rows = await unit.execute_fetchall('PRAGMA user_version')
    version = next(iter(version_rows))[0]
    tables = {
        row[0] for row in await unit.execute_fetchall(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        )
    }
    if version == 0 and not tables:
        for statement in _DDL:
            await unit.execute(statement)
        await unit.execute(f'PRAGMA user_version = {SCHEMA_VERSION}')
    elif version != SCHEMA_VERSION or not tables >= REQUIRED_TABLES:
        raise TriageStoreUnavailable(UnavailableReason.SCHEMA_MISMATCH, 'open')


async def _discard(conn: aiosqlite.Connection) -> None:
    """Close a half-open connection without displacing the failure that ended its open."""
    try:
        await conn.close()
    except Exception:
        conn.stop()


class TriageStore:
    """The rollout's one durable store. Construct, ``await open()``, and ``await close()`` at shutdown."""

    def __init__(
        self,
        db_path: Path,
        *,
        replay_window: timedelta,
        limits: TriageLimits | None = None,
        op_deadline_s: float = 5.0,
        busy_timeout_ms: int = 2000,
    ) -> None:
        if replay_window <= timedelta(0):
            raise ValueError('replay_window must be positive')
        self.db_path = db_path
        self._replay_window = replay_window
        self._limits = TriageLimits() if limits is None else limits
        self._op_deadline_s = op_deadline_s
        self._busy_timeout_ms = busy_timeout_ms
        self._access: AtomicConnection | None = None
        self._lifecycle = asyncio.Lock()

    @classmethod
    def in_data_dir(cls, data_dir: Path, **kwargs) -> TriageStore:
        """The store at ``<data_dir>/write_triage.db``; *data_dir* is the resolved data directory."""
        return cls(data_dir / STORE_FILENAME, **kwargs)

    @contextlib.asynccontextmanager
    async def _bounded(self, operation: str) -> AsyncIterator[None]:
        """Run one unit under the deadline, mapping its failures to :class:`TriageStoreUnavailable`."""
        try:
            async with asyncio.timeout(self._op_deadline_s):
                yield
        except TimeoutError as exc:
            raise TriageStoreUnavailable(UnavailableReason.TIMEOUT, operation, exc) from exc
        except sqlite3.OperationalError as exc:
            busy = exc.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            reason = UnavailableReason.BUSY if busy else UnavailableReason.STORAGE
            raise TriageStoreUnavailable(reason, operation, exc) from exc
        except sqlite3.Error as exc:
            raise TriageStoreUnavailable(UnavailableReason.STORAGE, operation, exc) from exc

    @contextlib.asynccontextmanager
    async def _unit(self, operation: str) -> AsyncIterator[AtomicConnection]:
        """The one way a public method reaches the file: refused when closed, bounded, mapped."""
        access = self._access
        if access is None:
            raise TriageStoreUnavailable(UnavailableReason.CLOSED, operation)
        async with self._bounded(operation):
            yield access

    async def open(self) -> None:
        """Create or open the file, apply the durability pragmas, and check the schema."""
        async with self._lifecycle:
            if self._access is not None:
                raise RuntimeError('TriageStore is already open')
            conn: aiosqlite.Connection | None = None
            try:
                async with self._bounded('open'):
                    await asyncio.to_thread(_prepare_private_file, self.db_path)
                    conn = await connect_daemon(self.db_path)
                    conn.row_factory = aiosqlite.Row
                    try:
                        await apply_full_durability_pragmas(
                            conn, busy_timeout_ms=self._busy_timeout_ms,
                        )
                    except RuntimeError as exc:
                        raise TriageStoreUnavailable(
                            UnavailableReason.STORAGE, 'open', exc,
                        ) from exc
                    await conn.execute('PRAGMA secure_delete = ON')
                    access = AtomicConnection(conn)
                    async with access.write() as unit:
                        await _ensure_schema(unit)
            except BaseException:
                if conn is not None:
                    await _discard(conn)
                raise
            self._access = access

    async def close(self) -> None:
        """Truncate the WAL best-effort and close. A second close, or a close before open, is a no-op."""
        async with self._lifecycle:
            access, self._access = self._access, None
            if access is not None:
                await access.close()

    async def current_epoch(self) -> EpochState | None:
        """The latest epoch, live or stopped; None before the first arm."""
        async with self._unit('current_epoch') as access:
            row = await access.read_one(
                f'SELECT {_EPOCH_COLUMNS} FROM epochs ORDER BY seq DESC LIMIT 1',
            )
        return None if row is None else _epoch_state(row)
