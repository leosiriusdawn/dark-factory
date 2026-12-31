"""The rollout controller's durable controls: one owner-only SQLite file, ``<data_dir>/write_triage_control.db``.

It holds the independent stop flag, sticky faults, heartbeats, the alert outbox
with its durable dedup keys, each epoch's freeze, the evaluation carry (cut,
refusal first-seen, prior ops), the commissioning first-seen of a release and
the restricted remediation ids. The records are in
``services/triage_controls.py``.

Why a file apart from ``write_triage.db``: PRD §6 makes losing the evidence
store a stop trigger, and a stop flag kept in the lost store could not be
latched. Arm (in ``services/triage_store.py``) and freeze (here) are therefore
not one unit; a live epoch with no freeze is read as an untrusted epoch and
stopped, so the gap fails safe. Operations: ``OPERATIONS.md`` §"Write-triage
rollout controller (PRD write-triage-shadow η)".

The mechanics are ``services/triage_store.py::TriageStore``'s: a private file,
the full-durability pragmas, one :class:`AtomicConnection`, and every public
call one bounded unit whose failure raises :class:`TriageControlUnavailable`.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import sqlite3
from collections.abc import AsyncIterator, Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

import aiosqlite
from shared.async_sqlite_base import (
    AtomicConnection,
    CheckpointResult,
    apply_full_durability_pragmas,
    connect_daemon,
)

from fused_memory.services.triage_controls import (
    AlertKind,
    AlertRecord,
    Beat,
    ControlFault,
    ControlRefusal,
    EpochFreeze,
    EvaluationCarry,
    FaultRecord,
    Pulse,
    StopFlag,
    StopLatch,
    StopReason,
    require_text_free,
)
from fused_memory.services.triage_evidence import TransitionCause
from fused_memory.services.triage_store import UnavailableReason
from fused_memory.utils.private_file import (
    PrivateFileFault,
    PrivateFileRefused,
    prepare_private_file,
)

CONTROL_FILENAME = 'write_triage_control.db'
SCHEMA_VERSION = 1

#: The most rows any one list read materialises.
MAX_PAGE = 256

_DDL: tuple[str, ...] = (
    """CREATE TABLE stops (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        epoch_id TEXT NOT NULL,
        cause TEXT NOT NULL,
        reason TEXT NOT NULL,
        at TEXT NOT NULL,
        report_id TEXT,
        standing INTEGER,
        cleared_at TEXT
    )""",
    'CREATE UNIQUE INDEX stops_one_standing ON stops (standing) WHERE standing = 1',
    """CREATE TABLE faults (
        epoch_id TEXT NOT NULL,
        fault TEXT NOT NULL,
        first_at TEXT NOT NULL,
        last_at TEXT NOT NULL,
        count INTEGER NOT NULL,
        PRIMARY KEY (epoch_id, fault)
    )""",
    'CREATE TABLE beats (pulse TEXT PRIMARY KEY, at TEXT NOT NULL, detail TEXT NOT NULL)',
    """CREATE TABLE alerts (
        dedup_key TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        epoch_id TEXT,
        report_id TEXT,
        enqueued_at TEXT NOT NULL,
        next_attempt_at TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        escalation_id TEXT,
        delivered_at TEXT,
        reminded_at TEXT,
        resolved_at TEXT,
        facts TEXT NOT NULL DEFAULT '{}'
    )""",
    'CREATE INDEX alerts_due ON alerts (next_attempt_at) WHERE delivered_at IS NULL',
    'CREATE INDEX alerts_standing ON alerts (delivered_at) WHERE resolved_at IS NULL',
    'CREATE TABLE freezes (epoch_id TEXT PRIMARY KEY, record TEXT NOT NULL, frozen_at TEXT NOT NULL)',
    """CREATE TABLE cuts (
        epoch_id TEXT NOT NULL,
        phase_version INTEGER NOT NULL,
        cut TEXT NOT NULL,
        PRIMARY KEY (epoch_id, phase_version)
    )""",
    """CREATE TABLE carry_refusals (
        epoch_id TEXT NOT NULL,
        refusal TEXT NOT NULL,
        first_seen TEXT NOT NULL,
        PRIMARY KEY (epoch_id, refusal)
    )""",
    """CREATE TABLE carry_ops (
        epoch_id TEXT NOT NULL,
        op_id TEXT NOT NULL,
        record TEXT NOT NULL,
        PRIMARY KEY (epoch_id, op_id)
    )""",
    """CREATE TABLE remediation (
        report_id TEXT NOT NULL,
        op_id TEXT NOT NULL,
        recorded_at TEXT NOT NULL,
        PRIMARY KEY (report_id, op_id)
    )""",
    'CREATE TABLE releases (release_id TEXT PRIMARY KEY, first_seen TEXT NOT NULL)',
)
REQUIRED_TABLES = frozenset({
    'stops', 'faults', 'beats', 'alerts', 'freezes', 'cuts', 'carry_refusals', 'carry_ops',
    'remediation', 'releases',
})

_STOP_COLUMNS = 'epoch_id, cause, reason, at, report_id'
_ALERT_COLUMNS = (
    'dedup_key, kind, epoch_id, report_id, enqueued_at, next_attempt_at, attempts, last_error,'
    ' escalation_id, delivered_at, reminded_at, resolved_at, facts'
)


class TriageControlUnavailable(RuntimeError):
    """The control store could not answer *operation*; the caller withholds authority.

    The message carries the operation, the reason and the cause's class name only.
    """

    def __init__(
        self, reason: UnavailableReason, operation: str, cause: BaseException | None = None,
    ) -> None:
        self.reason = reason
        self.operation = operation
        detail = '' if cause is None else f' ({type(cause).__name__})'
        super().__init__(f'triage control store {operation}: {reason.value}{detail}')


def _stamp(at: datetime) -> str:
    """A fixed-width UTC instant, so stored instants compare and sort as text."""
    if at.tzinfo is None:
        raise ValueError('the triage control store keeps aware instants only')
    return at.astimezone(UTC).isoformat(timespec='microseconds')


def _instant(stamp: str | None) -> datetime | None:
    return None if stamp is None else datetime.fromisoformat(stamp)


def _at(stamp: str) -> datetime:
    return datetime.fromisoformat(stamp)


def _page(limit: int) -> int:
    if not 1 <= limit <= MAX_PAGE:
        raise ValueError(f'limit must be within 1..{MAX_PAGE}')
    return limit


def _stop_flag(row: aiosqlite.Row) -> StopFlag:
    return StopFlag(
        epoch_id=row['epoch_id'],
        cause=TransitionCause(row['cause']),
        reason=StopReason(row['reason']),
        at=_at(row['at']),
        report_id=row['report_id'],
    )


def _fault_record(row: aiosqlite.Row) -> FaultRecord:
    return FaultRecord(
        fault=ControlFault(row['fault']),
        epoch_id=row['epoch_id'],
        first_at=_at(row['first_at']),
        last_at=_at(row['last_at']),
        count=row['count'],
    )


def _alert_record(row: aiosqlite.Row) -> AlertRecord:
    return AlertRecord(
        dedup_key=row['dedup_key'],
        kind=AlertKind(row['kind']),
        epoch_id=row['epoch_id'],
        report_id=row['report_id'],
        enqueued_at=_at(row['enqueued_at']),
        next_attempt_at=_at(row['next_attempt_at']),
        attempts=row['attempts'],
        last_error=row['last_error'],
        escalation_id=row['escalation_id'],
        delivered_at=_instant(row['delivered_at']),
        reminded_at=_instant(row['reminded_at']),
        resolved_at=_instant(row['resolved_at']),
        facts=MappingProxyType(json.loads(row['facts'])),
    )


async def _first(unit: aiosqlite.Connection, sql: str, params: tuple) -> aiosqlite.Row | None:
    rows = list(await unit.execute_fetchall(sql, params))
    return rows[0] if rows else None


async def _standing_stop(unit: aiosqlite.Connection) -> aiosqlite.Row | None:
    return await _first(unit, f'SELECT {_STOP_COLUMNS} FROM stops WHERE standing = 1', ())


def _prepare_private_file(path: Path) -> None:
    try:
        prepare_private_file(path)
    except PrivateFileRefused as refused:
        reason = (
            UnavailableReason.PERMISSIONS
            if refused.kind is PrivateFileFault.PERMISSIONS
            else UnavailableReason.STORAGE
        )
        raise TriageControlUnavailable(reason, 'open', refused.__cause__) from refused


async def _ensure_schema(unit: aiosqlite.Connection) -> None:
    """Create the schema in a fresh file, accept a complete file of this version, refuse anything else."""
    await unit.execute('BEGIN IMMEDIATE')
    version = next(iter(await unit.execute_fetchall('PRAGMA user_version')))[0]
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
        raise TriageControlUnavailable(UnavailableReason.SCHEMA_MISMATCH, 'open')


async def _discard(conn: aiosqlite.Connection) -> None:
    try:
        await conn.close()
    except Exception:
        conn.stop()


class TriageControlStore:
    """The controller's one control store. Construct, ``await open()``, and ``await close()`` at shutdown."""

    def __init__(self, db_path: Path, *, op_deadline_s: float = 5.0, busy_timeout_ms: int = 2000) -> None:
        self.db_path = db_path
        self._op_deadline_s = op_deadline_s
        self._busy_timeout_ms = busy_timeout_ms
        self._access: AtomicConnection | None = None
        self._lifecycle = asyncio.Lock()

    @classmethod
    def in_data_dir(cls, data_dir: Path, **kwargs) -> TriageControlStore:
        """The store at ``<data_dir>/write_triage_control.db``."""
        return cls(data_dir / CONTROL_FILENAME, **kwargs)

    # -- mechanics ---------------------------------------------------------

    @contextlib.asynccontextmanager
    async def _bounded(self, operation: str) -> AsyncIterator[None]:
        try:
            async with asyncio.timeout(self._op_deadline_s):
                yield
        except TimeoutError as exc:
            raise TriageControlUnavailable(UnavailableReason.TIMEOUT, operation, exc) from exc
        except sqlite3.OperationalError as exc:
            busy = exc.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
            reason = UnavailableReason.BUSY if busy else UnavailableReason.STORAGE
            raise TriageControlUnavailable(reason, operation, exc) from exc
        except sqlite3.Error as exc:
            raise TriageControlUnavailable(UnavailableReason.STORAGE, operation, exc) from exc

    @contextlib.asynccontextmanager
    async def _write(self, operation: str) -> AsyncIterator[aiosqlite.Connection]:
        """One unit, refused as CLOSED when a close was asked for before the unit held the connection."""
        access = self._access
        if access is None:
            raise TriageControlUnavailable(UnavailableReason.CLOSED, operation)
        async with self._bounded(operation), access.write() as unit:
            if self._access is not access:
                raise TriageControlUnavailable(UnavailableReason.CLOSED, operation)
            yield unit

    async def open(self) -> None:
        """Create or open the file, apply the durability pragmas, and check the schema."""
        async with self._lifecycle:
            if self._access is not None:
                raise RuntimeError('TriageControlStore is already open')
            conn: aiosqlite.Connection | None = None
            try:
                async with self._bounded('open'):
                    await asyncio.to_thread(_prepare_private_file, self.db_path)
                    conn = await connect_daemon(self.db_path)
                    conn.row_factory = aiosqlite.Row
                    try:
                        await apply_full_durability_pragmas(conn, busy_timeout_ms=self._busy_timeout_ms)
                    except RuntimeError as exc:
                        raise TriageControlUnavailable(UnavailableReason.STORAGE, 'open', exc) from exc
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

    async def checkpoint(self) -> CheckpointResult:
        return await AtomicConnection.checkpoint_or_unavailable(self._access)

    # -- the independent stop flag -----------------------------------------

    async def stop_flag(self) -> StopFlag | None:
        """The standing stop, or None."""
        async with self._write('stop_flag') as unit:
            row = await _standing_stop(unit)
        return None if row is None else _stop_flag(row)

    async def latch_stop(self, flag: StopFlag) -> StopLatch:
        """Latch *flag*, unless a stop already stands: then that one is kept and reported."""
        async with self._write('latch_stop') as unit:
            row = await _standing_stop(unit)
            if row is not None:
                return StopLatch(latched=False, flag=_stop_flag(row))
            await unit.execute(
                f'INSERT INTO stops ({_STOP_COLUMNS}, standing) VALUES (?, ?, ?, ?, ?, 1)',
                (flag.epoch_id, flag.cause.value, flag.reason.value, _stamp(flag.at), flag.report_id),
            )
        return StopLatch(latched=True, flag=flag)

    async def clear_stop(self, expected_epoch_id: str, *, at: datetime) -> ControlRefusal | None:
        """Clear the standing stop only when it was latched for *expected_epoch_id*; None when cleared."""
        async with self._write('clear_stop') as unit:
            row = await _standing_stop(unit)
            if row is None:
                return ControlRefusal.NOT_LATCHED
            if row['epoch_id'] != expected_epoch_id:
                return ControlRefusal.STALE_EPOCH
            await unit.execute(
                'UPDATE stops SET standing = NULL, cleared_at = ? WHERE standing = 1', (_stamp(at),),
            )
        return None

    # -- sticky faults -----------------------------------------------------

    async def latch_fault(self, fault: ControlFault, epoch_id: str, *, at: datetime) -> FaultRecord:
        """Latch *fault* for *epoch_id*, keeping its first instant and counting each repeat."""
        stamp = _stamp(at)
        async with self._write('latch_fault') as unit:
            await unit.execute(
                'INSERT INTO faults (epoch_id, fault, first_at, last_at, count) VALUES (?, ?, ?, ?, 1)'
                ' ON CONFLICT (epoch_id, fault) DO UPDATE SET last_at = excluded.last_at, count = count + 1',
                (epoch_id, fault.value, stamp, stamp),
            )
            row = await _first(
                unit, 'SELECT * FROM faults WHERE epoch_id = ? AND fault = ?', (epoch_id, fault.value),
            )
        assert row is not None
        return _fault_record(row)

    async def faults(self, epoch_id: str) -> tuple[FaultRecord, ...]:
        async with self._write('faults') as unit:
            rows = await unit.execute_fetchall(
                'SELECT * FROM faults WHERE epoch_id = ? ORDER BY first_at, fault', (epoch_id,),
            )
        return tuple(_fault_record(row) for row in rows)

    # -- heartbeats --------------------------------------------------------

    async def beat(self, pulse: Pulse, *, at: datetime, detail: Mapping[str, Any]) -> None:
        """Record *pulse*'s latest beat; ValueError when *detail* holds text."""
        payload = json.dumps(require_text_free(detail), sort_keys=True)
        async with self._write('beat') as unit:
            await unit.execute(
                'INSERT INTO beats (pulse, at, detail) VALUES (?, ?, ?)'
                ' ON CONFLICT (pulse) DO UPDATE SET at = excluded.at, detail = excluded.detail',
                (pulse.value, _stamp(at), payload),
            )

    async def beats(self) -> Mapping[Pulse, Beat]:
        async with self._write('beats') as unit:
            rows = await unit.execute_fetchall('SELECT pulse, at, detail FROM beats')
        return MappingProxyType({
            Pulse(row['pulse']): Beat(
                pulse=Pulse(row['pulse']), at=_at(row['at']),
                detail=MappingProxyType(json.loads(row['detail'])),
            )
            for row in rows
        })

    # -- the alert outbox --------------------------------------------------

    async def enqueue_alert(
        self,
        dedup_key: str,
        kind: AlertKind,
        epoch_id: str | None,
        report_id: str | None,
        *,
        at: datetime,
        facts: Mapping[str, Any] | None = None,
    ) -> bool:
        """Enqueue one alert with its text-free *facts*; False, changing nothing, when *dedup_key* was enqueued before."""
        stamp = _stamp(at)
        payload = json.dumps(require_text_free(facts or {}), sort_keys=True)
        async with self._write('enqueue_alert') as unit:
            cursor = await unit.execute(
                'INSERT INTO alerts (dedup_key, kind, epoch_id, report_id, enqueued_at, next_attempt_at, facts)'
                ' VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (dedup_key) DO NOTHING',
                (dedup_key, kind.value, epoch_id, report_id, stamp, stamp, payload),
            )
            return cursor.rowcount == 1

    async def reminders_due(self, delivered_before: datetime, *, limit: int) -> tuple[AlertRecord, ...]:
        """Delivered, unresolved alerts last filed or reminded at or before *delivered_before*, at most *limit*."""
        async with self._write('reminders_due') as unit:
            rows = await unit.execute_fetchall(
                f'SELECT {_ALERT_COLUMNS} FROM alerts WHERE delivered_at IS NOT NULL AND resolved_at IS NULL'
                ' AND COALESCE(reminded_at, delivered_at) <= ? ORDER BY delivered_at, dedup_key LIMIT ?',
                (_stamp(delivered_before), _page(limit)),
            )
        return tuple(_alert_record(row) for row in rows)

    async def record_reminder(
        self, dedup_key: str, *, at: datetime, escalation_id: str | None = None, error_class: str | None = None,
    ) -> None:
        """Stamp one reminder attempt at *at*, filed or not, so the next waits a whole reminder period."""
        async with self._write('record_reminder') as unit:
            await unit.execute(
                'UPDATE alerts SET reminded_at = ?, last_error = ?,'
                ' escalation_id = COALESCE(?, escalation_id) WHERE dedup_key = ?',
                (_stamp(at), error_class, escalation_id, dedup_key),
            )

    async def resolve_alert(self, dedup_key: str, *, at: datetime) -> None:
        """The incident behind *dedup_key* no longer stands: it is never reminded again."""
        async with self._write('resolve_alert') as unit:
            await unit.execute(
                'UPDATE alerts SET resolved_at = COALESCE(resolved_at, ?) WHERE dedup_key = ?',
                (_stamp(at), dedup_key),
            )

    async def due_alerts(self, now: datetime, *, limit: int) -> tuple[AlertRecord, ...]:
        """Undelivered alerts whose next attempt is due, earliest first, at most *limit*."""
        async with self._write('due_alerts') as unit:
            rows = await unit.execute_fetchall(
                f'SELECT {_ALERT_COLUMNS} FROM alerts WHERE delivered_at IS NULL AND next_attempt_at <= ?'
                ' ORDER BY next_attempt_at, dedup_key LIMIT ?',
                (_stamp(now), _page(limit)),
            )
        return tuple(_alert_record(row) for row in rows)

    async def alerts(self, *, limit: int) -> tuple[AlertRecord, ...]:
        """The most recently enqueued alerts, delivered or not, at most *limit*."""
        async with self._write('alerts') as unit:
            rows = await unit.execute_fetchall(
                f'SELECT {_ALERT_COLUMNS} FROM alerts ORDER BY enqueued_at DESC, dedup_key LIMIT ?',
                (_page(limit),),
            )
        return tuple(_alert_record(row) for row in rows)

    async def record_attempt(
        self,
        dedup_key: str,
        *,
        at: datetime,
        escalation_id: str | None = None,
        error_class: str | None = None,
        next_attempt_at: datetime | None = None,
    ) -> None:
        """Count one delivery attempt: an *escalation_id* marks it delivered at *at*."""
        delivered = None if escalation_id is None else _stamp(at)
        following = None if next_attempt_at is None else _stamp(next_attempt_at)
        async with self._write('record_attempt') as unit:
            await unit.execute(
                'UPDATE alerts SET attempts = attempts + 1, last_error = ?,'
                ' escalation_id = COALESCE(?, escalation_id), delivered_at = COALESCE(?, delivered_at),'
                ' next_attempt_at = COALESCE(?, next_attempt_at) WHERE dedup_key = ?',
                (error_class, escalation_id, delivered, following, dedup_key),
            )

    # -- the epoch freeze --------------------------------------------------

    async def write_freeze(self, epoch_id: str, freeze: EpochFreeze, *, at: datetime) -> ControlRefusal | None:
        """Write *epoch_id*'s freeze once; the same freeze again is a no-op, another is refused."""
        record = json.dumps(freeze.as_record(), sort_keys=True)
        async with self._write('write_freeze') as unit:
            row = await _first(unit, 'SELECT record FROM freezes WHERE epoch_id = ?', (epoch_id,))
            if row is not None:
                return None if row['record'] == record else ControlRefusal.FREEZE_CONFLICT
            await unit.execute(
                'INSERT INTO freezes (epoch_id, record, frozen_at) VALUES (?, ?, ?)',
                (epoch_id, record, _stamp(at)),
            )
        return None

    async def freeze(self, epoch_id: str) -> EpochFreeze | None:
        async with self._write('freeze') as unit:
            row = await _first(unit, 'SELECT record FROM freezes WHERE epoch_id = ?', (epoch_id,))
        return None if row is None else EpochFreeze.from_record(json.loads(row['record']))

    async def project_scope(self, epoch_id: str) -> frozenset[str] | None:
        """The projects *epoch_id* was frozen over; None when it has no freeze."""
        freeze = await self.freeze(epoch_id)
        return None if freeze is None else freeze.project_scope

    # -- the evaluation carry ----------------------------------------------

    async def save_cut(self, epoch_id: str, phase_version: int, cut: datetime) -> datetime:
        """Persist the phase's cut once and answer the one that stands; a later cut never slides it."""
        async with self._write('save_cut') as unit:
            await unit.execute(
                'INSERT INTO cuts (epoch_id, phase_version, cut) VALUES (?, ?, ?)'
                ' ON CONFLICT (epoch_id, phase_version) DO NOTHING',
                (epoch_id, phase_version, _stamp(cut)),
            )
            row = await _first(
                unit, 'SELECT cut FROM cuts WHERE epoch_id = ? AND phase_version = ?', (epoch_id, phase_version),
            )
        assert row is not None
        return _at(row['cut'])

    async def save_carry(
        self, epoch_id: str, *, refusals: Mapping[str, datetime], ops: Iterable[Mapping[str, Any]],
    ) -> None:
        """Replace *epoch_id*'s refusal first-seen and prior ops in one unit."""
        op_rows = [(epoch_id, record['op_id'], json.dumps(record, sort_keys=True)) for record in ops]
        refusal_rows = [(epoch_id, refusal, _stamp(seen)) for refusal, seen in refusals.items()]
        async with self._write('save_carry') as unit:
            await unit.execute('DELETE FROM carry_refusals WHERE epoch_id = ?', (epoch_id,))
            await unit.execute('DELETE FROM carry_ops WHERE epoch_id = ?', (epoch_id,))
            await unit.executemany(
                'INSERT INTO carry_refusals (epoch_id, refusal, first_seen) VALUES (?, ?, ?)', refusal_rows,
            )
            await unit.executemany(
                'INSERT INTO carry_ops (epoch_id, op_id, record) VALUES (?, ?, ?)', op_rows,
            )

    async def carry(self, epoch_id: str, phase_version: int) -> EvaluationCarry:
        """The carry an evaluation of *epoch_id* at *phase_version* starts from, read as one unit."""
        async with self._write('carry') as unit:
            cut = await _first(
                unit, 'SELECT cut FROM cuts WHERE epoch_id = ? AND phase_version = ?', (epoch_id, phase_version),
            )
            refusals = await unit.execute_fetchall(
                'SELECT refusal, first_seen FROM carry_refusals WHERE epoch_id = ?', (epoch_id,),
            )
            ops = await unit.execute_fetchall(
                'SELECT record FROM carry_ops WHERE epoch_id = ? ORDER BY op_id', (epoch_id,),
            )
        return EvaluationCarry(
            epoch_id=epoch_id,
            phase_version=phase_version,
            cut=None if cut is None else _at(cut['cut']),
            refusals=MappingProxyType({row['refusal']: _at(row['first_seen']) for row in refusals}),
            ops=tuple(json.loads(row['record']) for row in ops),
        )

    # -- releases and remediation -----------------------------------------

    async def note_release(self, release_id: str, *, at: datetime) -> datetime:
        """When *release_id* was first seen by this store; the first call sets it."""
        async with self._write('note_release') as unit:
            await unit.execute(
                'INSERT INTO releases (release_id, first_seen) VALUES (?, ?) ON CONFLICT DO NOTHING',
                (release_id, _stamp(at)),
            )
            row = await _first(unit, 'SELECT first_seen FROM releases WHERE release_id = ?', (release_id,))
        assert row is not None
        return _at(row['first_seen'])

    async def release_first_seen(self, release_id: str) -> datetime | None:
        """When *release_id* was first seen, or None; reads without recording a sighting."""
        async with self._write('release_first_seen') as unit:
            row = await _first(unit, 'SELECT first_seen FROM releases WHERE release_id = ?', (release_id,))
        return None if row is None else _at(row['first_seen'])

    async def record_remediation(self, report_id: str, op_ids: Iterable[str], *, at: datetime) -> int:
        """Keep *op_ids* behind *report_id* (access-controlled, never alerted); answers how many it holds."""
        stamp = _stamp(at)
        async with self._write('record_remediation') as unit:
            await unit.executemany(
                'INSERT INTO remediation (report_id, op_id, recorded_at) VALUES (?, ?, ?)'
                ' ON CONFLICT DO NOTHING',
                [(report_id, op_id, stamp) for op_id in dict.fromkeys(op_ids)],
            )
            row = await _first(unit, 'SELECT COUNT(*) AS n FROM remediation WHERE report_id = ?', (report_id,))
        assert row is not None
        return row['n']

    async def remediation(self, report_id: str, *, limit: int) -> tuple[str, ...]:
        async with self._write('remediation') as unit:
            rows = await unit.execute_fetchall(
                'SELECT op_id FROM remediation WHERE report_id = ? ORDER BY op_id LIMIT ?',
                (report_id, _page(limit)),
            )
        return tuple(row['op_id'] for row in rows)

    async def remediation_count(self, report_id: str) -> int:
        async with self._write('remediation_count') as unit:
            row = await _first(unit, 'SELECT COUNT(*) AS n FROM remediation WHERE report_id = ?', (report_id,))
        return 0 if row is None else row['n']
