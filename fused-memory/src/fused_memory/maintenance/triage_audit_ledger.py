"""The write-triage audit's own durable state: text-free and owner-only (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

One SQLite file, ``<data_dir>/write_triage_audit.db``, holds what the audit
needs to survive a restart and nothing else:

* receipts (``audit_items``): each (epoch, item, reader, question) once, with
  when it was first seen, when it is due and its :class:`ItemState`; a key
  past ``pending_capacity`` OPEN receipts of the epoch is held as a SHED
  receipt and counted as an ``AUDIT_SHED`` gap until it is enrolled or
  withdrawn (a run's shed events are counted in its heartbeat), and only a
  held (OPEN or ANSWERED) key is ever asked; an OPEN or SHED receipt whose
  member left the membership is WITHDRAWN, freeing its place, and is reopened
  if the member returns;
* readings (``audit_readings``): every outcome's text-free record
  (``triage_readers.ReaderOutcome.as_record``) with the rendering digest it
  answered; only a fault-free outcome answers an item, and at
  ``answer_fault_limit`` answer faults (``triage_readers.ANSWER_FAULTS``) a
  receipt is EXHAUSTED: never asked again, its earlier answer kept. A
  route fault never exhausts a receipt;
* the daily call budget (``audit_calls``), per UTC day across both readers;
* reader route health (``reader_routes``): back-off and the failure latch; a
  plan cap backs a route off without counting toward the latch;
* run heartbeats (``audit_runs``), so a scheduler can tell a dead audit lane
  from an idle one;
* reader proofs (``reader_proofs``): when each reader last answered every
  synthetic question of one baseline run of an epoch. A proof is never a
  receipt or a reading, so no queue, fault or reading count holds one.

No pair text is ever written: the note texts stay in ``write_triage.db``, whose
erasure and purge paths own them. Hence ``secure_delete`` is off here.

Synchronous ``sqlite3``; every public call is one transaction, and the async
audit reaches it through ``asyncio.to_thread``. A storage, permission or schema
failure raises :class:`AuditLedgerUnavailable`.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final

from shared.async_sqlite_base import CheckpointResult
from shared.sqlite_sync_base import apply_full_durability_pragmas_sync

from fused_memory.config.triage_audit import TriageAuditConfig
from fused_memory.maintenance.triage_readers import (
    ANSWER_FAULTS,
    Question,
    ReaderFault,
    ReaderId,
    ReaderOutcome,
)
from fused_memory.utils.private_file import (
    PrivateFileFault,
    PrivateFileRefused,
    prepare_private_file,
)

__all__ = [
    'AUDIT_LEDGER_FILENAME',
    'SCHEMA_VERSION',
    'AuditKey',
    'AuditLedger',
    'AuditLedgerFault',
    'AuditLedgerUnavailable',
    'DueItem',
    'EnrollReport',
    'GapKind',
    'ItemState',
    'QueueSummary',
    'RouteHealth',
    'RouteState',
    'RunOutcome',
    'RunRecord',
    'StoredReading',
    'ledger_path',
]

AUDIT_LEDGER_FILENAME: Final = 'write_triage_audit.db'
SCHEMA_VERSION: Final = 2

_BUSY_TIMEOUT_MS: Final = 5000

#: What version 2 adds (task 15672).
_READER_PROOFS: Final = """
CREATE TABLE reader_proofs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_id TEXT NOT NULL,
    reader TEXT NOT NULL,
    at TEXT NOT NULL,
    UNIQUE (epoch_id, reader)
);
"""

_SCHEMA: Final = """
CREATE TABLE audit_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    epoch_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    reader TEXT NOT NULL,
    question TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    due_by TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'open',
    UNIQUE (epoch_id, item_id, reader, question)
);
CREATE INDEX audit_items_state ON audit_items (epoch_id, state);
CREATE TABLE audit_readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    item_row INTEGER NOT NULL REFERENCES audit_items (id),
    rendering_digest TEXT,
    fault TEXT,
    record TEXT NOT NULL,
    at TEXT NOT NULL
);
CREATE INDEX audit_readings_item ON audit_readings (item_row, fault);
CREATE TABLE audit_calls (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    day TEXT NOT NULL,
    reader TEXT NOT NULL,
    calls INTEGER NOT NULL,
    UNIQUE (day, reader)
);
CREATE TABLE reader_routes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    reader TEXT NOT NULL UNIQUE,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    backing_off_until TEXT,
    latched_at TEXT,
    last_fault TEXT,
    last_success_at TEXT
);
CREATE TABLE audit_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    outcome TEXT,
    counts TEXT
);
""" + _READER_PROOFS


class AuditLedgerFault(StrEnum):
    PERMISSIONS = 'permissions'
    SCHEMA_MISMATCH = 'schema_mismatch'
    STORAGE = 'storage'


class AuditLedgerUnavailable(RuntimeError):
    """The ledger cannot be used; *reason* says why. The message never carries record content."""

    def __init__(self, reason: AuditLedgerFault, cause: BaseException | None = None) -> None:
        self.reason = reason
        detail = '' if cause is None else f' ({type(cause).__name__})'
        super().__init__(f'audit ledger: {reason.value}{detail}')


class RunOutcome(StrEnum):
    COMPLETED = 'completed'
    #: Nothing was due.
    IDLE = 'idle'
    #: ``triage_audit.enabled`` is False: no call was made.
    DISABLED = 'disabled'
    #: The run's wall deadline ended it.
    DEADLINE = 'deadline'
    #: The UTC day's call cap ended it.
    BUDGET_EXHAUSTED = 'budget_exhausted'
    #: A precondition refused the run (a route, the renderer, a ledger).
    REFUSED = 'refused'
    FAILED = 'failed'


class RouteState(StrEnum):
    OPEN = 'open'
    BACKING_OFF = 'backing_off'
    #: Too many consecutive failures: closed until a preflight clears it.
    LATCHED = 'latched'


class ItemState(StrEnum):
    """Where one receipt stands."""

    #: Enrolled and not yet answered: due.
    OPEN = 'open'
    #: A fault-free reading answered it.
    ANSWERED = 'answered'
    #: Answer faults reached ``answer_fault_limit``: no longer asked, left unresolved.
    EXHAUSTED = 'exhausted'
    #: Its member left the membership while it was open or shed: no longer due, its place freed.
    WITHDRAWN = 'withdrawn'
    #: Past ``pending_capacity`` when last enrolled: not held and never asked; reopened when there is room.
    SHED = 'shed'


#: Receipts whose key may be asked (again).
_HELD: Final = frozenset({ItemState.OPEN, ItemState.ANSWERED})
#: Receipts enrolment reopens to OPEN when there is room.
_REOPENABLE: Final = frozenset({ItemState.WITHDRAWN, ItemState.SHED})


class GapKind(StrEnum):
    #: Keys shed right now because ``pending_capacity`` was full: the epoch's SHED receipts.
    AUDIT_SHED = 'audit_shed'


@dataclass(frozen=True)
class AuditKey:
    """One question one reader is asked about one audit item."""

    item_id: str
    reader: ReaderId
    question: Question


@dataclass(frozen=True)
class EnrollReport:
    enrolled: int
    already: int
    shed: int
    #: The call's keys now held OPEN or ANSWERED: the only ones a run may ask.
    askable: frozenset[AuditKey] = frozenset()


@dataclass(frozen=True)
class DueItem:
    key: AuditKey
    first_seen_at: datetime
    due_by: datetime
    overdue: bool


@dataclass(frozen=True)
class QueueSummary:
    """One epoch's receipt queue, text-free."""

    due: int
    overdue: int
    overdue_items: frozenset[str]
    gaps: Mapping[GapKind, int]
    faults: Mapping[ReaderFault, int]
    exhausted: int
    withdrawn: int

    @classmethod
    def empty(cls) -> QueueSummary:
        """The queue of an epoch with no receipts: what ``status`` reports when no epoch is live."""
        return cls(due=0, overdue=0, overdue_items=frozenset(), gaps={}, faults={}, exhausted=0, withdrawn=0)

    def as_record(self) -> dict[str, Any]:
        """JSON-ready; the overdue item ids are left out."""
        return {
            'due': self.due,
            'overdue': self.overdue,
            'gaps': {kind.value: count for kind, count in self.gaps.items()},
            'faults': {fault.value: count for fault, count in self.faults.items()},
            'exhausted': self.exhausted,
            'withdrawn': self.withdrawn,
        }


@dataclass(frozen=True)
class StoredReading:
    """The latest fault-free answer to *key*, and the rendering it answered (``None`` for a pair question)."""

    key: AuditKey
    rendering_digest: str | None
    record: Mapping[str, Any]
    at: datetime


@dataclass(frozen=True)
class RouteHealth:
    reader: ReaderId
    state: RouteState
    consecutive_failures: int
    backing_off_until: datetime | None
    last_fault: ReaderFault | None


@dataclass(frozen=True)
class RunRecord:
    run_id: str
    started_at: datetime
    finished_at: datetime | None
    outcome: RunOutcome | None
    counts: Mapping[str, int]


def ledger_path(data_dir: Path) -> Path:
    """Where the audit ledger lives under *data_dir*."""
    return Path(data_dir) / AUDIT_LEDGER_FILENAME


def _stamp(at: datetime) -> str:
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError('audit ledger times must be timezone-aware')
    return at.astimezone(UTC).isoformat()


def _time(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _day(at: datetime) -> str:
    _stamp(at)
    return at.astimezone(UTC).date().isoformat()


def _key(row: sqlite3.Row) -> AuditKey:
    return AuditKey(row['item_id'], ReaderId(row['reader']), Question(row['question']))


def _steps_from(version: int, *, empty: bool) -> str:
    """The statements that bring a file at *version* to the current schema; any other file is a SCHEMA_MISMATCH."""
    if version == SCHEMA_VERSION:
        return ''
    if version == 1:
        return _READER_PROOFS
    if version == 0 and empty:
        return _SCHEMA
    raise AuditLedgerUnavailable(AuditLedgerFault.SCHEMA_MISMATCH)


def _due_items(rows: Iterable[sqlite3.Row], at: datetime) -> tuple[DueItem, ...]:
    return tuple(
        DueItem(
            key=_key(row),
            first_seen_at=_time(row['first_seen_at']),
            due_by=_time(row['due_by']),
            overdue=at > _time(row['due_by']),
        )
        for row in rows
    )


# The queue's definitions, one home each: the single-purpose reads and the
# locked ``queue_summary`` both run these on the connection they hold.

def _due_rows(conn: sqlite3.Connection, epoch_id: str, at: datetime) -> tuple[DueItem, ...]:
    """The epoch's OPEN receipts, oldest first; *overdue* past their ``due_by``."""
    return _due_items(conn.execute(
        'SELECT item_id, reader, question, first_seen_at, due_by FROM audit_items '
        'WHERE epoch_id = ? AND state = ? ORDER BY first_seen_at, id',
        (epoch_id, ItemState.OPEN.value),
    ).fetchall(), at)


def _gaps(by_state: Mapping[ItemState, int]) -> dict[GapKind, int]:
    """The evidence missing now, from the epoch's per-state receipt counts: one AUDIT_SHED gap per SHED receipt."""
    shed = by_state.get(ItemState.SHED, 0)
    return {GapKind.AUDIT_SHED: shed} if shed else {}


def _fault_totals(conn: sqlite3.Connection, epoch_id: str) -> dict[ReaderFault, int]:
    rows = conn.execute(
        'SELECT r.fault, COUNT(*) AS total FROM audit_readings r JOIN audit_items i ON i.id = r.item_row '
        'WHERE i.epoch_id = ? AND r.fault IS NOT NULL GROUP BY r.fault',
        (epoch_id,),
    ).fetchall()
    return {ReaderFault(row['fault']): row['total'] for row in rows}


def _state_totals(conn: sqlite3.Connection, epoch_id: str) -> dict[ItemState, int]:
    rows = conn.execute(
        'SELECT state, COUNT(*) AS total FROM audit_items WHERE epoch_id = ? GROUP BY state', (epoch_id,),
    ).fetchall()
    return {ItemState(row['state']): row['total'] for row in rows}


def _put_receipt(
    conn: sqlite3.Connection,
    epoch_id: str,
    key: AuditKey,
    found: sqlite3.Row | None,
    state: ItemState,
    *,
    stamp: str,
    due_by: str,
) -> None:
    """Hold *key* in *state*: insert its receipt, or move the *found* one (keeping its first_seen_at and due_by)."""
    if found is None:
        conn.execute(
            'INSERT INTO audit_items (epoch_id, item_id, reader, question, first_seen_at, due_by, state) '
            'VALUES (?, ?, ?, ?, ?, ?, ?)',
            (epoch_id, key.item_id, key.reader.value, key.question.value, stamp, due_by, state.value),
        )
    elif ItemState(found['state']) is not state:
        conn.execute('UPDATE audit_items SET state = ? WHERE id = ?', (state.value, found['id']))


class AuditLedger:
    """The audit's durable state at *path*; see the module docstring."""

    def __init__(self, path: Path, *, config: TriageAuditConfig) -> None:
        self.path = Path(path)
        self._config = config
        self._lock = threading.Lock()
        try:
            prepare_private_file(self.path)
        except PrivateFileRefused as exc:
            reason = (
                AuditLedgerFault.PERMISSIONS if exc.kind is PrivateFileFault.PERMISSIONS
                else AuditLedgerFault.STORAGE
            )
            raise AuditLedgerUnavailable(reason, exc) from exc
        try:
            conn = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False)
        except sqlite3.Error as exc:
            raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc
        try:
            conn.row_factory = sqlite3.Row
            apply_full_durability_pragmas_sync(conn, busy_timeout_ms=_BUSY_TIMEOUT_MS)
            conn.execute('PRAGMA secure_delete=OFF')
            conn.execute('PRAGMA foreign_keys=ON')
            self._conn = conn
            self._ensure_schema()
        except AuditLedgerUnavailable:
            conn.close()
            raise
        except (sqlite3.Error, RuntimeError) as exc:
            conn.close()
            raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def _ensure_schema(self) -> None:
        """Create the schema in an empty file or upgrade an older one, in one transaction; refuse any other file."""
        with self._unit() as conn:
            version = conn.execute('PRAGMA user_version').fetchone()[0]
            tables = conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'").fetchone()[0]
            steps = _steps_from(version, empty=not tables)
            if not steps:
                return
            for statement in steps.split(';'):
                if statement.strip():
                    conn.execute(statement)
            conn.execute(f'PRAGMA user_version = {SCHEMA_VERSION}')

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def checkpoint(self) -> CheckpointResult:
        """Truncate the WAL, outside any transaction; a closed ledger or a sqlite failure raises :class:`AuditLedgerUnavailable`."""
        with self._reading() as conn:
            return CheckpointResult.from_pragma_rows(
                conn.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchall(),
            )

    @contextlib.contextmanager
    def _unit(self) -> Iterator[sqlite3.Connection]:
        """One write transaction; a sqlite failure becomes :class:`AuditLedgerUnavailable`."""
        with self._lock:
            conn = self._conn
            try:
                conn.execute('BEGIN IMMEDIATE')
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc
            try:
                yield conn
            except BaseException:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute('ROLLBACK')
                raise
            try:
                conn.execute('COMMIT')
            except sqlite3.Error as exc:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute('ROLLBACK')
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def _read(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        """One read, outside any write transaction."""
        with self._reading() as conn:
            return conn.execute(sql, tuple(params)).fetchall()

    @contextlib.contextmanager
    def _reading(self) -> Iterator[sqlite3.Connection]:
        """The connection under the lock, outside any write transaction; a sqlite failure becomes :class:`AuditLedgerUnavailable`."""
        with self._lock:
            try:
                yield self._conn
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    # -- receipts ----------------------------------------------------------

    def enroll(self, epoch_id: str, keys: Iterable[AuditKey], *, at: datetime) -> EnrollReport:
        """Record each of *keys* once; past ``pending_capacity`` OPEN receipts of the epoch, shed and count the rest.

        A shed key is held as a SHED receipt (keeping its first_seen_at and
        due_by). A WITHDRAWN or SHED key is reopened when there is room, and
        shed otherwise.
        """
        stamp = _stamp(at)
        due_by = _stamp(at + timedelta(hours=self._config.receipt_deadline_hours))
        enrolled = already = shed = 0
        askable: set[AuditKey] = set()
        with self._unit() as conn:
            try:
                pending = conn.execute(
                    'SELECT COUNT(*) FROM audit_items WHERE epoch_id = ? AND state = ?',
                    (epoch_id, ItemState.OPEN.value),
                ).fetchone()[0]
                for key in dict.fromkeys(keys):
                    found = conn.execute(
                        'SELECT id, state FROM audit_items '
                        'WHERE epoch_id = ? AND item_id = ? AND reader = ? AND question = ?',
                        (epoch_id, key.item_id, key.reader.value, key.question.value),
                    ).fetchone()
                    state = None if found is None else ItemState(found['state'])
                    if state is not None and state not in _REOPENABLE:
                        already += 1
                        if state in _HELD:
                            askable.add(key)
                        continue
                    if pending >= self._config.pending_capacity:
                        shed += 1
                        _put_receipt(conn, epoch_id, key, found, ItemState.SHED, stamp=stamp, due_by=due_by)
                        continue
                    _put_receipt(conn, epoch_id, key, found, ItemState.OPEN, stamp=stamp, due_by=due_by)
                    pending += 1
                    enrolled += 1
                    askable.add(key)
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc
        return EnrollReport(enrolled=enrolled, already=already, shed=shed, askable=frozenset(askable))

    def withdraw(self, epoch_id: str, keep: Iterable[AuditKey], *, at: datetime) -> int:
        """Withdraw every OPEN or SHED receipt of *epoch_id* not in *keep*; how many were withdrawn."""
        _stamp(at)
        kept = {(key.item_id, key.reader.value, key.question.value) for key in keep}
        with self._unit() as conn:
            try:
                rows = conn.execute(
                    'SELECT id, item_id, reader, question FROM audit_items WHERE epoch_id = ? AND state IN (?, ?)',
                    (epoch_id, ItemState.OPEN.value, ItemState.SHED.value),
                ).fetchall()
                gone = [
                    (ItemState.WITHDRAWN.value, row['id']) for row in rows
                    if (row['item_id'], row['reader'], row['question']) not in kept
                ]
                conn.executemany('UPDATE audit_items SET state = ? WHERE id = ?', gone)
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc
        return len(gone)

    def due(self, epoch_id: str, *, at: datetime) -> tuple[DueItem, ...]:
        """The epoch's OPEN receipts, oldest first; *overdue* past their ``due_by``."""
        _stamp(at)
        with self._reading() as conn:
            return _due_rows(conn, epoch_id, at)

    def queue_summary(self, epoch_id: str, *, at: datetime) -> QueueSummary:
        """The epoch's due receipts, gaps, faults and per-state counts, in one locked read."""
        _stamp(at)
        with self._reading() as conn:
            due = _due_rows(conn, epoch_id, at)
            faults = _fault_totals(conn, epoch_id)
            by_state = _state_totals(conn, epoch_id)
        overdue = frozenset(item.key.item_id for item in due if item.overdue)
        return QueueSummary(
            due=len(due),
            overdue=sum(1 for item in due if item.overdue),
            overdue_items=overdue,
            gaps=_gaps(by_state),
            faults=faults,
            exhausted=by_state.get(ItemState.EXHAUSTED, 0),
            withdrawn=by_state.get(ItemState.WITHDRAWN, 0),
        )

    def gaps(self, epoch_id: str) -> Mapping[GapKind, int]:
        """The epoch's gaps now: one AUDIT_SHED gap per key currently shed."""
        with self._reading() as conn:
            return _gaps(_state_totals(conn, epoch_id))

    # -- readings ----------------------------------------------------------

    def record_reading(
        self,
        epoch_id: str,
        key: AuditKey,
        *,
        rendering_digest: str | None,
        outcome: ReaderOutcome,
        at: datetime,
    ) -> None:
        """Store *outcome*'s text-free record; a fault-free one answers the item.

        :class:`LookupError` when the key is not held (unenrolled, shed, withdrawn or exhausted).
        """
        stamp = _stamp(at)
        record = json.dumps(outcome.as_record(), sort_keys=True, ensure_ascii=False)
        fault = outcome.fault.value if outcome.fault is not None else None
        with self._unit() as conn:
            try:
                row = conn.execute(
                    'SELECT id, state FROM audit_items '
                    'WHERE epoch_id = ? AND item_id = ? AND reader = ? AND question = ?',
                    (epoch_id, key.item_id, key.reader.value, key.question.value),
                ).fetchone()
                if row is None or ItemState(row['state']) not in _HELD:
                    raise LookupError(f'no held audit item {key.item_id!r} for {key.reader.value}/{key.question.value}')
                conn.execute(
                    'INSERT INTO audit_readings (item_row, rendering_digest, fault, record, at) VALUES (?, ?, ?, ?, ?)',
                    (row['id'], rendering_digest, fault, record, stamp),
                )
                if fault is None:
                    conn.execute(
                        'UPDATE audit_items SET state = ? WHERE id = ?', (ItemState.ANSWERED.value, row['id']),
                    )
                elif outcome.fault in ANSWER_FAULTS:
                    answer_faults = sorted(f.value for f in ANSWER_FAULTS)
                    marks = ', '.join('?' * len(answer_faults))
                    count = conn.execute(
                        f'SELECT COUNT(*) FROM audit_readings WHERE item_row = ? AND fault IN ({marks})',
                        (row['id'], *answer_faults),
                    ).fetchone()[0]
                    if count >= self._config.answer_fault_limit:
                        conn.execute(
                            'UPDATE audit_items SET state = ? WHERE id = ?', (ItemState.EXHAUSTED.value, row['id']),
                        )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def readings(self, epoch_id: str) -> tuple[StoredReading, ...]:
        """The latest fault-free reading of each answered key of the epoch, in enrolment order."""
        rows = self._read(
            'SELECT i.item_id, i.reader, i.question, r.rendering_digest, r.record, r.at '
            'FROM audit_readings r JOIN audit_items i ON i.id = r.item_row '
            'WHERE i.epoch_id = ? AND r.fault IS NULL AND r.id = ('
            '  SELECT MAX(latest.id) FROM audit_readings latest '
            '  WHERE latest.item_row = r.item_row AND latest.fault IS NULL'
            ') ORDER BY i.id',
            (epoch_id,),
        )
        return tuple(
            StoredReading(
                key=_key(row),
                rendering_digest=row['rendering_digest'],
                record=MappingProxyType(json.loads(row['record'])),
                at=_time(row['at']),
            )
            for row in rows
        )

    def fault_counts(self, epoch_id: str) -> Mapping[ReaderFault, int]:
        with self._reading() as conn:
            return _fault_totals(conn, epoch_id)

    # -- the daily call budget ---------------------------------------------

    def calls_left(self, at: datetime) -> int:
        """Reader calls left in *at*'s UTC day, both readers together."""
        [row] = self._read('SELECT COALESCE(SUM(calls), 0) AS used FROM audit_calls WHERE day = ?', (_day(at),))
        return max(0, self._config.daily_call_cap - row['used'])

    def charge_call(self, reader: ReaderId, *, at: datetime) -> bool:
        """Charge one call to *at*'s UTC day; False, and nothing charged, when the day's cap is spent."""
        day = _day(at)
        with self._unit() as conn:
            try:
                used = conn.execute(
                    'SELECT COALESCE(SUM(calls), 0) FROM audit_calls WHERE day = ?', (day,),
                ).fetchone()[0]
                if used >= self._config.daily_call_cap:
                    return False
                conn.execute(
                    'INSERT INTO audit_calls (day, reader, calls) VALUES (?, ?, 1) '
                    'ON CONFLICT (day, reader) DO UPDATE SET calls = calls + 1',
                    (day, reader.value),
                )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc
        return True

    # -- reader route health -----------------------------------------------

    def _route_row(self, conn: sqlite3.Connection, reader: ReaderId) -> None:
        conn.execute('INSERT OR IGNORE INTO reader_routes (reader) VALUES (?)', (reader.value,))

    def record_fault(
        self, reader: ReaderId, fault: ReaderFault, *, retry_after: float | None, at: datetime,
    ) -> None:
        """One more consecutive failure; a THROTTLED fault backs off *retry_after* seconds; latch at the limit."""
        stamp = _stamp(at)
        backing_off_until = (
            _stamp(at + timedelta(seconds=retry_after))
            if fault is ReaderFault.THROTTLED and retry_after is not None else None
        )
        with self._unit() as conn:
            try:
                self._route_row(conn, reader)
                conn.execute(
                    'UPDATE reader_routes SET consecutive_failures = consecutive_failures + 1, last_fault = ?, '
                    'backing_off_until = COALESCE(?, backing_off_until) WHERE reader = ?',
                    (fault.value, backing_off_until, reader.value),
                )
                conn.execute(
                    'UPDATE reader_routes SET latched_at = COALESCE(latched_at, ?) '
                    'WHERE reader = ? AND consecutive_failures >= ?',
                    (stamp, reader.value, self._config.latch_after_failures),
                )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def record_plan_cap(self, reader: ReaderId, *, retry_after: float, at: datetime) -> None:
        """Back the plan-billed route off *retry_after* seconds from *at*.

        A plan cap is a back-off, never a failure toward the latch (Leo's rule,
        ``shared/src/shared/cli_invoke.py``): the consecutive failures and any
        latch are left as they were.
        """
        backing_off_until = _stamp(at + timedelta(seconds=retry_after))
        with self._unit() as conn:
            try:
                self._route_row(conn, reader)
                conn.execute(
                    'UPDATE reader_routes SET backing_off_until = ?, last_fault = ? WHERE reader = ?',
                    (backing_off_until, ReaderFault.PLAN_CAPPED.value, reader.value),
                )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def record_success(self, reader: ReaderId, *, at: datetime) -> None:
        """Reset the consecutive failures and any back-off; a latch stays until :meth:`clear_latch`."""
        stamp = _stamp(at)
        with self._unit() as conn:
            try:
                self._route_row(conn, reader)
                conn.execute(
                    'UPDATE reader_routes SET consecutive_failures = CASE WHEN latched_at IS NULL '
                    'THEN 0 ELSE consecutive_failures END, backing_off_until = NULL, last_success_at = ? '
                    'WHERE reader = ?',
                    (stamp, reader.value),
                )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def clear_latch(self, reader: ReaderId) -> None:
        """Re-open a latched route: a preflight call has just succeeded."""
        with self._unit() as conn:
            try:
                conn.execute(
                    'UPDATE reader_routes SET latched_at = NULL, consecutive_failures = 0, '
                    'backing_off_until = NULL WHERE reader = ?',
                    (reader.value,),
                )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def route_health(self, reader: ReaderId, *, at: datetime) -> RouteHealth:
        _stamp(at)
        rows = self._read(
            'SELECT consecutive_failures, backing_off_until, latched_at, last_fault FROM reader_routes '
            'WHERE reader = ?',
            (reader.value,),
        )
        if not rows:
            return RouteHealth(reader, RouteState.OPEN, 0, None, None)
        row = rows[0]
        until = _time(row['backing_off_until']) if row['backing_off_until'] else None
        if row['latched_at'] is not None:
            state = RouteState.LATCHED
        elif until is not None and until > at:
            state = RouteState.BACKING_OFF
        else:
            state = RouteState.OPEN
        return RouteHealth(
            reader=reader,
            state=state,
            consecutive_failures=row['consecutive_failures'],
            backing_off_until=until,
            last_fault=ReaderFault(row['last_fault']) if row['last_fault'] else None,
        )

    # -- reader proofs ------------------------------------------------------

    def record_reader_proof(self, epoch_id: str, reader: ReaderId, *, at: datetime) -> None:
        """*reader* answered every synthetic question in *epoch_id* at *at*; an earlier proof's time is replaced."""
        stamp = _stamp(at)
        with self._unit() as conn:
            try:
                conn.execute(
                    'INSERT INTO reader_proofs (epoch_id, reader, at) VALUES (?, ?, ?) '
                    'ON CONFLICT (epoch_id, reader) DO UPDATE SET at = excluded.at',
                    (epoch_id, reader.value, stamp),
                )
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def reader_proofs(self, epoch_id: str) -> Mapping[ReaderId, datetime]:
        """When each reader proven in *epoch_id* was last proven; an unproven one is absent."""
        rows = self._read('SELECT reader, at FROM reader_proofs WHERE epoch_id = ?', (epoch_id,))
        return {ReaderId(row['reader']): _time(row['at']) for row in rows}

    # -- run heartbeats -----------------------------------------------------

    def begin_run(self, run_id: str, *, at: datetime) -> None:
        stamp = _stamp(at)
        with self._unit() as conn:
            try:
                conn.execute('INSERT INTO audit_runs (run_id, started_at) VALUES (?, ?)', (run_id, stamp))
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc

    def finish_run(self, run_id: str, outcome: RunOutcome, counts: Mapping[str, int], *, at: datetime) -> None:
        """Close the unfinished run *run_id*; :class:`LookupError` when there is none."""
        stamp = _stamp(at)
        with self._unit() as conn:
            try:
                updated = conn.execute(
                    'UPDATE audit_runs SET finished_at = ?, outcome = ?, counts = ? '
                    'WHERE run_id = ? AND finished_at IS NULL',
                    (stamp, outcome.value, json.dumps(dict(counts), sort_keys=True), run_id),
                ).rowcount
            except sqlite3.Error as exc:
                raise AuditLedgerUnavailable(AuditLedgerFault.STORAGE, exc) from exc
            if updated != 1:
                raise LookupError(f'no unfinished audit run {run_id!r}')

    def last_runs(self, *, limit: int) -> tuple[RunRecord, ...]:
        """The newest *limit* runs, newest first; an unfinished one has no outcome."""
        rows = self._read(
            'SELECT run_id, started_at, finished_at, outcome, counts FROM audit_runs ORDER BY id DESC LIMIT ?',
            (limit,),
        )
        return tuple(
            RunRecord(
                run_id=row['run_id'],
                started_at=_time(row['started_at']),
                finished_at=_time(row['finished_at']) if row['finished_at'] else None,
                outcome=RunOutcome(row['outcome']) if row['outcome'] else None,
                counts=MappingProxyType(json.loads(row['counts']) if row['counts'] else {}),
            )
            for row in rows
        )
