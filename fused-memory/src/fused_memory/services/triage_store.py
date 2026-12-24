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
import dataclasses
import json
import operator
import re
import secrets
import sqlite3
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import NamedTuple

import aiosqlite
from shared.async_sqlite_base import (
    AtomicConnection,
    CheckpointResult,
    apply_full_durability_pragmas,
    connect_daemon,
)

from fused_memory.services.triage_evidence import (
    BARE_COUNT_GAPS,
    JOURNAL_AUDIT_GAPS,
    TRIAL_PHASES,
    UNENROLLED_GAPS,
    ArmRequest,
    EpochChange,
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    FrozenReport,
    GapReason,
    JournalAudit,
    JournalAuditResult,
    OfferOutcome,
    OfferResult,
    PendingTrial,
    Phase,
    PhaseChange,
    PurgeReport,
    Receipt,
    ReceiptState,
    SettleOutcome,
    SettleResult,
    Tally,
    TransitionCause,
    TransitionRefusal,
    TransitionRequest,
    TriageLimits,
    TrialEvidence,
    TrialKey,
    TrialOffer,
    TrialPair,
    TrialRecord,
    TrialState,
    WatermarkSource,
    WorkPriority,
    WorkState,
    may_transition,
    require_cause,
    require_gap_in,
)
from fused_memory.services.triage_observation import ObservedAction, ShadowVerdict, TrialMeasures
from fused_memory.utils.private_file import (
    PrivateFileFault,
    PrivateFileRefused,
    prepare_private_file,
)

STORE_FILENAME = 'write_triage.db'
SCHEMA_VERSION = 4

#: The most rows any one list read materialises.
MAX_PAGE = 256

#: The v4 schema (v1 plus the shadow's evidence, task 14596, as v2; v2 plus erased_pairs, task 14801, as v3;
#: v3 plus trials.related_earlier_id, task 15174), one
#: statement each, so creating it runs inside one transaction.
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
        linked_parent_id TEXT,
        related_earlier_id TEXT,
        PRIMARY KEY (write_key, lifetime)
    )""",
    'CREATE INDEX trials_by_work ON trials (work, priority, offered_at)',
    'CREATE INDEX trials_by_state ON trials (state, offered_at)',
    'CREATE INDEX trials_by_stored_id ON trials (stored_id)',
    # What the shadow measured at offer, and the candidate's verdict at finish:
    # ids, digests, enum values and numbers as validated JSON, never note text.
    """CREATE TABLE trial_measures (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        measures_json TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    """CREATE TABLE trial_verdicts (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        verdict_json TEXT NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    """CREATE TABLE tallies (
        epoch_id TEXT NOT NULL,
        tally TEXT NOT NULL,
        count INTEGER NOT NULL,
        PRIMARY KEY (epoch_id, tally)
    )""",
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
    # An erased memory id, remembered so a later offer or receipt naming it keeps no text.
    """CREATE TABLE erased_ids (
        memory_id TEXT PRIMARY KEY,
        erased_at TEXT NOT NULL
    )""",
    'CREATE INDEX erased_ids_by_time ON erased_ids (erased_at)',
    # Text-free: a trial whose pair text an erasure dropped or withheld, kept as long as the trial,
    # so an audit tells an erasure from a purge after the erased_ids tombstone is forgotten.
    """CREATE TABLE erased_pairs (
        write_key TEXT NOT NULL,
        lifetime INTEGER NOT NULL,
        PRIMARY KEY (write_key, lifetime)
    )""",
    # Text-free: a write that never became a trial (dropped, refused, or never offered at all),
    # so it is counted once, under its own reason.
    """CREATE TABLE unenrolled_offers (
        write_op_id TEXT PRIMARY KEY,
        epoch_id TEXT NOT NULL,
        reason TEXT NOT NULL,
        at TEXT NOT NULL
    )""",
)

REQUIRED_TABLES: frozenset[str] = frozenset(
    match.group(1)
    for statement in _DDL
    if (match := re.match(r'CREATE TABLE (\w+)', statement)) is not None
)

_EPOCH_COLUMNS = (
    'epoch_id, phase, version, routing_salt, policy_digest, release_id, phase_started_at, armed_at'
)
_LATEST_EPOCH = f'SELECT {_EPOCH_COLUMNS} FROM epochs ORDER BY seq DESC LIMIT 1'
_TRIAL_COLUMN_NAMES = (
    'write_key', 'lifetime', 'epoch_id', 'phase_version', 'write_op_id', 'project_id', 'bucket',
    'priority', 'state', 'work', 'offered_at', 'settled_at', 'stored_id', 'parent_id',
    'parent_sha256', 'child_sha256', 'linked_parent_id', 'related_earlier_id',
)
_TRIAL_COLUMNS = ', '.join(_TRIAL_COLUMN_NAMES)
_INSERT_TRIAL = (
    f'INSERT INTO trials ({_TRIAL_COLUMNS}) VALUES ({", ".join("?" for _ in _TRIAL_COLUMN_NAMES)})'
)
_TRIAL_JOIN_COLUMNS = ', '.join(f't.{name}' for name in _TRIAL_COLUMN_NAMES)
#: Live work first, then the oldest. Persisted enum values are taken from their enums, never spelled.
_WORK_ORDER = f"(t.priority = '{WorkPriority.LIVE.value}') DESC, t.offered_at, t.rowid"
_PENDING_COUNT = 'SELECT COUNT(*) AS n FROM trials WHERE work = ?'


class _Sealed:
    """Note text bound into a statement: SQLite stores the text, a repr shows none of it.

    The aiosqlite driver logs every call it queues at DEBUG, the statement's
    parameters included, so note text is only ever bound wrapped in this.
    """

    __slots__ = ('text',)

    def __init__(self, text: str) -> None:
        self.text = text

    def __repr__(self) -> str:
        return '<sealed note text>'


sqlite3.register_adapter(_Sealed, operator.attrgetter('text'))


class UnavailableReason(StrEnum):
    CLOSED = 'closed'
    PERMISSIONS = 'permissions'
    SCHEMA_MISMATCH = 'schema_mismatch'
    BUSY = 'busy'
    TIMEOUT = 'timeout'
    STORAGE = 'storage'

    @property
    def transient(self) -> bool:
        """May answer on a retry, because another writer holds the lock or the op deadline ran out."""
        return self in (UnavailableReason.BUSY, UnavailableReason.TIMEOUT)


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


def _phase_change(row: aiosqlite.Row) -> PhaseChange:
    return PhaseChange(
        epoch_id=row['epoch_id'],
        version=row['version'],
        from_phase=Phase(row['from_phase']),
        to_phase=Phase(row['to_phase']),
        cause=TransitionCause(row['cause']),
        at=_instant(row['at']),
        report_id=row['report_id'],
    )


def _optional_instant(stamp: str | None) -> datetime | None:
    return None if stamp is None else _instant(stamp)


def _trial_record(row: aiosqlite.Row) -> TrialRecord:
    return TrialRecord(
        key=TrialKey(row['write_key'], row['lifetime']),
        epoch_id=row['epoch_id'],
        phase_version=row['phase_version'],
        write_op_id=row['write_op_id'],
        project_id=row['project_id'],
        bucket=row['bucket'],
        priority=WorkPriority(row['priority']),
        state=TrialState(row['state']),
        work=WorkState(row['work']),
        offered_at=_instant(row['offered_at']),
        settled_at=_optional_instant(row['settled_at']),
        stored_id=row['stored_id'],
        parent_id=row['parent_id'],
        parent_sha256=row['parent_sha256'],
        child_sha256=row['child_sha256'],
        linked_parent_id=row['linked_parent_id'],
        related_earlier_id=row['related_earlier_id'],
    )


def _trial_values(trial: TrialRecord) -> tuple:
    """*trial* as the values of :data:`_INSERT_TRIAL`, in ``_TRIAL_COLUMN_NAMES`` order: the inverse of :func:`_trial_record`."""
    return (
        trial.key.write_key, trial.key.lifetime, trial.epoch_id, trial.phase_version,
        trial.write_op_id, trial.project_id, trial.bucket, trial.priority.value, trial.state.value,
        trial.work.value, _stamp(trial.offered_at),
        None if trial.settled_at is None else _stamp(trial.settled_at),
        trial.stored_id, trial.parent_id, trial.parent_sha256, trial.child_sha256,
        trial.linked_parent_id, trial.related_earlier_id,
    )


def _pending_trial(row: aiosqlite.Row) -> PendingTrial:
    """A trial row joined with its pair row: the trial carries the ids and digests, the pair the text."""
    return PendingTrial(
        trial=_trial_record(row),
        pair=TrialPair(
            parent_id=row['parent_id'],
            parent_sha256=row['parent_sha256'],
            child_sha256=row['child_sha256'],
            parent_text=row['parent_text'],
            child_text=row['child_text'],
        ),
    )


def _evaluated_trial(row: aiosqlite.Row) -> EvaluatedTrial:
    """A trial row left-joined to its measures, verdict and pair."""
    measures, verdict = row['measures_json'], row['verdict_json']
    evidence = TrialEvidence(
        record=_trial_record(row),
        measures=None if measures is None else TrialMeasures.from_json(measures),
        verdict=None if verdict is None else ShadowVerdict.from_json(verdict),
    )
    return EvaluatedTrial(
        evidence=evidence,
        pair=_pending_trial(row).pair if row['has_pair'] else None,
        pair_erased=bool(row['pair_erased']),
    )


def require_page(limit: int) -> int:
    """*limit*, refused unless it is in ``1..MAX_PAGE``, so no list read is unbounded."""
    if not 1 <= limit <= MAX_PAGE:
        raise ValueError(f'a page holds 1 to {MAX_PAGE} rows; got {limit}')
    return limit


#: The one spelling of how a gap count grows, whether by one event or by a counted selection.
_GAP_UPSERT = ' ON CONFLICT (epoch_id, reason) DO UPDATE SET count = count + excluded.count'


async def _count_gap(
    unit: aiosqlite.Connection, epoch_id: str, reason: GapReason, count: int = 1,
) -> None:
    """Count *count* *reason* gaps for *epoch_id*: events, such as refused offers, that left no trial row."""
    await unit.execute(
        f'INSERT INTO gaps (epoch_id, reason, count) VALUES (?, ?, ?){_GAP_UPSERT}',
        (epoch_id, reason.value, count),
    )


async def _count_gaps(
    unit: aiosqlite.Connection, reason: GapReason, trials_where: str, params: tuple,
) -> None:
    """Count one *reason* gap for each trial row *trials_where* selects, under that trial's own epoch."""
    await unit.execute(
        'INSERT INTO gaps (epoch_id, reason, count)'
        f' SELECT epoch_id, ?, COUNT(*) FROM trials WHERE {trials_where} GROUP BY epoch_id{_GAP_UPSERT}',
        (reason.value, *params),
    )


async def _first(unit: aiosqlite.Connection, sql: str, params: tuple) -> aiosqlite.Row | None:
    """The first row of a bounded query run inside a write unit."""
    rows = list(await unit.execute_fetchall(sql, params))
    return rows[0] if rows else None


async def _erased(unit: aiosqlite.Connection, ids: Sequence[str]) -> bool:
    """Whether any of *ids* was erased: the one place the erasure tombstones are read."""
    if not ids:
        return False
    marks = ', '.join('?' for _ in ids)
    return await _first(
        unit, f'SELECT 1 FROM erased_ids WHERE memory_id IN ({marks}) LIMIT 1', tuple(ids),
    ) is not None


async def _make_room(
    unit: aiosqlite.Connection, epoch_id: str, priority: WorkPriority, capacity: int,
) -> bool:
    """Whether one more pending trial fits, shedding the oldest background one for live work.

    Every shed is counted as a gap of *epoch_id*; a refusal is the caller's
    to record, by its write_op_id. A shed trial is never evaluated, so its
    pair text goes with its pending work.
    """
    count_row = await _first(unit, _PENDING_COUNT, (WorkState.PENDING.value,))
    if count_row is None or count_row['n'] < capacity:
        return True
    victim = None
    if priority is WorkPriority.LIVE:
        victim = await _first(
            unit,
            'SELECT write_key, lifetime FROM trials WHERE work = ? AND priority = ?'
            ' ORDER BY offered_at, rowid LIMIT 1',
            (WorkState.PENDING.value, WorkPriority.BACKGROUND.value),
        )
    if victim is None:
        return False
    victim_key = (victim['write_key'], victim['lifetime'])
    await unit.execute(
        'UPDATE trials SET work = ? WHERE write_key = ? AND lifetime = ?',
        (WorkState.SHED.value, *victim_key),
    )
    await unit.execute('DELETE FROM trial_pairs WHERE write_key = ? AND lifetime = ?', victim_key)
    await _count_gap(unit, epoch_id, GapReason.SHED)
    return True


async def _record_unenrolled(
    unit: aiosqlite.Connection,
    epoch_id: str,
    reason: GapReason,
    write_op_ids: Sequence[str],
    stamp: str,
) -> int:
    """Record each of *write_op_ids* as an offer that never became a trial; how many were new.

    The single home of the rule: an id already bound to a trial or already
    recorded is skipped, and only the newly recorded ones count as *reason* gaps.
    """
    inserted = 0
    for write_op_id in write_op_ids:
        async with unit.execute(
            'INSERT INTO unenrolled_offers (write_op_id, epoch_id, reason, at)'
            ' SELECT ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM trials WHERE write_op_id = ?)'
            ' ON CONFLICT (write_op_id) DO NOTHING',
            (write_op_id, epoch_id, reason.value, stamp, write_op_id),
        ) as cursor:
            inserted += max(cursor.rowcount, 0)
    if inserted > 0:
        await _count_gap(unit, epoch_id, reason, inserted)
    return inserted


async def _unenrolled(unit: aiosqlite.Connection, write_op_id: str) -> bool:
    return await _first(
        unit, 'SELECT 1 FROM unenrolled_offers WHERE write_op_id = ?', (write_op_id,),
    ) is not None


async def _mark_pairs_erased(unit: aiosqlite.Connection, rows: str, params: tuple) -> None:
    """Mark the trials *rows* names as ones whose pair text an erasure dropped or withheld.

    *rows* is ``VALUES (?, ?)`` for one trial key or a ``SELECT write_key,
    lifetime ...``. The one spelling of the mark, used wherever an erasure
    touches a pair: at offer, at settle and at :meth:`TriageStore.erase_memory`.
    """
    await unit.execute(f'INSERT OR IGNORE INTO erased_pairs (write_key, lifetime) {rows}', params)


async def _drop_pairs(
    unit: aiosqlite.Connection, selection: str, params: tuple, reason: GapReason,
) -> int:
    """Delete the pair rows *selection* names, ending their pending evaluations as *reason* gaps.

    *selection* is a ``SELECT write_key, lifetime FROM trial_pairs ...``; it
    reads the same rows in each statement because nothing before the delete
    changes ``trial_pairs``. Trial rows keep their ids and digests.
    """
    pending = f'work = ? AND (write_key, lifetime) IN ({selection})'
    pending_params = (WorkState.PENDING.value, *params)
    await _count_gaps(unit, reason, pending, pending_params)
    await unit.execute(f'UPDATE trials SET work = ? WHERE {pending}', (WorkState.DONE.value, *pending_params))
    async with unit.execute(
        f'DELETE FROM trial_pairs WHERE (write_key, lifetime) IN ({selection})', params,
    ) as cursor:
        return cursor.rowcount


async def _expire_unreceipted(unit: aiosqlite.Connection, cutoff: str, page: int) -> tuple[int, int]:
    """End up to *page* OFFERED trials offered before *cutoff* as EXPIRED, each a RECEIPT_EXPIRED gap.

    Their pair text goes with them: a write whose receipt never came may have
    stored a note whose id the store never learns, so the text could not be
    erased later. Returns (trials expired, pair texts deleted).
    """
    selection = (
        'SELECT write_key, lifetime FROM trials WHERE state = ? AND offered_at < ?'
        ' ORDER BY offered_at, rowid LIMIT ?'
    )
    expiring = f'(write_key, lifetime) IN ({selection})'
    params = (TrialState.OFFERED.value, cutoff, page)
    await _count_gaps(unit, GapReason.RECEIPT_EXPIRED, expiring, params)
    async with unit.execute(f'DELETE FROM trial_pairs WHERE {expiring}', params) as cursor:
        pairs_deleted = cursor.rowcount
    async with unit.execute(
        f'UPDATE trials SET state = ?, work = CASE work WHEN ? THEN ? ELSE work END WHERE {expiring}',
        (TrialState.EXPIRED.value, WorkState.PENDING.value, WorkState.DONE.value, *params),
    ) as cursor:
        return cursor.rowcount, pairs_deleted


async def _prune_tombstones(unit: aiosqlite.Connection, cutoff: str, page: int) -> int:
    """Forget up to *page* erasures older than *cutoff* that no OFFERED trial could still bind.

    A trial offered after an erasure cannot be the write that stored the
    erased note, so only a trial offered at or before it keeps the tombstone.
    """
    async with unit.execute(
        'DELETE FROM erased_ids WHERE memory_id IN ('
        ' SELECT e.memory_id FROM erased_ids e WHERE e.erased_at < ?'
        ' AND NOT EXISTS (SELECT 1 FROM trials t WHERE t.state = ? AND t.offered_at <= e.erased_at)'
        ' ORDER BY e.erased_at LIMIT ?)',
        (cutoff, TrialState.OFFERED.value, page),
    ) as cursor:
        return cursor.rowcount


def _key_values(key: TrialKey) -> tuple[str, int]:
    """*key* as the values of a ``write_key = ? AND lifetime = ?`` match."""
    return key.write_key, key.lifetime


class _Ending(NamedTuple):
    state: TrialState
    outcome: SettleOutcome
    stored_id: str | None


def _receipt_ending(receipt: Receipt) -> _Ending:
    """How a final receipt ends a trial: FAILED, SETTLED on exactly one stored id, else AMBIGUOUS."""
    if receipt.state is ReceiptState.FAILED:
        return _Ending(TrialState.FAILED, SettleOutcome.FAILED, None)
    if len(receipt.stored_ids) == 1:
        return _Ending(TrialState.SETTLED, SettleOutcome.SETTLED, receipt.stored_ids[0])
    return _Ending(TrialState.AMBIGUOUS, SettleOutcome.AMBIGUOUS, None)


async def _settle_pair(
    unit: aiosqlite.Connection, trial: TrialRecord, ending: _Ending, receipt: Receipt,
) -> tuple[WorkState, bool]:
    """Keep *trial*'s pair only while it can still be evaluated; returns its work and whether an erasure dropped text.

    The pair is kept, its child id bound, only when *ending* is SETTLED, no
    stored id was erased, and either the durable write links to the pair's own
    parent while the evaluation is still pending or already has a verdict (a
    live verdict recorded before settle), or a recorded separating verdict
    came with a standalone receipt (a treated separation). Any other ending
    deletes it and ends pending work, counting a SOURCE_ERASED gap when an
    erasure is what stopped a settled trial's evaluation.
    """
    stored_ids = receipt.stored_ids
    key = _key_values(trial.key)
    has_pair = await _first(
        unit, 'SELECT 1 FROM trial_pairs WHERE write_key = ? AND lifetime = ?', key,
    ) is not None
    erased = has_pair and await _erased(unit, stored_ids)
    if has_pair and ending.state is TrialState.SETTLED and not erased and await _evaluable(unit, trial, receipt):
        await unit.execute(
            'UPDATE trial_pairs SET child_id = ? WHERE write_key = ? AND lifetime = ?',
            (ending.stored_id, *key),
        )
        return trial.work, False
    if has_pair:
        await unit.execute('DELETE FROM trial_pairs WHERE write_key = ? AND lifetime = ?', key)
    if erased:
        await _mark_pairs_erased(unit, 'VALUES (?, ?)', key)
    if trial.work is not WorkState.PENDING:
        return trial.work, erased
    if ending.state is TrialState.SETTLED and erased:
        await _count_gap(unit, trial.epoch_id, GapReason.SOURCE_ERASED)
    return WorkState.DONE, erased


async def _evaluable(unit: aiosqlite.Connection, trial: TrialRecord, receipt: Receipt) -> bool:
    """Whether a settled *trial*'s pair can still be evaluated against what *receipt* stored."""
    links_pair = receipt.linked_parent_id is not None and receipt.linked_parent_id == trial.parent_id
    if trial.work is WorkState.PENDING:
        return links_pair
    row = await _first(
        unit, 'SELECT verdict_json FROM trial_verdicts WHERE write_key = ? AND lifetime = ?',
        _key_values(trial.key),
    )
    if row is None:
        return False
    separates = ShadowVerdict.from_json(row[0]).action is not ObservedAction.KEEP
    return links_pair or (separates and receipt.linked_parent_id is None)


class _Refused(Exception):
    """Raised inside a write unit so the unit rolls back; carries the refusal and the epoch as it stands."""

    def __init__(self, refusal: TransitionRefusal, state: EpochState | None) -> None:
        super().__init__(refusal.value)
        self.refusal = refusal
        self.state = state


async def _latest_epoch(unit: aiosqlite.Connection) -> EpochState | None:
    rows = list(await unit.execute_fetchall(_LATEST_EPOCH))
    return _epoch_state(rows[0]) if rows else None


class _WatermarkMove(NamedTuple):
    """Whether a watermark write applied, and the position stored after it."""

    applied: bool
    position: int


async def _advance_watermark(
    unit: aiosqlite.Connection, epoch_id: str, source: WatermarkSource, position: int, stamp: str,
    *, expected: int | None = None,
) -> _WatermarkMove:
    """Persist *position* for *source*; refuse a regression, which would re-read settled history.

    With *expected*, this is the watermark's compare-and-set: when the stored
    position (0 when none) is not *expected*, nothing is written and the move
    reports ``applied=False`` with the stored position.
    """
    rows = list(await unit.execute_fetchall(
        'SELECT position FROM watermarks WHERE epoch_id = ? AND source = ?',
        (epoch_id, source.value),
    ))
    stored = rows[0]['position'] if rows else None
    if expected is not None and (stored or 0) != expected:
        return _WatermarkMove(applied=False, position=stored or 0)
    if stored is not None and position < stored:
        raise ValueError(f'the {source.value} watermark cannot move back from {stored} to {position}')
    await unit.execute(
        'INSERT INTO watermarks (epoch_id, source, position, updated_at) VALUES (?, ?, ?, ?)'
        ' ON CONFLICT (epoch_id, source)'
        ' DO UPDATE SET position = excluded.position, updated_at = excluded.updated_at',
        (epoch_id, source.value, position, stamp),
    )
    return _WatermarkMove(applied=True, position=position)


async def _apply_transition(
    unit: aiosqlite.Connection,
    *,
    epoch_id: str,
    expected_version: int | None,
    target: Phase,
    cause: TransitionCause,
    at: datetime,
    report: FrozenReport | None,
    watermarks: Mapping[WatermarkSource, int],
) -> EpochState:
    """The one transition body: CAS on epoch and version, legal edge, history, report and watermarks.

    *expected_version* None means "the version this unit reads", which is how
    a stop applies without naming one.
    """
    current = await _latest_epoch(unit)
    if current is None or current.epoch_id != epoch_id:
        raise _Refused(TransitionRefusal.STALE_EPOCH, current)
    version = current.version if expected_version is None else expected_version
    if current.version != version:
        raise _Refused(TransitionRefusal.STALE_VERSION, current)
    if not may_transition(current.phase, target):
        raise _Refused(TransitionRefusal.ILLEGAL_EDGE, current)
    stamp = _stamp(at)
    async with unit.execute(
        'UPDATE epochs SET phase = ?, version = version + 1, phase_started_at = ?, live = ?'
        ' WHERE epoch_id = ? AND version = ?',
        (target.value, stamp, int(target is not Phase.STOPPED), epoch_id, version),
    ) as cursor:
        swapped = cursor.rowcount == 1
    if not swapped:
        raise _Refused(TransitionRefusal.STALE_VERSION, current)
    report_id = None if report is None else report.report_id
    await unit.execute(
        'INSERT INTO transitions (epoch_id, version, from_phase, to_phase, cause, at, report_id)'
        ' VALUES (?, ?, ?, ?, ?, ?, ?)',
        (epoch_id, version + 1, current.phase.value, target.value, cause.value, stamp, report_id),
    )
    if report is not None:
        try:
            await unit.execute(
                'INSERT INTO reports (report_id, epoch_id, version, metrics_json, frozen_at)'
                ' VALUES (?, ?, ?, ?, ?)',
                (
                    report.report_id, epoch_id, version + 1,
                    json.dumps(dict(report.metrics), sort_keys=True), stamp,
                ),
            )
        except sqlite3.IntegrityError:
            raise _Refused(TransitionRefusal.DUPLICATE_REPORT, current) from None
    for source, position in watermarks.items():
        await _advance_watermark(unit, epoch_id, source, position, stamp)
    return dataclasses.replace(current, phase=target, version=version + 1, phase_started_at=_instant(stamp))


def _prepare_private_file(path: Path) -> None:
    """:func:`fused_memory.utils.private_file.prepare_private_file`, refusing as the store does."""
    try:
        prepare_private_file(path)
    except PrivateFileRefused as refused:
        reason = (
            UnavailableReason.PERMISSIONS
            if refused.kind is PrivateFileFault.PERMISSIONS
            else UnavailableReason.STORAGE
        )
        raise TriageStoreUnavailable(reason, 'open', refused.__cause__) from refused


async def _ensure_schema(unit: aiosqlite.Connection) -> None:
    """Create the current schema in a fresh file, accept a complete file of that version, refuse anything else."""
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
        """What :meth:`_write` and :meth:`_read` share: refused when closed, bounded, mapped."""
        access = self._access
        if access is None:
            raise TriageStoreUnavailable(UnavailableReason.CLOSED, operation)
        async with self._bounded(operation):
            yield access

    @contextlib.asynccontextmanager
    async def _write(self, operation: str) -> AsyncIterator[aiosqlite.Connection]:
        """One write unit, refused as CLOSED when a close was asked for before the unit held the connection.

        The open check above runs before the connection lock is taken, so a
        close can take the lock in between; checking again under the lock keeps
        the unit off a connection that close has shut.
        """
        async with self._unit(operation) as access, access.write() as unit:
            if self._access is not access:
                raise TriageStoreUnavailable(UnavailableReason.CLOSED, operation)
            yield unit

    @contextlib.asynccontextmanager
    async def _read(self, operation: str) -> AsyncIterator[AtomicConnection]:
        """One single-statement access, a read or a checkpoint, refused as CLOSED when a close overtook it.

        The statement takes the connection lock inside the access, so there is
        no point to check again under it. A close that wins the lock first
        leaves aiosqlite refusing the statement with ValueError, which is read
        as CLOSED only once this store has in fact been closed.
        """
        async with self._unit(operation) as access:
            try:
                yield access
            except ValueError as exc:
                if self._access is access:
                    raise
                raise TriageStoreUnavailable(UnavailableReason.CLOSED, operation, exc) from exc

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

    async def checkpoint(self) -> CheckpointResult:
        return await AtomicConnection.checkpoint_or_unavailable(self._access)

    async def current_epoch(self) -> EpochState | None:
        """The latest epoch, live or stopped; None before the first arm."""
        async with self._read('current_epoch') as access:
            row = await access.read_one(_LATEST_EPOCH)
        return None if row is None else _epoch_state(row)

    async def arm_epoch(self, request: ArmRequest) -> EpochChange:
        """Arm a fresh BASELINE epoch, consuming *request.release_id* for good.

        Refused, with nothing consumed, when the release was consumed before,
        an epoch is still live, or the latest epoch is not
        *request.expected_prior_epoch*. A fresh epoch draws a fresh routing salt.
        """
        stamp = _stamp(request.at)
        state = EpochState(
            epoch_id=uuid.uuid4().hex,
            phase=Phase.BASELINE,
            version=1,
            routing_salt=secrets.token_hex(16),
            policy_digest=request.policy_digest,
            release_id=request.release_id,
            phase_started_at=_instant(stamp),
            armed_at=_instant(stamp),
        )
        try:
            async with self._write('arm_epoch') as unit:
                try:
                    await unit.execute(
                        'INSERT INTO consumed_releases (release_id, epoch_id, consumed_at)'
                        ' VALUES (?, ?, ?)',
                        (request.release_id, state.epoch_id, stamp),
                    )
                except sqlite3.IntegrityError:
                    raise _Refused(
                        TransitionRefusal.RELEASE_CONSUMED, await _latest_epoch(unit),
                    ) from None
                latest = await _latest_epoch(unit)
                if latest is not None and latest.phase is not Phase.STOPPED:
                    raise _Refused(TransitionRefusal.EPOCH_LIVE, latest)
                if (None if latest is None else latest.epoch_id) != request.expected_prior_epoch:
                    raise _Refused(TransitionRefusal.STALE_EPOCH, latest)
                await unit.execute(
                    f'INSERT INTO epochs ({_EPOCH_COLUMNS}, live) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)',
                    (
                        state.epoch_id, state.phase.value, state.version, state.routing_salt,
                        state.policy_digest, state.release_id, stamp, stamp,
                    ),
                )
                await unit.execute(
                    'INSERT INTO transitions (epoch_id, version, from_phase, to_phase, cause, at)'
                    ' VALUES (?, 1, ?, ?, ?, ?)',
                    (
                        state.epoch_id, Phase.OFF.value, Phase.BASELINE.value,
                        TransitionCause.ARMED.value, stamp,
                    ),
                )
        except _Refused as refused:
            return EpochChange(state=refused.state, refusal=refused.refusal)
        return EpochChange(state=state, refusal=None)

    async def transition(self, request: TransitionRequest) -> EpochChange:
        """Move the epoch one legal edge, with its report and watermarks, in one unit or not at all.

        A stale epoch or version, an illegal edge or a duplicate report is a
        refusal in the returned change. A carried watermark below its stored
        position raises ValueError instead, as :meth:`advance_watermark` does,
        and changes nothing either: not the version, the history, the report
        or any watermark.
        """
        try:
            async with self._write('transition') as unit:
                state = await _apply_transition(
                    unit,
                    epoch_id=request.epoch_id,
                    expected_version=request.expected_version,
                    target=request.target,
                    cause=request.cause,
                    at=request.at,
                    report=request.report,
                    watermarks=request.watermarks,
                )
        except _Refused as refused:
            return EpochChange(state=refused.state, refusal=refused.refusal)
        return EpochChange(state=state, refusal=None)

    async def stop(
        self,
        epoch_id: str,
        *,
        cause: TransitionCause,
        at: datetime,
        report: FrozenReport | None = None,
    ) -> EpochChange:
        """Latch *epoch_id* STOPPED from whatever version it is at; a second stop is an illegal edge.

        *cause* must be a stop cause; any other raises ValueError before the
        store is read.
        """
        require_cause(Phase.STOPPED, cause)
        try:
            async with self._write('stop') as unit:
                state = await _apply_transition(
                    unit,
                    epoch_id=epoch_id,
                    expected_version=None,
                    target=Phase.STOPPED,
                    cause=cause,
                    at=at,
                    report=report,
                    watermarks={},
                )
        except _Refused as refused:
            return EpochChange(state=refused.state, refusal=refused.refusal)
        return EpochChange(state=state, refusal=None)

    async def report(self, report_id: str) -> FrozenReport | None:
        async with self._read('report') as access:
            row = await access.read_one(
                'SELECT report_id, metrics_json FROM reports WHERE report_id = ?', (report_id,),
            )
        if row is None:
            return None
        return FrozenReport(report_id=row['report_id'], metrics=json.loads(row['metrics_json']))

    async def transitions(self, epoch_id: str) -> tuple[PhaseChange, ...]:
        """The epoch's history, oldest first."""
        async with self._read('transitions') as access:
            rows = await access.read_all(
                'SELECT epoch_id, version, from_phase, to_phase, cause, at, report_id'
                ' FROM transitions WHERE epoch_id = ? ORDER BY version LIMIT ?',
                (epoch_id, MAX_PAGE),
            )
        return tuple(_phase_change(row) for row in rows)

    async def watermarks(self, epoch_id: str) -> Mapping[WatermarkSource, int]:
        async with self._read('watermarks') as access:
            rows = await access.read_all(
                'SELECT source, position FROM watermarks WHERE epoch_id = ? LIMIT ?',
                (epoch_id, len(WatermarkSource)),
            )
        return MappingProxyType({WatermarkSource(row['source']): row['position'] for row in rows})

    async def advance_watermark(
        self, epoch_id: str, source: WatermarkSource, position: int, at: datetime,
    ) -> int:
        """Persist an equal or higher *position*; a lower one raises ValueError and changes nothing."""
        stamp = _stamp(at)
        async with self._write('advance_watermark') as unit:
            known = list(await unit.execute_fetchall(
                'SELECT 1 FROM epochs WHERE epoch_id = ?', (epoch_id,),
            ))
            if not known:
                raise ValueError(f'no epoch {epoch_id!r} to hold a watermark')
            return (await _advance_watermark(unit, epoch_id, source, position, stamp)).position

    async def offer(self, offer: TrialOffer) -> OfferResult:
        """Enroll one trial for a fresh write, at most once per write_key replay lifetime.

        Never infers the write's outcome: the trial stays OFFERED until a
        :class:`Receipt` settles it. A pair whose parent was erased keeps its
        ids and digests on the trial but stores no text.
        """
        stamp = _stamp(offer.at)
        window_start = _stamp(offer.at - self._replay_window)
        async with self._write('offer') as unit:
            epoch = await _latest_epoch(unit)
            if epoch is None or epoch.epoch_id != offer.epoch_id or epoch.phase not in TRIAL_PHASES:
                return OfferResult(OfferOutcome.NO_LIVE_EPOCH, None)
            prior = await _first(
                unit,
                f'SELECT {_TRIAL_COLUMNS} FROM trials WHERE write_key = ?'
                ' ORDER BY lifetime DESC LIMIT 1',
                (offer.write_key,),
            )
            if (
                prior is not None
                and prior['state'] != TrialState.FAILED.value
                and prior['offered_at'] >= window_start
            ):
                return OfferResult(OfferOutcome.SAME_LIFETIME, _trial_record(prior))
            if await _first(
                unit, 'SELECT 1 FROM trials WHERE write_op_id = ?', (offer.write_op_id,),
            ) is not None or await _unenrolled(unit, offer.write_op_id):
                return OfferResult(OfferOutcome.WRITE_OP_CONFLICT, None)
            if not await _make_room(
                unit, epoch.epoch_id, offer.priority, self._limits.pending_capacity,
            ):
                await _record_unenrolled(
                    unit, epoch.epoch_id, GapReason.QUEUE_FULL, (offer.write_op_id,), stamp,
                )
                return OfferResult(OfferOutcome.QUEUE_FULL, None)
            pair = offer.pair
            trial = TrialRecord(
                key=TrialKey(offer.write_key, 1 if prior is None else prior['lifetime'] + 1),
                epoch_id=epoch.epoch_id,
                phase_version=offer.phase_version,
                write_op_id=offer.write_op_id,
                project_id=offer.project_id,
                bucket=epoch.bucket(offer.write_key),
                priority=offer.priority,
                state=TrialState.OFFERED,
                work=WorkState.PENDING,
                offered_at=_instant(stamp),
                settled_at=None,
                stored_id=None,
                parent_id=None if pair is None else pair.parent_id,
                parent_sha256=None if pair is None else pair.parent_sha256,
                child_sha256=None if pair is None else pair.child_sha256,
            )
            await unit.execute(_INSERT_TRIAL, _trial_values(trial))
            if offer.measures is not None:
                await unit.execute(
                    'INSERT INTO trial_measures (write_key, lifetime, measures_json) VALUES (?, ?, ?)',
                    (*_key_values(trial.key), offer.measures.to_json()),
                )
            if pair is not None and await _erased(unit, (pair.parent_id,)):
                await _count_gap(unit, epoch.epoch_id, GapReason.SOURCE_ERASED)
                await _mark_pairs_erased(unit, 'VALUES (?, ?)', _key_values(trial.key))
            elif pair is not None:
                await unit.execute(
                    'INSERT INTO trial_pairs'
                    ' (write_key, lifetime, parent_id, parent_text, child_text, captured_at)'
                    ' VALUES (?, ?, ?, ?, ?, ?)',
                    (
                        trial.key.write_key, trial.key.lifetime, pair.parent_id,
                        _Sealed(pair.parent_text), _Sealed(pair.child_text), stamp,
                    ),
                )
        return OfferResult(OfferOutcome.ENROLLED, trial)

    async def settle(self, receipt: Receipt) -> SettleResult:
        """Settle the trial bound to *receipt.write_op_id* from the journal's account, once.

        The pair text stays only for a SETTLED trial whose stored id was never
        erased and whose evaluation is still pending, or already holds a live
        verdict recorded before settle that the stored write can still be
        judged against (``_settle_pair``); any other ending deletes it in the
        same unit.

        When a receipt id was erased, the WAL is truncated after the unit
        commits, and that truncation can itself raise
        :class:`TriageStoreUnavailable`: the settle has then committed though
        its result is lost. A retry is safe: it answers ALREADY_TERMINAL with
        the settled trial and counts nothing twice.
        """
        async with self._write('settle') as unit:
            row = await _first(
                unit,
                f'SELECT {_TRIAL_COLUMNS} FROM trials WHERE write_op_id = ?',
                (receipt.write_op_id,),
            )
            if row is None:
                if await _unenrolled(unit, receipt.write_op_id):
                    return SettleResult(SettleOutcome.UNENROLLED, None)
                return SettleResult(SettleOutcome.UNKNOWN_WRITE_OP, None)
            trial = _trial_record(row)
            if trial.state is not TrialState.OFFERED:
                return SettleResult(SettleOutcome.ALREADY_TERMINAL, trial)
            if receipt.state is ReceiptState.PENDING:
                return SettleResult(SettleOutcome.STILL_PENDING, trial)
            ending = _receipt_ending(receipt)
            work, erased = await _settle_pair(unit, trial, ending, receipt)
            settled_stamp = _stamp(receipt.at)
            stored = ending.state is TrialState.SETTLED
            settled = dataclasses.replace(
                trial,
                state=ending.state,
                work=work,
                settled_at=_instant(settled_stamp),
                stored_id=ending.stored_id,
                linked_parent_id=receipt.linked_parent_id if stored else None,
                related_earlier_id=receipt.related_earlier_id if stored else None,
            )
            await unit.execute(
                'UPDATE trials SET state = ?, work = ?, settled_at = ?, stored_id = ?,'
                ' linked_parent_id = ?, related_earlier_id = ? WHERE write_key = ? AND lifetime = ?',
                (
                    settled.state.value, settled.work.value, settled_stamp, settled.stored_id,
                    settled.linked_parent_id, settled.related_earlier_id, *_key_values(trial.key),
                ),
            )
        if erased:
            # Older WAL frames still hold the text until a checkpoint. A blocked one is not reported;
            # purge and erase, which always truncate, are the backstop. A failed one raises.
            await self._truncate_wal('settle')
        return SettleResult(ending.outcome, settled)

    async def unsettled(self, limit: int) -> tuple[TrialRecord, ...]:
        """OFFERED trials awaiting a receipt, oldest first."""
        page = require_page(limit)
        async with self._read('unsettled') as access:
            rows = await access.read_all(
                f'SELECT {_TRIAL_COLUMNS} FROM trials WHERE state = ?'
                ' ORDER BY offered_at, rowid LIMIT ?',
                (TrialState.OFFERED.value, page),
            )
        return tuple(_trial_record(row) for row in rows)

    async def pending_work(self, limit: int) -> tuple[PendingTrial, ...]:
        """Settled trials whose evaluation is still due, with their frozen pair; live first, then oldest."""
        page = require_page(limit)
        async with self._read('pending_work') as access:
            rows = await access.read_all(
                f'SELECT {_TRIAL_JOIN_COLUMNS}, p.parent_text, p.child_text'
                ' FROM trials t JOIN trial_pairs p'
                ' ON p.write_key = t.write_key AND p.lifetime = t.lifetime'
                f' WHERE t.state = ? AND t.work = ? ORDER BY {_WORK_ORDER} LIMIT ?',
                (TrialState.SETTLED.value, WorkState.PENDING.value, page),
            )
        return tuple(_pending_trial(row) for row in rows)

    async def finish_work(self, key: TrialKey, verdict: ShadowVerdict | None = None) -> None:
        """Mark *key*'s evaluation done with its *verdict*, freeing its capacity; finishing twice changes nothing."""
        async with self._write('finish_work') as unit:
            async with unit.execute(
                'UPDATE trials SET work = ? WHERE write_key = ? AND lifetime = ? AND work = ?',
                (WorkState.DONE.value, *_key_values(key), WorkState.PENDING.value),
            ) as cursor:
                finished = cursor.rowcount == 1
            if finished and verdict is not None:
                await unit.execute(
                    'INSERT INTO trial_verdicts (write_key, lifetime, verdict_json) VALUES (?, ?, ?)',
                    (*_key_values(key), verdict.to_json()),
                )

    async def trial_evidence(self, write_op_id: str) -> TrialEvidence | None:
        """The trial bound to *write_op_id* with its measures and verdict, or None when there is none."""
        async with self._read('trial_evidence') as access:
            row = await access.read_one(
                f'SELECT {_TRIAL_JOIN_COLUMNS}, m.measures_json, v.verdict_json FROM trials t'
                ' LEFT JOIN trial_measures m ON m.write_key = t.write_key AND m.lifetime = t.lifetime'
                ' LEFT JOIN trial_verdicts v ON v.write_key = t.write_key AND v.lifetime = t.lifetime'
                ' WHERE t.write_op_id = ?',
                (write_op_id,),
            )
        if row is None:
            return None
        measures, verdict = row['measures_json'], row['verdict_json']
        return TrialEvidence(
            record=_trial_record(row),
            measures=None if measures is None else TrialMeasures.from_json(measures),
            verdict=None if verdict is None else ShadowVerdict.from_json(verdict),
        )

    async def evaluated_trials(
        self, epoch_id: str, *, after: EvaluatedCursor | None = None, limit: int,
    ) -> tuple[EvaluatedTrial, ...]:
        """*epoch_id*'s SETTLED trials after *after*, in (settled_at, write_key, lifetime) order.

        Each comes with its measures, its verdict (``None`` while its evaluation
        is pending) and its frozen pair (``None`` once purged or erased, with
        ``pair_erased`` set for an erasure), so an audit sees every member and
        never drops one silently. Pass the last
        row's :attr:`EvaluatedTrial.cursor` as *after* to read the next page.
        """
        page = require_page(limit)
        resume, resume_params = '', ()
        if after is not None:
            resume = ' AND (t.settled_at, t.write_key, t.lifetime) > (?, ?, ?)'
            resume_params = (_stamp(after.settled_at), after.write_key, after.lifetime)
        async with self._read('evaluated_trials') as access:
            rows = await access.read_all(
                f'SELECT {_TRIAL_JOIN_COLUMNS}, m.measures_json, v.verdict_json,'
                ' p.parent_text, p.child_text, p.write_key IS NOT NULL AS has_pair,'
                ' e.write_key IS NOT NULL AS pair_erased FROM trials t'
                ' LEFT JOIN trial_measures m ON m.write_key = t.write_key AND m.lifetime = t.lifetime'
                ' LEFT JOIN trial_verdicts v ON v.write_key = t.write_key AND v.lifetime = t.lifetime'
                ' LEFT JOIN trial_pairs p ON p.write_key = t.write_key AND p.lifetime = t.lifetime'
                ' LEFT JOIN erased_pairs e ON e.write_key = t.write_key AND e.lifetime = t.lifetime'
                f' WHERE t.epoch_id = ? AND t.state = ?{resume}'
                ' ORDER BY t.settled_at, t.write_key, t.lifetime LIMIT ?',
                (epoch_id, TrialState.SETTLED.value, *resume_params, page),
            )
        return tuple(_evaluated_trial(row) for row in rows)

    async def record_gaps(self, epoch_id: str, reason: GapReason, count: int) -> None:
        """Count *count* *reason* gaps for *epoch_id*, for events the store itself never saw.

        Only a :data:`BARE_COUNT_GAPS` reason enters here. A per-write gap
        enters only by its id, through :meth:`record_unenrolled` for
        :data:`UNENROLLED_GAPS` or :meth:`record_journal_audit` for
        :data:`JOURNAL_AUDIT_GAPS`.
        """
        require_gap_in(reason, BARE_COUNT_GAPS, 'a bare-count')
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise ValueError(f'a gap count is a non-negative int; got {count!r}')
        if count == 0:
            return
        async with self._write('record_gaps') as unit:
            await _count_gap(unit, epoch_id, reason, count)

    async def record_journal_audit(self, audit: JournalAudit) -> JournalAuditResult:
        """Record *audit*'s per-write gaps and move the JOURNAL watermark to its position, as one unit.

        One journal range is audited once: the audit applies only while the
        stored JOURNAL position (0 when none) is still *audit.after*. A pass
        that read from a watermark another pass has since moved records
        nothing, raises nothing, and gets ``applied=False`` with the stored
        position. A gap is counted once per write_op_id, as an offer that
        never became a trial is: each new id gets one ``unenrolled_offers``
        row and one gap, so a second intent of the same write, in this audit
        or a later one, settles UNENROLLED and counts nothing. An id already
        recorded, or bound to a trial, counts nothing. The rows and the
        watermark covering them are coupled: committed apart, a fault
        between them would leave the journal rows to be read, and counted, again.
        """
        for reason in audit.gaps:
            require_gap_in(reason, JOURNAL_AUDIT_GAPS, 'a journal-audit')
        total = sum(len(ids) for ids in audit.gaps.values())
        if total:
            require_page(total)
        stamp = _stamp(audit.at)
        async with self._write('record_journal_audit') as unit:
            if await _first(unit, 'SELECT 1 FROM epochs WHERE epoch_id = ?', (audit.epoch_id,)) is None:
                raise ValueError(f'no epoch {audit.epoch_id!r} to hold a journal audit')
            move = await _advance_watermark(
                unit, audit.epoch_id, WatermarkSource.JOURNAL, audit.position, stamp, expected=audit.after,
            )
            if not move.applied:
                return JournalAuditResult(applied=False, position=move.position, recorded={})
            recorded = {
                reason: await _record_unenrolled(unit, audit.epoch_id, reason, ids, stamp)
                for reason, ids in audit.gaps.items() if ids
            }
            return JournalAuditResult(applied=True, position=move.position, recorded=recorded)

    async def record_unenrolled(
        self, epoch_id: str, reason: GapReason, write_op_ids: Sequence[str], at: datetime,
    ) -> int:
        """Record offers that never became trials, one row and one *reason* gap per new id; how many were new.

        An id already recorded, or bound to a trial, counts nothing, so a
        retried flush never counts twice. A recorded id settles UNENROLLED and
        refuses a later offer as WRITE_OP_CONFLICT.
        """
        require_gap_in(reason, UNENROLLED_GAPS, 'an unenrolled-offer')
        unique = tuple(dict.fromkeys(write_op_ids))
        if not unique:
            return 0
        require_page(len(unique))
        stamp = _stamp(at)
        async with self._write('record_unenrolled') as unit:
            if await _first(unit, 'SELECT 1 FROM epochs WHERE epoch_id = ?', (epoch_id,)) is None:
                raise ValueError(f'no epoch {epoch_id!r} to hold an unenrolled offer')
            return await _record_unenrolled(unit, epoch_id, reason, unique, stamp)

    async def count_redirects(self, epoch_id: str, ids: Sequence[str]) -> int:
        """Add one REDIRECT per id that is a settled, linked trial's stored id in *epoch_id*; returns how many."""
        unique = tuple(dict.fromkeys(ids))
        if not unique:
            return 0
        require_page(len(unique))
        marks = ', '.join('?' for _ in unique)
        async with self._write('count_redirects') as unit:
            row = await _first(
                unit,
                'SELECT COUNT(*) AS n FROM trials WHERE epoch_id = ? AND state = ?'
                f' AND linked_parent_id IS NOT NULL AND stored_id IN ({marks})',
                (epoch_id, TrialState.SETTLED.value, *unique),
            )
            found = 0 if row is None else row['n']
            if found:
                await unit.execute(
                    'INSERT INTO tallies (epoch_id, tally, count) VALUES (?, ?, ?)'
                    ' ON CONFLICT (epoch_id, tally) DO UPDATE SET count = count + excluded.count',
                    (epoch_id, Tally.REDIRECT.value, found),
                )
        return found

    async def tallies(self, epoch_id: str) -> Mapping[Tally, int]:
        """Every tally's count for *epoch_id*, zero where none was recorded."""
        async with self._read('tallies') as access:
            rows = await access.read_all(
                'SELECT tally, count FROM tallies WHERE epoch_id = ? LIMIT ?',
                (epoch_id, len(Tally)),
            )
        counts = dict.fromkeys(Tally, 0)
        counts.update({Tally(row['tally']): row['count'] for row in rows})
        return MappingProxyType(counts)

    async def pending_count(self) -> int:
        async with self._read('pending_count') as access:
            row = await access.read_one(_PENDING_COUNT, (WorkState.PENDING.value,))
        return 0 if row is None else row['n']

    async def gap_counts(self, epoch_id: str) -> Mapping[GapReason, int]:
        """Every gap reason's count for *epoch_id*, zero where none was recorded."""
        async with self._read('gap_counts') as access:
            rows = await access.read_all(
                'SELECT reason, count FROM gaps WHERE epoch_id = ? LIMIT ?',
                (epoch_id, len(GapReason)),
            )
        counts = dict.fromkeys(GapReason, 0)
        counts.update({GapReason(row['reason']): row['count'] for row in rows})
        return MappingProxyType(counts)

    async def _truncate_wal(self, operation: str) -> bool:
        """Checkpoint and truncate the WAL, dropping old frames that still hold deleted text.

        False when a reader pinned a snapshot and blocked it: the caller
        reports that and retries rather than claiming the text is gone.
        """
        async with self._read(operation) as access:
            result = await access.checkpoint()
        return result.busy == 0

    async def purge_expired(self, now: datetime, *, limit: int) -> PurgeReport:
        """Delete pair text past retention, expire unreceipted trials with their text, forget spent erasures.

        Each of the three is bounded by *limit*. An erasure is forgotten once it
        is past the receipt hold and no OFFERED trial was offered at or before
        it. Epochs, transitions, reports, watermarks and consumed releases are
        never touched.

        The WAL truncation runs after the unit commits, so a
        :class:`TriageStoreUnavailable` can arrive for a purge that has already
        committed. A retry is safe: it deletes only what is still due, then
        truncates again.
        """
        page = require_page(limit)
        pair_cutoff = _stamp(now - self._limits.pair_text_retention)
        hold_cutoff = _stamp(now - self._limits.receipt_hold)
        async with self._write('purge_expired') as unit:
            deleted = await _drop_pairs(
                unit,
                'SELECT write_key, lifetime FROM trial_pairs WHERE captured_at < ?'
                ' ORDER BY captured_at, rowid LIMIT ?',
                (pair_cutoff, page),
                GapReason.EVIDENCE_EXPIRED,
            )
            expired, expired_pairs = await _expire_unreceipted(unit, hold_cutoff, page)
            pruned = await _prune_tombstones(unit, hold_cutoff, page)
        return PurgeReport(
            pair_texts_deleted=deleted + expired_pairs,
            receipts_expired=expired,
            more_remaining=page in (deleted, expired, pruned),
            wal_truncated=await self._truncate_wal('purge_expired'),
        )

    async def erase_memory(self, memory_id: str, *, at: datetime) -> PurgeReport:
        """Delete the pair text bound to *memory_id* now, then truncate the WAL.

        The id is remembered, so a later offer or receipt naming it keeps no
        text either. The WAL truncation runs after the unit commits, so a
        :class:`TriageStoreUnavailable` can arrive for an erasure that has
        already committed. A retry is safe: it finds nothing more to delete,
        keeps the later erasure time, and truncates again.
        """
        stamp = _stamp(at)
        bound = 'SELECT write_key, lifetime FROM trial_pairs WHERE parent_id = ? OR child_id = ?'
        async with self._write('erase_memory') as unit:
            await unit.execute(
                'INSERT INTO erased_ids (memory_id, erased_at) VALUES (?, ?)'
                ' ON CONFLICT (memory_id) DO UPDATE SET erased_at = max(erased_at, excluded.erased_at)',
                (memory_id, stamp),
            )
            # Marked first: the selection reads the pair rows the drop deletes.
            await _mark_pairs_erased(unit, bound, (memory_id, memory_id))
            deleted = await _drop_pairs(unit, bound, (memory_id, memory_id), GapReason.SOURCE_ERASED)
        return PurgeReport(
            pair_texts_deleted=deleted,
            receipts_expired=0,
            more_remaining=False,
            wal_truncated=await self._truncate_wal('erase_memory'),
        )
