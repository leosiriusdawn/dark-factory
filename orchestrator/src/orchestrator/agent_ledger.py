"""The workstation's durable journal of remote attempts: who may change a task, across restarts.

One SQLite file per project (``shared/src/shared/project_layout.py::agent_attempts_db``)
holds one row per attempt, one per host and one per trial that still stands. The ledger decides nothing about
what an attempt or a host may do next: ``agent_attempt_state.py`` and
``agent_host_health.py`` do, and the ledger makes each answer durable before
anybody acts on it. Any number of ledgers, in any number of processes, may
share one file: every change is one exclusive transaction that reads the row
it changes.

A task's newest attempt is the only one that can still be active, because a
lease is refused while an earlier one is. Rows are never deleted, so a
generation is never used twice.

Restart disposition (INV-15 (a)): restored from that file. A ledger keeps
nothing in memory between two calls.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import Callable, Collection, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final, NamedTuple

from pydantic import ValidationError
from shared.sqlite_sync_base import apply_full_durability_pragmas_sync
from shared.tasks_db_readonly import connect_readonly

from orchestrator.agent_attempt_decision import Decision, TaskFences, decide
from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    ChargeBasis,
    HostBinding,
    LeasePolicy,
    LeaseRefused,
    Owner,
    Refusal,
)
from orchestrator.agent_execution import AgentAttemptSpec, ProtocolIdentity
from orchestrator.agent_host_health import BENCH_AFTER_FAILURES, HostHealth, HostObservation
from orchestrator.agent_protocol import RequestRef, protocol_identity
from orchestrator.agent_trial_receipt import TrialReceipt
from orchestrator.file_mutex import exclusive
from orchestrator.time_sources import resolve_wall_time_source

logger = logging.getLogger(__name__)

SCHEMA_VERSION: Final = 1
"""Raise it, and migrate, when a stored record changes in a way this code could not read back.

A record embeds parts of ``agent_protocol.py`` and ``agent_execution.py``, so a change there can be one.
``orchestrator/tests/fixtures/agent_attempts_journal/`` keeps a journal of every version, to notice it.

What a journal may lack is added without raising it, as the ``trials`` table was: an older controller refuses
a journal of a higher version whole, and after a rollback every task would be fenced.
"""

_SCHEMA: Final = (
    """CREATE TABLE attempts (
        request_id   TEXT PRIMARY KEY,
        project_id   TEXT NOT NULL,
        task_id      TEXT NOT NULL,
        generation   INTEGER NOT NULL,
        host         TEXT NOT NULL,
        active       INTEGER NOT NULL,
        holds_slot   INTEGER NOT NULL,
        outstanding  INTEGER NOT NULL,
        record       TEXT NOT NULL,
        UNIQUE (project_id, task_id, generation)
    )""",
    'CREATE UNIQUE INDEX one_active_attempt_per_task ON attempts (project_id, task_id) WHERE active',
    'CREATE INDEX attempts_holding_a_slot ON attempts (project_id, host) WHERE holds_slot',
    'CREATE INDEX outstanding_attempts ON attempts (outstanding) WHERE outstanding',
    'CREATE TABLE hosts (host TEXT PRIMARY KEY, health TEXT NOT NULL)',
    f'PRAGMA user_version = {SCHEMA_VERSION}',
)
"""``record`` and ``health`` are the facts. Every other column repeats one of them, for SQLite to enforce or look up."""

_TRIALS: Final = """CREATE TABLE IF NOT EXISTS trials (
    project_id  TEXT NOT NULL,
    machine_id  TEXT NOT NULL,
    principal   TEXT NOT NULL,
    profile     TEXT NOT NULL,
    receipt     TEXT NOT NULL,
    PRIMARY KEY (project_id, machine_id, principal, profile)
)"""
"""Created by whoever writes a journal that lacks it, and absent for a reader until then."""


class LedgerUnavailable(Exception):
    """The journal cannot be read or written, so any task may have an active attempt."""

    def __init__(self, path: Path, detail: str) -> None:
        super().__init__(f'agent attempt journal {path}: {detail}')


class _Unreadable(Exception):
    """A stored record is not one this code can read."""


@dataclass(frozen=True)
class TaskLease:
    """Where a task stands: its newest attempt, and the generation its next one must have."""

    latest: AttemptRecord | None
    next_generation: int


class Applied(NamedTuple):
    record: AttemptRecord
    changed: bool
    """False when the journal already held the event; whoever repeats it must not repeat its side effect."""


@dataclass(frozen=True)
class UnreadableAttempt:
    """An attempt whose record this code cannot read; it still fences its task."""

    request_id: str
    generation: int
    project_id: str
    task_id: str
    detail: str


@dataclass(frozen=True)
class LedgerSnapshot:
    """The journal at one moment, without the attempts nobody has any work with."""

    taken_at: datetime
    attempts: tuple[AttemptRecord, ...]
    """In the order they were acquired."""
    unreadable: tuple[UnreadableAttempt, ...]
    hosts: tuple[HostHealth, ...]
    trials: tuple[TrialReceipt, ...] = ()


class AgentLedger:
    """Exclusive, durable ownership of tasks by remote attempts.

    Constructing one does no IO, and reading a journal nobody has written
    finds nothing and creates nothing. Every call runs off the event loop and
    raises ``LedgerUnavailable`` when the journal cannot answer, except
    ``decide`` and ``fences``, which answer that the task is fenced. A change can
    still land after the call that asked for it is cancelled, so its caller has to read
    the attempt again.
    """

    def __init__(
        self, db_path: Path, *, policy: LeasePolicy | None = None, bench_after: int = BENCH_AFTER_FAILURES,
        protocols: Collection[ProtocolIdentity] | None = None,
        wall_time_source: Callable[[], datetime] | None = None, busy_timeout_ms: int = 5000,
    ) -> None:
        self.db_path = db_path
        self.policy = policy or LeasePolicy()
        """Whoever drives this journal's attempts talks to their workers by its ``transport``."""
        self._bench_after = bench_after
        self._protocols = (protocol_identity(),) if protocols is None else tuple(protocols)
        self._now = resolve_wall_time_source(wall_time_source)
        self._busy_timeout_ms = busy_timeout_ms

    async def acquire(
        self, spec: AgentAttemptSpec, host: HostBinding, *, slots: int, charge: ChargeBasis | None = None,
    ) -> AttemptRecord:
        """Give *spec*'s task to a new attempt on *host*, which runs at most *slots* for this project.

        *charge* is what its cost row will name, kept for whoever has to write it.

        Raises ``LeaseRefused`` while the task has an active attempt, when
        *spec* is not pinned to the task's ``next_generation`` because another
        attempt came in between, or when the host is full or benched.
        """
        return await asyncio.to_thread(self._acquire, spec, host, slots, charge)

    async def apply(self, ref: RequestRef, event: AttemptEvent, *, by: Owner) -> Applied:
        """Make *event* durable; see ``AttemptRecord.after`` for what is refused."""
        return await self.apply_all(ref, [(event, by)])

    async def apply_all(self, ref: RequestRef, events: Sequence[tuple[AttemptEvent, Owner]]) -> Applied:
        """Make *events* durable in their order, each by its owner, or none of them once one is refused."""
        return await asyncio.to_thread(self._apply_all, ref, events)

    async def attempt(self, ref: RequestRef) -> AttemptRecord:
        """The attempt *ref* names, whether or not it is its task's newest."""
        return await asyncio.to_thread(self._attempt, ref)

    async def task(self, project_id: str, task_id: str) -> TaskLease:
        return await asyncio.to_thread(self._task, project_id, task_id)

    async def decide(self, project_id: str, task_id: str, *, live_claimants: Collection[str]) -> Decision:
        """Whether the task is fenced and what its newest attempt needs next (``agent_attempt_decision.py::decide``)."""
        try:
            lease = await self.task(project_id, task_id)
        except LedgerUnavailable as unavailable:
            return Decision.unreadable(str(unavailable))
        return self.judge(lease.latest, live_claimants=live_claimants)

    def judge(
        self, record: AttemptRecord | None, *, live_claimants: Collection[str], revoked_hosts: Collection[str] = (),
    ) -> Decision:
        """What *record* needs next by this journal's clock, protocols and policy; reads nothing."""
        return decide(
            record, now=self._now(), live_claimants=live_claimants, revoked_hosts=revoked_hosts,
            protocols=self._protocols, policy=self.policy)

    async def fences(self, *, live_claimants: Collection[str], revoked_hosts: Collection[str] = ()) -> TaskFences:
        """Every task an attempt fences now; an unreadable attempt fences its own, an unreadable journal all."""
        try:
            snapshot = await self.snapshot()
        except LedgerUnavailable as unavailable:
            return TaskFences({}, journal_fault=str(unavailable))
        judged = {
            record.identity.task_id: decision for record in snapshot.attempts
            if (decision := self.judge(
                record, live_claimants=live_claimants, revoked_hosts=revoked_hosts)).fenced
        }
        unreadable = {attempt.task_id: Decision.unreadable(attempt.detail) for attempt in snapshot.unreadable}
        return TaskFences({**judged, **unreadable})

    async def snapshot(self) -> LedgerSnapshot:
        return await asyncio.to_thread(self.snapshot_now)

    async def record_host(self, host: str, observation: HostObservation) -> HostHealth:
        return await asyncio.to_thread(self._record_host, host, observation)

    async def record_trial(self, receipt: TrialReceipt) -> None:
        """Keep *receipt* in place of the earlier one for the same project, machine, login and profile."""
        await asyncio.to_thread(self._record_trial, receipt)

    # --- Off the event loop ---

    def snapshot_now(self) -> LedgerSnapshot:
        """``snapshot`` for a caller without an event loop; it blocks while it reads."""
        attempts: list[AttemptRecord] = []
        unreadable: list[UnreadableAttempt] = []
        with self._reading() as journal:
            for row in journal.execute('SELECT * FROM attempts WHERE outstanding ORDER BY rowid'):
                try:
                    attempts.append(_record_in(row))
                except _Unreadable as exc:
                    unreadable.append(UnreadableAttempt(
                        request_id=row['request_id'], generation=row['generation'],
                        project_id=row['project_id'], task_id=row['task_id'], detail=str(exc),
                    ))
            hosts = tuple(_health_in(row) for row in journal.execute('SELECT * FROM hosts ORDER BY host'))
            trials = tuple(_readable_trials(journal))
        return LedgerSnapshot(
            taken_at=self._now(), attempts=tuple(attempts), unreadable=tuple(unreadable), hosts=hosts, trials=trials)

    def _acquire(
        self, spec: AgentAttemptSpec, host: HostBinding, slots: int, charge: ChargeBasis | None,
    ) -> AttemptRecord:
        if slots < 1:
            raise ValueError(f'slots must be at least 1, got {slots}')
        with self._writing() as journal:
            record = AttemptRecord.reserved(spec, host, at=self._now(), policy=self.policy, charge=charge)
            self._require_leasable(journal, record, slots)
            journal.execute(
                'INSERT INTO attempts (request_id, project_id, task_id, generation, host, active, holds_slot, '
                'outstanding, record) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    str(record.identity.request_id), record.identity.project_id, record.identity.task_id,
                    record.pins.generation, record.host.name, *_mutable_columns(record),
                ),
            )
        return record

    def _require_leasable(self, journal: sqlite3.Connection, record: AttemptRecord, slots: int) -> None:
        """Refuse *record* unless its request is new, its task free and at its generation, and its host open."""
        request_id, project_id, task_id = (
            str(record.identity.request_id), record.identity.project_id, record.identity.task_id)
        if journal.execute('SELECT 1 FROM attempts WHERE request_id = ?', (request_id,)).fetchone():
            raise LeaseRefused(Refusal.DUPLICATE_REQUEST, f'request {request_id} already had its attempt')
        newest = _newest_row(journal, project_id, task_id)
        if newest is not None and newest['active']:
            raise LeaseRefused(
                Refusal.OWNED,
                f'task {task_id} is owned by attempt {newest["request_id"]}, generation {newest["generation"]}')
        expected = _next_generation(newest)
        if record.pins.generation != expected:
            raise LeaseRefused(
                Refusal.STALE_GENERATION,
                f'task {task_id} is at generation {expected}, not {record.pins.generation}: read it again')
        if (health := _health(journal, record.host.name)).is_benched:
            raise LeaseRefused(
                Refusal.HOST_BENCHED, f'{health.host} is benched since {health.benched_at}: {health.last_failure}')
        [taken] = journal.execute(
            'SELECT count(*) FROM attempts WHERE project_id = ? AND host = ? AND holds_slot',
            (project_id, record.host.name),
        ).fetchone()
        if taken >= slots:
            raise LeaseRefused(Refusal.HOST_FULL, f'{taken} of {slots} slots of {record.host.name} are taken')

    def _apply_all(self, ref: RequestRef, events: Sequence[tuple[AttemptEvent, Owner]]) -> Applied:
        with self._writing() as journal:
            record = after = _read_attempt(journal, ref)
            at = self._now()
            for event, by in events:
                after = after.after(event, by=by, at=at, policy=self.policy)
            if after is not record:
                journal.execute(
                    'UPDATE attempts SET active = ?, holds_slot = ?, outstanding = ?, record = ? WHERE request_id = ?',
                    (*_mutable_columns(after), str(ref.request_id)),
                )
        return Applied(after, after is not record)

    def _attempt(self, ref: RequestRef) -> AttemptRecord:
        with self._reading() as journal:
            return _read_attempt(journal, ref)

    def _task(self, project_id: str, task_id: str) -> TaskLease:
        with self._reading() as journal:
            newest = _newest_row(journal, project_id, task_id)
            return TaskLease(
                latest=None if newest is None else _record_in(newest), next_generation=_next_generation(newest))

    def _record_host(self, host: str, observation: HostObservation) -> HostHealth:
        with self._writing() as journal:
            health = _health(journal, host).after(observation, at=self._now(), bench_after=self._bench_after)
            journal.execute(
                'INSERT OR REPLACE INTO hosts (host, health) VALUES (?, ?)', (host, health.model_dump_json()))
        return health

    def _record_trial(self, receipt: TrialReceipt) -> None:
        with self._writing() as journal:
            journal.execute(
                'INSERT OR REPLACE INTO trials (project_id, machine_id, principal, profile, receipt) '
                'VALUES (?, ?, ?, ?, ?)',
                (receipt.project_id, receipt.machine_id, receipt.principal, receipt.profile,
                 receipt.model_dump_json()))

    @contextmanager
    def _reading(self) -> Iterator[sqlite3.Connection]:
        """The journal at one moment; an empty one while nobody has written it, which this does not create."""
        with self._naming_faults():
            if self._exists():
                with closing(connect_readonly(self.db_path)) as journal:
                    journal.row_factory = sqlite3.Row
                    journal.execute('BEGIN')
                    if _is_written(journal):
                        yield journal
                        return
            with closing(sqlite3.connect(':memory:')) as empty:
                _create(empty)
                yield empty

    def _exists(self) -> bool:
        # Path.exists() may answer False for a path it is not allowed to see.
        try:
            self.db_path.stat()
        except FileNotFoundError:
            return False
        return True

    @contextmanager
    def _writing(self) -> Iterator[sqlite3.Connection]:
        """The journal in one exclusive transaction, which is undone when the block raises."""
        with self._naming_faults(), closing(self._open_to_write()) as journal:
            journal.row_factory = sqlite3.Row
            journal.execute('BEGIN IMMEDIATE')
            with journal:
                if not _is_written(journal):
                    _create(journal)
                journal.execute(_TRIALS)
                yield journal

    def _open_to_write(self) -> sqlite3.Connection:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        seconds = self._busy_timeout_ms / 1000
        # Two connections that switch a new file to its WAL together do not wait
        # for each other: SQLite can refuse one of them at once.
        with exclusive(self.db_path.with_suffix('.lock'), timeout=seconds):
            journal = sqlite3.connect(self.db_path, isolation_level=None, timeout=seconds)
            try:
                apply_full_durability_pragmas_sync(journal, busy_timeout_ms=self._busy_timeout_ms)
            except BaseException:
                journal.close()
                raise
            return journal

    @contextmanager
    def _naming_faults(self) -> Iterator[None]:
        """Raise whatever keeps the journal from answering as ``LedgerUnavailable``."""
        try:
            yield
        # RuntimeError: the filesystem cannot hold a WAL, or the file mutex timed out.
        except (sqlite3.Error, OSError, RuntimeError, _Unreadable) as exc:
            raise LedgerUnavailable(self.db_path, str(exc)) from exc


# --- Rows --------------------------------------------------------------------


def _is_written(journal: sqlite3.Connection) -> bool:
    """Whether *journal* has this code's schema; False for a blank file, and any other content is refused."""
    [version] = journal.execute('PRAGMA user_version').fetchone()
    if version == SCHEMA_VERSION:
        return True
    [tables] = journal.execute('SELECT count(*) FROM sqlite_schema').fetchone()
    if version == 0 and tables == 0:
        return False
    raise _Unreadable(f'it has schema version {version}, this controller reads only version {SCHEMA_VERSION}')


def _create(journal: sqlite3.Connection) -> None:
    for statement in _SCHEMA:
        journal.execute(statement)


def _newest_row(journal: sqlite3.Connection, project_id: str, task_id: str) -> sqlite3.Row | None:
    return journal.execute(
        'SELECT * FROM attempts WHERE project_id = ? AND task_id = ? ORDER BY generation DESC LIMIT 1',
        (project_id, task_id),
    ).fetchone()


def _next_generation(newest: sqlite3.Row | None) -> int:
    return 1 if newest is None else newest['generation'] + 1


def _read_attempt(journal: sqlite3.Connection, ref: RequestRef) -> AttemptRecord:
    row = journal.execute('SELECT * FROM attempts WHERE request_id = ?', (str(ref.request_id),)).fetchone()
    if row is None:
        raise LeaseRefused(Refusal.UNKNOWN_ATTEMPT, f'no attempt has request {ref.request_id}')
    if row['generation'] != ref.generation:
        raise LeaseRefused(
            Refusal.STALE_GENERATION,
            f'request {ref.request_id} has generation {row["generation"]}, not {ref.generation}')
    return _record_in(row)


def _record_in(row: sqlite3.Row) -> AttemptRecord:
    try:
        return AttemptRecord.model_validate_json(row['record'])
    except ValidationError as invalid:
        raise _Unreadable(f'the record of attempt {row["request_id"]}: {_named(invalid)}') from invalid


def _mutable_columns(record: AttemptRecord) -> tuple[bool, bool, bool, str]:
    """The columns ``active``, ``holds_slot``, ``outstanding`` and ``record``, in that order."""
    return record.is_active, record.holds_slot, record.is_outstanding, record.model_dump_json()


def _health(journal: sqlite3.Connection, host: str) -> HostHealth:
    row = journal.execute('SELECT * FROM hosts WHERE host = ?', (host,)).fetchone()
    return HostHealth(host=host) if row is None else _health_in(row)


def _health_in(row: sqlite3.Row) -> HostHealth:
    try:
        return HostHealth.model_validate_json(row['health'])
    except ValidationError as invalid:
        raise _Unreadable(f'the health of host {row["host"]}: {_named(invalid)}') from invalid


def _readable_trials(journal: sqlite3.Connection) -> Iterator[TrialReceipt]:
    """Every receipt this code can read. Another one proves nothing to it, and is told."""
    if journal.execute("SELECT 1 FROM sqlite_schema WHERE name = 'trials'").fetchone() is None:
        return
    for row in journal.execute('SELECT * FROM trials ORDER BY rowid'):
        try:
            yield TrialReceipt.model_validate_json(row['receipt'])
        except ValidationError as invalid:
            logger.warning(
                'the trial of %s on machine %s cannot be read, so it qualifies nothing: %s',
                row['profile'], row['machine_id'], _named(invalid))


def _named(invalid: ValidationError) -> str:
    """Each field at fault and what is wrong with it, on one line."""
    return '; '.join(
        f'{".".join(str(part) for part in error["loc"]) or "record"}: {error["msg"]}' for error in invalid.errors())
