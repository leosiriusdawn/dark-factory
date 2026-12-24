"""The pin journal's vocabulary and wire format.

A pin transition is journaled in scheduler_overrides.db::pin_transitions in the
same transaction as the override write that caused it
(shared/src/shared/scheduler_overrides.py), and projected once into runs.db by
orchestrator/src/orchestrator/pin_journal.py::PinJournalProjector.  This module
is the one definition of what counts as a pin transition
(:func:`transition_rows`), of the journal's tables, and of the projected event
payloads: their encoders build every ``mutation_id``, and their decoders are
what shared/src/shared/runs_read/pin_history.py reads rows back with.

Contract: plans/dashboard-tasks-pin-queue-overhaul-prd.md §5 C1.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal, TypeAlias

from shared.run_events import EventType, IdempotentEvent
from shared.task_statuses import TERMINAL

__all__ = [
    'PIN_SCHEMA_VERSION',
    'PIN_TRANSITIONS_DDL',
    'PIN_TRANSITION_COLUMNS',
    'PIN_TRANSITION_INSERT_SQL',
    'ActorReading',
    'DispatchCohort',
    'JournalEntry',
    'OverrideSource',
    'PinActor',
    'PinCheckpoint',
    'PinMember',
    'PinState',
    'PinTransition',
    'PinTransitionKind',
    'PinTransitionReading',
    'PinTransitionReason',
    'ReasonReading',
    'SourceReading',
    'decode_checkpoint_event',
    'decode_cohort_event',
    'decode_transition_event',
    'read_actor',
    'read_optional_source',
    'read_reason',
    'read_source',
    'transition_from_row',
    'transition_rows',
    'unfinished_dep_predicate',
]

PIN_SCHEMA_VERSION = 2
"""The schema_version of every journal row and every projected pin payload."""

UNKNOWN: Literal['unknown'] = 'unknown'


class OverrideSource(StrEnum):
    """Who owns an overrides row.

    An operator write always takes ownership.  The starvation watchdog only
    ever creates a row where none exists and only ever deletes rows it still
    owns, so it can never clobber or clear an operator's override.  The
    main-health fix owner pins at the head and moves every other pin back one
    place in order; it never takes over an operator row, and it does take
    over a watchdog row.
    """

    OPERATOR = 'operator'
    STARVATION_WATCHDOG = 'starvation_watchdog'
    MAIN_HEALTH_FIX = 'main_health_fix'


class PinTransitionKind(StrEnum):
    """What a journal row records about one task's pin facet."""

    PINNED = 'pinned'
    UNPINNED = 'unpinned'
    REORDERED = 'reordered'
    OWNER_CHANGED = 'owner_changed'
    TOMBSTONE_CLEARED = 'tombstone_cleared'
    TERMINAL_GC = 'terminal_gc'


class PinTransitionReason(StrEnum):
    """Why the override write that produced a transition happened."""

    OPERATOR_SET = 'operator_set'
    OPERATOR_CLEAR = 'operator_clear'
    OPERATOR_REORDER = 'operator_reorder'
    WATCHDOG_PIN = 'watchdog_pin'
    WATCHDOG_RELEASE = 'watchdog_release'
    DISPATCH_RELEASE = 'dispatch_release'
    MAIN_HEALTH_FIX_GRANT = 'main_health_fix_grant'
    TERMINAL_GC = 'terminal_gc'
    TTL_EXPIRED = 'ttl_expired'


class PinActor(StrEnum):
    """Which process made the override write."""

    ORCHESTRATOR = 'orchestrator'
    FUSED_MEMORY = 'fused-memory'
    UNATTRIBUTED = 'unattributed'


SourceReading: TypeAlias = OverrideSource | Literal['unknown']
ReasonReading: TypeAlias = PinTransitionReason | Literal['unknown']
ActorReading: TypeAlias = PinActor | Literal['unknown']


def read_source(raw: object) -> SourceReading:
    """Read a stored or projected source; anything unrecognised reads 'unknown'."""
    try:
        return OverrideSource(raw)
    except ValueError:
        return UNKNOWN


def read_optional_source(raw: object) -> SourceReading | None:
    """Read a source that may be absent: None stays None, anything else is :func:`read_source`."""
    return None if raw is None else read_source(raw)


def read_reason(raw: object) -> ReasonReading:
    """Read a stored or projected reason; anything unrecognised reads 'unknown'."""
    try:
        return PinTransitionReason(raw)
    except ValueError:
        return UNKNOWN


def read_actor(raw: object) -> ActorReading:
    """Read a stored or projected actor; anything unrecognised reads 'unknown'."""
    try:
        return PinActor(raw)
    except ValueError:
        return UNKNOWN


def unfinished_dep_predicate(status: str | None) -> bool:
    """True unless *status* is terminal; a missing or unknown status is unfinished.

    The scheduler's own rule is stricter and train-aware:
    orchestrator/src/orchestrator/dependency_verdict.py::_is_unfinished also
    allows an intra-train merge-deferred dependency, which needs train
    metadata the pin-queue consumers do not hold.
    """
    return status not in TERMINAL


# ---------------------------------------------------------------------------
# Transitions
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PinState:
    """The pin-relevant columns of one overrides row."""

    source: OverrideSource
    pinned: bool
    pin_order: int | None


@dataclass(frozen=True)
class _Facet:
    """A task's pin facet: no pin, an automatic source's tombstone, or a pin.

    ``source`` is None only for no pin; ``pinned`` with a source is a pin,
    without one a tombstone.
    """

    source: OverrideSource | None
    pinned: bool
    order: int | None


_NO_PIN = _Facet(source=None, pinned=False, order=None)


def _facet(state: PinState | None) -> _Facet:
    if state is None:
        return _NO_PIN
    if state.pinned:
        return _Facet(source=state.source, pinned=True, order=state.pin_order)
    if state.source is OverrideSource.OPERATOR:
        return _NO_PIN
    return _Facet(source=state.source, pinned=False, order=None)


def _kind(
    before: _Facet, after: _Facet, reason: PinTransitionReason,
) -> PinTransitionKind | None:
    if before == after:
        return None
    if after.pinned:
        if not before.pinned:
            return PinTransitionKind.PINNED
        if before.source is after.source:
            return PinTransitionKind.REORDERED
        return PinTransitionKind.OWNER_CHANGED
    if before.pinned:
        if after.source is None and reason is PinTransitionReason.TERMINAL_GC:
            return PinTransitionKind.TERMINAL_GC
        return PinTransitionKind.UNPINNED
    if after.source is None:
        return PinTransitionKind.TOMBSTONE_CLEARED
    return PinTransitionKind.OWNER_CHANGED


@dataclass(frozen=True)
class PinTransition:
    """One journal row before it is assigned a seq."""

    project_root: str
    task_id: str
    kind: PinTransitionKind
    before_source: OverrideSource | None
    after_source: OverrideSource | None
    before_order: int | None
    after_order: int | None
    reason: PinTransitionReason
    actor: PinActor
    effective_at: datetime
    command_id: str | None
    terminal_status: str | None

    def insert_params(self) -> tuple[Any, ...]:
        """The parameters of :data:`PIN_TRANSITION_INSERT_SQL` for this row."""
        return (
            self.project_root, self.task_id, self.kind.value,
            _opt_value(self.before_source), _opt_value(self.after_source),
            self.before_order, self.after_order,
            self.reason.value, self.actor.value, self.effective_at.isoformat(),
            self.command_id, self.terminal_status, PIN_SCHEMA_VERSION,
        )


def _opt_value(member: StrEnum | None) -> str | None:
    return None if member is None else member.value


def transition_rows(
    before: Mapping[str, PinState],
    after: Mapping[str, PinState],
    *,
    project_root: str,
    reason: PinTransitionReason,
    actor: PinActor,
    effective_at: datetime,
    command_id: str | None = None,
    terminal_statuses: Mapping[str, str | None] | None = None,
) -> tuple[PinTransition, ...]:
    """Diff one project's pin states into journal rows, ordered by task_id.

    An unpinned operator row has no pin facet, so creating, changing or
    deleting one journals nothing.  A pin cleared under reason terminal_gc
    is kind terminal_gc; *terminal_statuses* stamps each named task's row.
    """
    statuses = terminal_statuses or {}
    rows: list[PinTransition] = []
    for task_id in sorted(before.keys() | after.keys()):
        was, now = _facet(before.get(task_id)), _facet(after.get(task_id))
        kind = _kind(was, now, reason)
        if kind is None:
            continue
        rows.append(PinTransition(
            project_root=project_root, task_id=task_id, kind=kind,
            before_source=was.source, after_source=now.source,
            before_order=was.order, after_order=now.order,
            reason=reason, actor=actor, effective_at=effective_at,
            command_id=command_id, terminal_status=statuses.get(task_id),
        ))
    return tuple(rows)


# ---------------------------------------------------------------------------
# Journal tables
# ---------------------------------------------------------------------------

PIN_TRANSITIONS_DDL = f"""\
CREATE TABLE IF NOT EXISTS pin_queue_meta (
    project_root      TEXT PRIMARY KEY,
    pin_revision      INTEGER NOT NULL DEFAULT 0,
    override_revision INTEGER NOT NULL DEFAULT 0,
    synced_seq        INTEGER NOT NULL DEFAULT 0,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pin_transitions (
    seq             INTEGER PRIMARY KEY AUTOINCREMENT,
    project_root    TEXT NOT NULL,
    task_id         TEXT NOT NULL,
    kind            TEXT NOT NULL,
    before_source   TEXT,
    after_source    TEXT,
    before_order    INTEGER,
    after_order     INTEGER,
    reason          TEXT NOT NULL,
    actor           TEXT NOT NULL,
    effective_at    TEXT NOT NULL,
    command_id      TEXT,
    terminal_status TEXT,
    schema_version  INTEGER NOT NULL DEFAULT {PIN_SCHEMA_VERSION}
);

CREATE INDEX IF NOT EXISTS idx_pin_transitions_project_seq
    ON pin_transitions(project_root, seq);

CREATE TABLE IF NOT EXISTS dispatch_pin_cohorts (
    project_root  TEXT NOT NULL,
    task_id       TEXT NOT NULL,
    dispatched_at TEXT NOT NULL,
    source        TEXT NOT NULL,
    pin_order     INTEGER,
    synced_at     TEXT,
    PRIMARY KEY (project_root, task_id, dispatched_at)
);

CREATE INDEX IF NOT EXISTS idx_dispatch_pin_cohorts_project_synced
    ON dispatch_pin_cohorts(project_root, synced_at);

CREATE TABLE IF NOT EXISTS pin_command_results (
    command_id   TEXT PRIMARY KEY,
    project_root TEXT NOT NULL,
    plan_digest  TEXT NOT NULL,
    result_json  TEXT NOT NULL,
    created_at   TEXT NOT NULL
);
"""

_INSERT_COLUMNS = (
    'project_root, task_id, kind, before_source, after_source, '
    'before_order, after_order, reason, actor, effective_at, '
    'command_id, terminal_status, schema_version'
)

PIN_TRANSITION_INSERT_SQL = (
    f'INSERT INTO pin_transitions ({_INSERT_COLUMNS}) '
    f'VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)'
)
"""Bound by :meth:`PinTransition.insert_params`."""

PIN_TRANSITION_COLUMNS = f'seq, {_INSERT_COLUMNS}'
"""The SELECT list :func:`transition_from_row` decodes."""


@dataclass(frozen=True)
class JournalEntry:
    """A journal row with its seq: the unit the projector writes as one event."""

    seq: int
    transition: PinTransition

    def mutation_id(self) -> str:
        t = self.transition
        return f'{t.project_root}#{self.seq}@{t.effective_at.isoformat()}'

    def to_event(self) -> IdempotentEvent:
        t = self.transition
        return IdempotentEvent(
            event_type=_KIND_EVENT_TYPES[t.kind],
            timestamp=t.effective_at,
            task_id=t.task_id,
            data={
                'schema_version': PIN_SCHEMA_VERSION,
                'mutation_id': self.mutation_id(),
                'project_root': t.project_root,
                'seq': self.seq,
                'kind': t.kind.value,
                'before_source': _opt_value(t.before_source),
                'after_source': _opt_value(t.after_source),
                'before_order': t.before_order,
                'after_order': t.after_order,
                'reason': t.reason.value,
                'actor': t.actor.value,
                'command_id': t.command_id,
                'terminal_status': t.terminal_status,
            },
        )


def transition_from_row(row: Sequence[Any]) -> JournalEntry:
    """Decode a row selected as :data:`PIN_TRANSITION_COLUMNS`."""
    (
        seq, project_root, task_id, kind, before_source, after_source,
        before_order, after_order, reason, actor, effective_at,
        command_id, terminal_status, _schema_version,
    ) = row
    return JournalEntry(seq=seq, transition=PinTransition(
        project_root=project_root, task_id=task_id,
        kind=PinTransitionKind(kind),
        before_source=None if before_source is None else OverrideSource(before_source),
        after_source=None if after_source is None else OverrideSource(after_source),
        before_order=before_order, after_order=after_order,
        reason=PinTransitionReason(reason), actor=PinActor(actor),
        effective_at=datetime.fromisoformat(effective_at),
        command_id=command_id, terminal_status=terminal_status,
    ))


_KIND_EVENT_TYPES: Mapping[PinTransitionKind, EventType] = {
    PinTransitionKind.PINNED: EventType.task_pinned,
    PinTransitionKind.UNPINNED: EventType.task_unpinned,
    PinTransitionKind.TERMINAL_GC: EventType.task_unpinned,
    PinTransitionKind.REORDERED: EventType.pin_queue_reordered,
    PinTransitionKind.OWNER_CHANGED: EventType.pin_owner_changed,
    PinTransitionKind.TOMBSTONE_CLEARED: EventType.pin_owner_changed,
}

_LEGACY_KINDS: Mapping[str, PinTransitionKind] = {
    EventType.task_pinned: PinTransitionKind.PINNED,
    EventType.task_unpinned: PinTransitionKind.UNPINNED,
    EventType.pin_queue_reordered: PinTransitionKind.REORDERED,
}


# ---------------------------------------------------------------------------
# Cohorts and checkpoints
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PinMember:
    """One pinned task as a checkpoint records it."""

    task_id: str
    source: SourceReading
    pin_order: int | None


@dataclass(frozen=True)
class DispatchCohort:
    """A task that held a pin when it dispatched, with that pin's source and order."""

    project_root: str
    task_id: str
    dispatched_at: datetime
    source: SourceReading
    pin_order: int | None

    def to_event(self) -> IdempotentEvent:
        at = self.dispatched_at.isoformat()
        return IdempotentEvent(
            event_type=EventType.pin_dispatch_cohort,
            timestamp=self.dispatched_at,
            task_id=self.task_id,
            data={
                'schema_version': PIN_SCHEMA_VERSION,
                'mutation_id': f'{self.project_root}#cohort:{self.task_id}@{at}',
                'project_root': self.project_root,
                'dispatched_at': at,
                'source': self.source,
                'pin_order': self.pin_order,
            },
        )


@dataclass(frozen=True)
class PinCheckpoint:
    """A project's whole pin membership reflecting every transition with seq ≤ synced_seq."""

    project_root: str
    synced_seq: int
    effective_at: datetime
    members: tuple[PinMember, ...]

    def to_event(self) -> IdempotentEvent:
        at = self.effective_at.isoformat()
        return IdempotentEvent(
            event_type=EventType.pin_journal_checkpoint,
            timestamp=self.effective_at,
            task_id=None,
            data={
                'schema_version': PIN_SCHEMA_VERSION,
                'mutation_id': f'{self.project_root}#checkpoint:{self.synced_seq}@{at}',
                'project_root': self.project_root,
                'effective_at': at,
                'synced_seq': self.synced_seq,
                'members': [
                    {'task_id': m.task_id, 'source': m.source, 'pin_order': m.pin_order}
                    for m in self.members
                ],
            },
        )


# ---------------------------------------------------------------------------
# Decoders (legacy-tolerant)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PinTransitionReading:
    """A projected pin transition as read back; legacy rows carry 'unknown' readings.

    ``seq`` is None on a legacy row.  ``legacy_new_order`` is the whole queue
    a legacy pin_queue_reordered row carried, and None otherwise.
    """

    kind: PinTransitionKind
    seq: int | None
    before_source: SourceReading | None
    after_source: SourceReading | None
    before_order: int | None
    after_order: int | None
    reason: ReasonReading
    actor: ActorReading
    command_id: str | None
    terminal_status: str | None
    legacy_new_order: tuple[str, ...] | None

    @property
    def source(self) -> SourceReading | None:
        """The source of the pin this transition is about: the one that held it before
        a removal, and the one that holds it after anything else."""
        if self.kind in _REMOVAL_KINDS:
            return self.before_source
        return self.after_source


_REMOVAL_KINDS = frozenset({
    PinTransitionKind.UNPINNED, PinTransitionKind.TERMINAL_GC, PinTransitionKind.TOMBSTONE_CLEARED,
})


def decode_transition_event(
    event_type: str, data: Mapping[str, Any],
) -> PinTransitionReading:
    """Decode a task_pinned / task_unpinned / pin_queue_reordered / pin_owner_changed payload.

    Raises KeyError for a missing required key and ValueError for an
    unrecognised kind, or a pin_owner_changed payload older than schema_version 2.
    """
    if data.get('schema_version') == PIN_SCHEMA_VERSION:
        return PinTransitionReading(
            kind=PinTransitionKind(data['kind']),
            seq=data.get('seq'),
            before_source=read_optional_source(data.get('before_source')),
            after_source=read_optional_source(data.get('after_source')),
            before_order=data.get('before_order'),
            after_order=data.get('after_order'),
            reason=read_reason(data.get('reason')),
            actor=read_actor(data.get('actor')),
            command_id=data.get('command_id'),
            terminal_status=data.get('terminal_status'),
            legacy_new_order=None,
        )
    legacy_kind = _LEGACY_KINDS.get(event_type)
    if legacy_kind is None:
        raise ValueError(
            f'{event_type} has no legacy reading: only a schema_version '
            f'{PIN_SCHEMA_VERSION} payload of this type is decodable',
        )
    new_order = data.get('new_order')
    return PinTransitionReading(
        kind=legacy_kind,
        seq=None,
        before_source=UNKNOWN,
        after_source=UNKNOWN,
        before_order=data.get('previous_pin_order'),
        after_order=data.get('pin_order'),
        reason=UNKNOWN,
        actor=UNKNOWN,
        command_id=None,
        terminal_status=None,
        legacy_new_order=None if new_order is None else tuple(new_order),
    )


def decode_cohort_event(data: Mapping[str, Any], *, task_id: str) -> DispatchCohort:
    """Decode a pin_dispatch_cohort payload."""
    return DispatchCohort(
        project_root=data['project_root'],
        task_id=task_id,
        dispatched_at=datetime.fromisoformat(data['dispatched_at']),
        source=read_source(data.get('source')),
        pin_order=data.get('pin_order'),
    )


def decode_checkpoint_event(data: Mapping[str, Any]) -> PinCheckpoint:
    """Decode a pin_journal_checkpoint payload."""
    return PinCheckpoint(
        project_root=data['project_root'],
        synced_seq=data['synced_seq'],
        effective_at=datetime.fromisoformat(data['effective_at']),
        members=tuple(
            PinMember(
                task_id=m['task_id'],
                source=read_source(m.get('source')),
                pin_order=m.get('pin_order'),
            )
            for m in data.get('members', ())
        ),
    )
