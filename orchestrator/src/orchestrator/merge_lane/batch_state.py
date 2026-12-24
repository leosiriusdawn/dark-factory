"""What the merge lane knows about each request's batches -- alone, cleared, released, in scan -- and its restart rows.

plans/merge-pool-batches-prd.md 6.4 (the state and what a red batch does to it)
and 6.6 (every change is a ``merge_batch_state`` row, replayed at start).
``red_batch_route`` is 6.4's table for a red batch: a scan, or the fallback's reason.
A scan's released member is new again; its release counts toward "released twice" unless
the scan names it uncounted (known-red armed checks only, rotating-schedule PRD 6.12 row 2).
``EntryVerdict`` is the verdict a dispatched entry hands the lane over its own
``MemberTip``s, which ``BatchState.note_verdict`` settles; it lives beside them.
"""
from __future__ import annotations

import uuid
from collections import OrderedDict
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any, ClassVar, Protocol

from shared.merge_evidence import (
    Check,
    Evidence,
    MergeEvidenceDecodeError,
    MergeEvidenceViolation,
    VerdictFacts,
)

from orchestrator.event_store import EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import wire
from orchestrator.merge_lane.batch_rule import Kind
from orchestrator.merge_lane.culprit_scan import (
    FailureEvidence,
    MemberVerdict,
    ScanInput,
    ScanInputViolation,
    ScanMember,
    ScanOutcome,
    ScanVerdict,
)
from orchestrator.merge_lane.ports import EscalationPort
from orchestrator.merge_lane.tested_tree import TestedTree
from orchestrator.merge_lane.types import EscalationRecord, MergeRequest
from orchestrator.verify import VerifyResult

__all__ = [
    'Alone',
    'AloneReason',
    'BatchState',
    'BatchStateStore',
    'BatchStateViolation',
    'ChangeRow',
    'Conviction',
    'ESCALATION_TASK_ID',
    'EntryVerdict',
    'MAX_SKIPPED_ROWS',
    'RebuildFailure',
    'RebuildReport',
    'TAIL_LIMIT',
    'LapseReason',
    'MemberTip',
    'RowChange',
    'check_from_wire',
    'read_change_row',
    'red_batch_route',
    'scan_route',
    'scan_verdict_from_wire',
    'scan_verdict_to_wire',
]


class AloneReason(StrEnum):
    NO_EVIDENCE = 'no_evidence'
    VERIFY_RAISED = 'verify_raised'
    UNSCANNABLE = 'unscannable'
    SCAN_BUSY = 'scan_busy'
    SCAN_FALLBACK = 'scan_fallback'
    RELEASED_TWICE = 'released_twice'
    REBASED_HEAD = 'rebased_head'


class LapseReason(StrEnum):
    """Why a culprit's conviction lapsed instead of blocking it.

    ``moved``: its branch shows another tip than the one scanned. ``unreadable``:
    its branch tip could not be read. ``unscanned``: no tip was scanned for it.
    ``left``: its waiter already settled or cancelled it.
    """

    MOVED = 'moved'
    UNREADABLE = 'unreadable'
    UNSCANNED = 'unscanned'
    LEFT = 'left'


class RowChange(StrEnum):
    SCAN_BEGUN = 'scan_begun'
    SCAN_APPLIED = 'scan_applied'
    SCAN_ABANDONED = 'scan_abandoned'
    ALONE = 'alone'
    UNCLEARED = 'uncleared'
    CLEARED = 'cleared'
    LANDED = 'landed'
    BLOCKED = 'blocked'
    CONVICTED = 'convicted'
    FORGOTTEN = 'forgotten'
    LAPSED = 'lapsed'


class RebuildFailure(StrEnum):
    READ_FAILED = 'read_failed'
    CHECKPOINT_UNDECODABLE = 'checkpoint_undecodable'
    TOO_MANY_SKIPPED = 'too_many_skipped'
    TAIL_FULL = 'tail_full'


#: Rows the rebuild reads after the newest checkpoint; a tail this long fails it
#: (checkpoint_every is at most 1,000, so only failed checkpoint writes reach it).
TAIL_LIMIT = 5000
#: Undecodable tail rows a rebuild skips and counts before it fails.
MAX_SKIPPED_ROWS = 5
_WRITE_FAILURE_STREAK = 3
#: Kinds kept for outcome callbacks not yet run; the oldest goes first past this.
_KEPT_LIMIT = 1024
#: The task id the batch state's L1s are filed under.
ESCALATION_TASK_ID = '__merge_batch_state__'


class BatchStateViolation(ValueError):
    """A call that would break a batch-state invariant; the message names it and the values."""

    def __init__(self, invariant: str, what: str, values: str) -> None:
        super().__init__(f'{invariant}: {what} ({values})')
        self.invariant = invariant


def _require(holds: bool, invariant: str, what: str, values: str) -> None:
    if not holds:
        raise BatchStateViolation(invariant, what, values)


@dataclass(frozen=True)
class MemberTip:
    """An own member of a verified batch and the branch tip it was merged at."""

    request_id: str
    tip: str | None


@dataclass(frozen=True)
class EntryVerdict:
    """A dispatched entry's verdict over its own members, as
    ``orchestrator/src/orchestrator/merge_lane/inflight_verify.py::InflightVerifyRun._entry_verdict``
    builds it for the lane.

    *origin_is_local* records (never steers by) whether the verify ran on this host.
    """

    members: tuple[MemberTip, ...]
    passed: bool
    facts: VerdictFacts | None
    observation_id: str | None
    tree: TestedTree | None
    result: VerifyResult | None
    owner: MergeRequest
    origin_is_local: bool


@dataclass(frozen=True)
class Alone:
    """Why a request verifies alone; requests sent alone together share a ``red_set``."""

    reason: AloneReason
    red_set: str | None


@dataclass(frozen=True)
class Conviction:
    """A scan's culprit, waiting for the merger to block it at the tip that was scanned."""

    tip: str | None
    evidence: FailureEvidence
    checks: tuple[Check, ...]


class BatchStateStore(Protocol):
    """Where the batch state writes its rows and reads them back; ``EventStore`` is one."""

    def emit_checked(self, event_type: EventType, *, data: dict | None = None) -> bool: ...

    def fetch_newest(self, event_type: EventType) -> dict | None: ...

    def fetch_events_after(
        self, event_types: Collection[EventType], after_id: int, limit: int,
    ) -> list[dict]: ...


def red_batch_route(
    facts: VerdictFacts | None, scan: ScanInput | None, *, scanning: bool, busy: bool,
) -> ScanInput | AloneReason:
    """6.4: the scan a batch that did not pass begins, or why its members take the fallback.

    *scan* is the batch's scannable candidate (root known, no blocker), None when it has none.
    """
    if facts is None or facts.evidence is not Evidence.RED:
        return AloneReason.NO_EVIDENCE
    if not scanning or scan is None:
        return AloneReason.UNSCANNABLE
    if busy:
        return AloneReason.SCAN_BUSY
    return scan


def scan_route(
    own_members: int, passed: bool, facts: VerdictFacts | None, scan: ScanInput | None, *, scanning: bool,
    busy: bool,
) -> ScanInput | AloneReason | None:
    """A dispatched entry's verdict: None when it settles nothing (a pass, or fewer than two own members),
    else ``red_batch_route``'s scan or fallback reason."""
    if passed or own_members < 2:
        return None
    return red_batch_route(facts, scan, scanning=scanning, busy=busy)


# ---------------------------------------------------------------------------
# The persisted tables and the moves every transition is made of
# ---------------------------------------------------------------------------


@dataclass
class _Tables:
    alone: dict[str, Alone] = field(default_factory=dict)
    cleared: dict[str, str] = field(default_factory=dict)
    releases: dict[str, int] = field(default_factory=dict)
    convictions: dict[str, Conviction] = field(default_factory=dict)
    scans: dict[str, ScanInput] = field(default_factory=dict)

    def kind(self, request_id: str, tip: str | None) -> Kind:
        cleared_at = self.cleared.get(request_id)
        return Kind.CLEARED if tip is not None and cleared_at == tip else Kind.NEW

    def holds(self, request_id: str) -> bool:
        return any(request_id in table for table in (self.alone, self.cleared, self.releases, self.convictions))


def _split_fallback(tables: _Tables, members: Iterable[MemberTip]) -> tuple[list[str], list[str]]:
    """D13: of a batch taking the fallback, the members that verify alone and the cleared ones that become new."""
    new: list[str] = []
    cleared: list[str] = []
    for member in members:
        (cleared if tables.kind(member.request_id, member.tip) is Kind.CLEARED else new).append(member.request_id)
    return new, cleared


def _send_alone(tables: _Tables, request_ids: Iterable[str], alone: Alone) -> None:
    for request_id in request_ids:
        tables.alone[request_id] = alone


def _unclear(tables: _Tables, request_ids: Iterable[str]) -> None:
    for request_id in request_ids:
        tables.cleared.pop(request_id, None)


def _take_fallback(tables: _Tables, members: Iterable[MemberTip], red_set: str, reason: AloneReason) -> None:
    new, cleared = _split_fallback(tables, members)
    _send_alone(tables, new, Alone(reason=reason, red_set=red_set))
    _unclear(tables, cleared)


def _release(tables: _Tables, request_id: str, *, counted: bool) -> None:
    """D11: a released request is new again, and alone on its second counted release."""
    tables.cleared.pop(request_id, None)
    if not counted:
        return
    count = tables.releases.get(request_id, 0) + 1
    tables.releases[request_id] = count
    if count >= 2:
        tables.alone[request_id] = Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)


def _culprits_without_evidence(verdict: ScanVerdict, evidence: Mapping[str, Any]) -> list[str]:
    """The verdict's culprits that have no failure evidence; a conviction needs it."""
    culprits = {rid for rid, v in verdict.members.items() if v is MemberVerdict.CULPRIT}
    return sorted(culprits - set(evidence))


def _scan_members(scan: ScanInput) -> tuple[MemberTip, ...]:
    return tuple(MemberTip(m.request_id, m.tip) for m in scan.members)


# ---------------------------------------------------------------------------
# Wire decoding: a bad field is refused by its dotted path
# ---------------------------------------------------------------------------

def _constructed(at: str, build: Callable[[], Any]) -> Any:
    """*build*'s value, with a value-type invariant it breaks reported as a decode error at *at*."""
    try:
        return build()
    except (MergeEvidenceViolation, ScanInputViolation) as exc:
        raise MergeEvidenceDecodeError(at or '<row>', None, str(exc)) from None


def check_from_wire(data: object, at: str) -> Check:
    """The check ``Check.to_event_data`` wrote, read at *at*; ``MergeEvidenceDecodeError`` names a bad field by its path."""
    try:
        return _constructed(at, lambda: Check.from_event_data(data))
    except MergeEvidenceDecodeError as exc:
        raise MergeEvidenceDecodeError(wire.path(at, exc.field), exc.value, str(exc)) from None


def _checks_to_wire(checks: Iterable[Check]) -> list[dict[str, Any]]:
    return [check.to_event_data() for check in checks]


def _checks_from_wire(row: Mapping[str, Any], at: str, key: str) -> tuple[Check, ...]:
    where = wire.path(at, key)
    return tuple(check_from_wire(raw, f'{where}[{i}]') for i, raw in enumerate(wire.field(row, at, key, list)))


def _evidence_to_wire(evidence: FailureEvidence) -> dict[str, Any]:
    return {'category': str(evidence.category), 'cause_hint': evidence.cause_hint, 'report': evidence.report}


def _evidence_from_wire(data: object, at: str) -> FailureEvidence:
    row = wire.mapping(data, at)
    return FailureEvidence(
        category=wire.field(row, at, 'category', str),
        cause_hint=wire.field(row, at, 'cause_hint', str, optional=True),
        report=wire.field(row, at, 'report', str),
    )


def _scan_to_wire(scan: ScanInput) -> dict[str, Any]:
    return {
        'observation_id': scan.observation_id,
        'root_commit': scan.root_commit,
        'base_commit': scan.base_commit,
        'tip_commit': scan.tip_commit,
        'members': [{'request_id': m.request_id, 'tip': m.tip, 'own_tree': m.own_tree} for m in scan.members],
        'checks': _checks_to_wire(scan.checks),
        'complete': scan.complete,
        'red_test_modules': sorted(scan.red_test_modules),
        'tree_task_ids': sorted(scan.tree_task_ids),
    }


def _scan_member_from_wire(data: object, at: str) -> ScanMember:
    row = wire.mapping(data, at)
    return ScanMember(
        request_id=wire.field(row, at, 'request_id', str),
        tip=wire.field(row, at, 'tip', str, optional=True),
        own_tree=wire.field(row, at, 'own_tree', str, optional=True),
    )


def _scan_from_wire(data: object, at: str) -> ScanInput:
    row = wire.mapping(data, at)
    members_at = wire.path(at, 'members')
    members = tuple(
        _scan_member_from_wire(raw, f'{members_at}[{i}]') for i, raw in enumerate(wire.field(row, at, 'members', list))
    )
    checks = _checks_from_wire(row, at, 'checks')
    return _constructed(at, lambda: ScanInput(
        observation_id=wire.field(row, at, 'observation_id', str),
        root_commit=wire.field(row, at, 'root_commit', str),
        base_commit=wire.field(row, at, 'base_commit', str),
        tip_commit=wire.field(row, at, 'tip_commit', str),
        members=members,
        checks=checks,
        complete=wire.field(row, at, 'complete', bool),
        red_test_modules=frozenset(wire.strings(row, at, 'red_test_modules')),
        tree_task_ids=_tree_task_ids_from_wire(row, at),
    ))


def _tree_task_ids_from_wire(row: Mapping[str, Any], at: str) -> frozenset[str]:
    """A scan's tree tasks; a scan written before task 15335 names none."""
    if 'tree_task_ids' not in row:
        return frozenset()
    return frozenset(wire.strings(row, at, 'tree_task_ids'))


def scan_verdict_to_wire(verdict: ScanVerdict) -> dict[str, Any]:
    """*verdict* as the ``scan_applied`` row (and the ``merge_scan`` row) carries it."""
    return {
        'outcome': verdict.outcome.value,
        'members': {rid: v.value for rid, v in verdict.members.items()},
        'culprit_checks': {rid: _checks_to_wire(checks) for rid, checks in verdict.culprit_checks.items()},
        'main_failed': _checks_to_wire(verdict.main_failed),
        'ahead_failed': _checks_to_wire(verdict.ahead_failed),
        'dropped': _checks_to_wire(verdict.dropped),
    }


def scan_verdict_from_wire(data: object, at: str) -> ScanVerdict:
    """The verdict ``scan_verdict_to_wire`` wrote, read at *at*; ``MergeEvidenceDecodeError`` names a bad field."""
    row = wire.mapping(data, at)
    members_at = wire.path(at, 'members')
    raw_members = wire.mapping(wire.field(row, at, 'members', dict), members_at)
    culprits_at = wire.path(at, 'culprit_checks')
    raw_culprits = wire.mapping(wire.field(row, at, 'culprit_checks', dict), culprits_at)
    return ScanVerdict(
        outcome=wire.member(ScanOutcome, row, at, 'outcome'),
        members={rid: wire.member(MemberVerdict, raw_members, members_at, rid) for rid in raw_members},
        culprit_checks={rid: _checks_from_wire(raw_culprits, culprits_at, rid) for rid in raw_culprits},
        main_failed=_checks_from_wire(row, at, 'main_failed'),
        ahead_failed=_checks_from_wire(row, at, 'ahead_failed'),
        dropped=_checks_from_wire(row, at, 'dropped'),
    )


def _alone_from_wire(data: object, at: str) -> Alone:
    row = wire.mapping(data, at)
    return Alone(reason=wire.member(AloneReason, row, at, 'reason'), red_set=wire.field(row, at, 'red_set', str, optional=True))


def _conviction_to_wire(conviction: Conviction) -> dict[str, Any]:
    return {
        'tip': conviction.tip,
        'evidence': _evidence_to_wire(conviction.evidence),
        'checks': _checks_to_wire(conviction.checks),
    }


def _conviction_from_wire(data: object, at: str) -> Conviction:
    row = wire.mapping(data, at)
    return Conviction(
        tip=wire.field(row, at, 'tip', str, optional=True),
        evidence=_evidence_from_wire(wire.field(row, at, 'evidence', dict), wire.path(at, 'evidence')),
        checks=_checks_from_wire(row, at, 'checks'),
    )


def _tables_to_wire(tables: _Tables) -> dict[str, Any]:
    return {
        'alone': {rid: {'reason': a.reason.value, 'red_set': a.red_set} for rid, a in tables.alone.items()},
        'cleared': dict(tables.cleared),
        'releases': dict(tables.releases),
        'convictions': {rid: _conviction_to_wire(c) for rid, c in tables.convictions.items()},
        'scans': [_scan_to_wire(scan) for scan in tables.scans.values()],
    }


def _keyed(data: Mapping[str, Any], key: str, kind: type) -> dict[str, Any]:
    table = wire.field(data, '', key, dict)
    for rid, value in table.items():
        if type(value) is not kind:
            raise MergeEvidenceDecodeError(f'{key}.{rid}', value, f'expected {kind.__name__}')
    return dict(table)


def _tables_from_wire(data: object) -> _Tables:
    row = wire.mapping(data, '')
    scans = (_scan_from_wire(raw, f'scans[{i}]') for i, raw in enumerate(wire.field(row, '', 'scans', list)))
    return _Tables(
        alone={rid: _alone_from_wire(raw, f'alone.{rid}') for rid, raw in _keyed(row, 'alone', dict).items()},
        cleared=_keyed(row, 'cleared', str),
        releases=_keyed(row, 'releases', int),
        convictions={
            rid: _conviction_from_wire(raw, f'convictions.{rid}') for rid, raw in _keyed(row, 'convictions', dict).items()
        },
        scans={scan.observation_id: scan for scan in scans},
    )


def _checkpoint_age(checkpoint: Mapping[str, Any], now: float) -> float:
    raw = checkpoint.get('timestamp')
    try:
        return now - datetime.fromisoformat(str(raw)).timestamp()
    except ValueError:
        raise MergeEvidenceDecodeError('timestamp', raw, 'not an ISO-8601 time') from None


def _drop_unrecovered(tables: _Tables, recovered: Collection[str]) -> None:
    """State for a request that was not recovered is dropped, and so is a scan none of whose members was."""
    for table in (tables.alone, tables.cleared, tables.releases, tables.convictions):
        for rid in [rid for rid in table if rid not in recovered]:
            del table[rid]
    for obs in [obs for obs, scan in tables.scans.items() if not any(m.request_id in recovered for m in scan.members)]:
        del tables.scans[obs]


# ---------------------------------------------------------------------------
# The changes: each is one row, written and then applied by the one transition
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _AloneChange:
    CHANGE: ClassVar[RowChange] = RowChange.ALONE
    request_ids: tuple[str, ...]
    red_set: str | None
    reason: AloneReason
    scanning: bool

    def to_row(self) -> dict[str, Any]:
        return {
            'change': self.CHANGE.value, 'request_ids': list(self.request_ids), 'red_set': self.red_set,
            'reason': self.reason.value, 'scanning': self.scanning,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _AloneChange:
        return cls(
            request_ids=tuple(wire.strings(row, '', 'request_ids')),
            red_set=wire.field(row, '', 'red_set', str, optional=True),
            reason=wire.member(AloneReason, row, '', 'reason'),
            scanning=wire.field(row, '', 'scanning', bool),
        )

    def read(self) -> ChangeRow:
        return ChangeRow(
            self.CHANGE, red_set=self.red_set, scanning=self.scanning, request_ids=self.request_ids,
            alone_reason=self.reason,
        )

    def apply(self, tables: _Tables) -> None:
        _send_alone(tables, self.request_ids, Alone(reason=self.reason, red_set=self.red_set))


@dataclass(frozen=True)
class _UnclearedChange:
    CHANGE: ClassVar[RowChange] = RowChange.UNCLEARED
    request_ids: tuple[str, ...]
    red_set: str | None
    scanning: bool

    def to_row(self) -> dict[str, Any]:
        return {
            'change': self.CHANGE.value, 'request_ids': list(self.request_ids), 'red_set': self.red_set,
            'scanning': self.scanning,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _UnclearedChange:
        return cls(
            request_ids=tuple(wire.strings(row, '', 'request_ids')),
            red_set=wire.field(row, '', 'red_set', str, optional=True),
            scanning=wire.field(row, '', 'scanning', bool),
        )

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, red_set=self.red_set, scanning=self.scanning, request_ids=self.request_ids)

    def apply(self, tables: _Tables) -> None:
        _unclear(tables, self.request_ids)


@dataclass(frozen=True)
class _ClearedChange:
    """Cleared at a tip; ``kind`` is the kind it had, the sound outcome of a new request."""

    CHANGE: ClassVar[RowChange] = RowChange.CLEARED
    request_id: str
    tip: str
    kind: Kind

    def to_row(self) -> dict[str, Any]:
        return {'change': self.CHANGE.value, 'request_id': self.request_id, 'tip': self.tip, 'kind': self.kind.value}

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _ClearedChange:
        return cls(
            request_id=wire.field(row, '', 'request_id', str),
            tip=wire.field(row, '', 'tip', str),
            kind=wire.member(Kind, row, '', 'kind'),
        )

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, kind=self.kind, request_ids=(self.request_id,), tip=self.tip)

    def apply(self, tables: _Tables) -> None:
        tables.cleared[self.request_id] = self.tip


@dataclass(frozen=True)
class _OutcomeChange:
    """An outcome recorded with the request's kind: ``landed`` changes no table, ``convicted`` ends the conviction."""

    CHANGE: ClassVar[RowChange] = RowChange.LANDED
    request_id: str
    kind: Kind

    def to_row(self) -> dict[str, Any]:
        return {'change': self.CHANGE.value, 'request_id': self.request_id, 'kind': self.kind.value}

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _OutcomeChange:
        return cls(request_id=wire.field(row, '', 'request_id', str), kind=wire.member(Kind, row, '', 'kind'))

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, kind=self.kind, request_ids=(self.request_id,))

    def apply(self, tables: _Tables) -> None:
        return None


@dataclass(frozen=True)
class _ConvictedChange(_OutcomeChange):
    CHANGE: ClassVar[RowChange] = RowChange.CONVICTED

    def apply(self, tables: _Tables) -> None:
        tables.convictions.pop(self.request_id, None)


@dataclass(frozen=True)
class _BlockedChange:
    """Blocked on its own red verify; the others of its red set (``released``) are new requests again (L9)."""

    CHANGE: ClassVar[RowChange] = RowChange.BLOCKED
    request_id: str
    kind: Kind
    red_set: str | None
    released: tuple[str, ...]

    def to_row(self) -> dict[str, Any]:
        return {
            'change': self.CHANGE.value, 'request_id': self.request_id, 'kind': self.kind.value,
            'red_set': self.red_set, 'released': list(self.released),
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _BlockedChange:
        return cls(
            request_id=wire.field(row, '', 'request_id', str),
            kind=wire.member(Kind, row, '', 'kind'),
            red_set=wire.field(row, '', 'red_set', str, optional=True),
            released=tuple(wire.strings(row, '', 'released')),
        )

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, kind=self.kind, red_set=self.red_set, request_ids=(self.request_id,))

    def apply(self, tables: _Tables) -> None:
        for request_id in self.released:
            tables.alone.pop(request_id, None)
            tables.cleared.pop(request_id, None)


@dataclass(frozen=True)
class _ForgottenChange:
    CHANGE: ClassVar[RowChange] = RowChange.FORGOTTEN
    request_id: str

    def to_row(self) -> dict[str, Any]:
        return {'change': self.CHANGE.value, 'request_id': self.request_id}

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _ForgottenChange:
        return cls(request_id=wire.field(row, '', 'request_id', str))

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, request_ids=(self.request_id,))

    def apply(self, tables: _Tables) -> None:
        for table in (tables.alone, tables.cleared, tables.releases, tables.convictions):
            table.pop(self.request_id, None)


@dataclass(frozen=True)
class _LapsedChange:
    """A culprit's conviction lapsed, with why and the tip read when there was one; its release count is kept."""

    CHANGE: ClassVar[RowChange] = RowChange.LAPSED
    request_id: str
    reason: LapseReason
    tip: str | None

    def to_row(self) -> dict[str, Any]:
        return {
            'change': self.CHANGE.value, 'request_id': self.request_id, 'reason': self.reason.value,
            'tip': self.tip,
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _LapsedChange:
        return cls(
            request_id=wire.field(row, '', 'request_id', str),
            reason=wire.member(LapseReason, row, '', 'reason'),
            tip=wire.field(row, '', 'tip', str, optional=True),
        )

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, request_ids=(self.request_id,), tip=self.tip)

    def apply(self, tables: _Tables) -> None:
        tables.convictions.pop(self.request_id, None)


@dataclass(frozen=True)
class _ScanBegunChange:
    CHANGE: ClassVar[RowChange] = RowChange.SCAN_BEGUN
    scan: ScanInput

    def to_row(self) -> dict[str, Any]:
        return {'change': self.CHANGE.value, 'scan': _scan_to_wire(self.scan)}

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _ScanBegunChange:
        return cls(scan=_scan_from_wire(wire.field(row, '', 'scan', dict), 'scan'))

    def read(self) -> ChangeRow:
        return ChangeRow(
            self.CHANGE, request_ids=tuple(m.request_id for m in self.scan.members),
            observation_id=self.scan.observation_id,
        )

    def apply(self, tables: _Tables) -> None:
        tables.scans[self.scan.observation_id] = self.scan


@dataclass(frozen=True)
class _ScanAppliedChange:
    CHANGE: ClassVar[RowChange] = RowChange.SCAN_APPLIED
    observation_id: str
    verdict: ScanVerdict
    evidence: Mapping[str, FailureEvidence]
    uncounted: frozenset[str] = frozenset()

    def to_row(self) -> dict[str, Any]:
        return {
            'change': self.CHANGE.value, 'observation_id': self.observation_id,
            'verdict': scan_verdict_to_wire(self.verdict),
            'evidence': {rid: _evidence_to_wire(e) for rid, e in self.evidence.items()},
            'uncounted_releases': sorted(self.uncounted),
        }

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _ScanAppliedChange:
        raw_evidence = wire.field(row, '', 'evidence', dict)
        verdict = scan_verdict_from_wire(wire.field(row, '', 'verdict', dict), 'verdict')
        missing = _culprits_without_evidence(verdict, raw_evidence)
        if missing:
            raise MergeEvidenceDecodeError('evidence', missing, 'a culprit has no failure evidence')
        return cls(
            observation_id=wire.field(row, '', 'observation_id', str),
            verdict=verdict,
            evidence={rid: _evidence_from_wire(raw, f'evidence.{rid}') for rid, raw in raw_evidence.items()},
            uncounted=_uncounted_from_row(row),
        )

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, observation_id=self.observation_id)

    def apply(self, tables: _Tables) -> None:
        scan = tables.scans.pop(self.observation_id, None)
        if scan is None:
            return
        fallback: list[MemberTip] = []
        for member in _scan_members(scan):
            verdict = self.verdict.members.get(member.request_id)
            if verdict is MemberVerdict.FALLBACK:
                fallback.append(member)
            elif verdict is not None:
                self._apply_member(tables, member, verdict)
        _take_fallback(tables, fallback, self.observation_id, AloneReason.SCAN_FALLBACK)

    def _apply_member(self, tables: _Tables, member: MemberTip, verdict: MemberVerdict) -> None:
        rid = member.request_id
        if verdict is MemberVerdict.CULPRIT:
            checks = tuple(self.verdict.culprit_checks.get(rid, ()))
            tables.convictions[rid] = Conviction(tip=member.tip, evidence=self.evidence[rid], checks=checks)
        elif verdict is MemberVerdict.CLEARED and member.tip is not None:
            tables.cleared[rid] = member.tip
        elif verdict is MemberVerdict.RELEASED:
            _release(tables, rid, counted=rid not in self.uncounted)


def _uncounted_from_row(row: Mapping[str, Any]) -> frozenset[str]:
    """A scan_applied row's uncounted releases; a row written before task 12442 has none."""
    if 'uncounted_releases' not in row:
        return frozenset()
    return frozenset(wire.strings(row, '', 'uncounted_releases'))


@dataclass(frozen=True)
class _ScanAbandonedChange:
    CHANGE: ClassVar[RowChange] = RowChange.SCAN_ABANDONED
    observation_id: str

    def to_row(self) -> dict[str, Any]:
        return {'change': self.CHANGE.value, 'observation_id': self.observation_id}

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> _ScanAbandonedChange:
        return cls(observation_id=wire.field(row, '', 'observation_id', str))

    def read(self) -> ChangeRow:
        return ChangeRow(self.CHANGE, observation_id=self.observation_id)

    def apply(self, tables: _Tables) -> None:
        scan = tables.scans.pop(self.observation_id, None)
        if scan is not None:
            _take_fallback(tables, _scan_members(scan), self.observation_id, AloneReason.SCAN_FALLBACK)


_Change = (
    _AloneChange | _UnclearedChange | _ClearedChange | _OutcomeChange | _BlockedChange
    | _ForgottenChange | _LapsedChange | _ScanBegunChange | _ScanAppliedChange | _ScanAbandonedChange
)

_CHANGES: Mapping[RowChange, Callable[[Mapping[str, Any]], _Change]] = MappingProxyType({
    cls.CHANGE: cls.from_row
    for cls in (
        _AloneChange, _UnclearedChange, _ClearedChange, _OutcomeChange, _ConvictedChange, _BlockedChange,
        _ForgottenChange, _LapsedChange, _ScanBegunChange, _ScanAppliedChange, _ScanAbandonedChange,
    )
})


def _decode_change(data: object) -> _Change:
    """One ``merge_batch_state`` row's change; ``MergeEvidenceDecodeError`` names a bad field."""
    row = wire.mapping(data, '')
    return _CHANGES[wire.member(RowChange, row, '', 'change')](row)


@dataclass(frozen=True)
class ChangeRow:
    """A ``merge_batch_state`` row read back: its change and the fields other modules read of it.

    ``kind`` is the kind the request had, on a cleared, outcome or blocked row.
    ``red_set`` is the row's red set, on an alone, uncleared or blocked row.
    ``scanning`` is whether scanning was on, on an alone or uncleared row (a
    batch sent to the fallback). ``request_ids`` are the requests the row
    changes: a scan's members on a scan_begun row, none on a scan's end.
    ``tip`` is the tip of a cleared or lapsed row, ``observation_id`` the
    scan's on a scan row, ``alone_reason`` the reason of an alone row. A
    field the change does not carry is None.
    """

    change: RowChange
    kind: Kind | None = None
    red_set: str | None = None
    scanning: bool | None = None
    request_ids: tuple[str, ...] = ()
    tip: str | None = None
    observation_id: str | None = None
    alone_reason: AloneReason | None = None


def read_change_row(data: object) -> ChangeRow:
    """One ``merge_batch_state`` row, decoded as the rebuild decodes it; ``MergeEvidenceDecodeError`` names a bad field."""
    return _decode_change(data).read()


def _apply(tables: _Tables, row: Mapping[str, Any]) -> None:
    """The one transition: live changes and the rebuild's replay both go through it (R1)."""
    _decode_change(row).apply(tables)


def _replay(tables: _Tables, tail: Sequence[Mapping[str, Any]]) -> tuple[int, int]:
    """Apply each decodable tail row; returns (rows applied, rows skipped)."""
    applied = skipped = 0
    for event in tail:
        try:
            change = _decode_change(event.get('data'))
        except MergeEvidenceDecodeError:
            skipped += 1
            continue
        change.apply(tables)
        applied += 1
    return applied, skipped


@dataclass(frozen=True)
class RebuildReport:
    """What one start's rebuild did; written as the ``merge_batch_state_rebuild`` row."""

    ok: bool
    reason: RebuildFailure | None
    checkpoint_age_secs: float | None
    rows_applied: int
    rows_skipped: int

    def to_row(self) -> dict[str, Any]:
        return {
            'ok': self.ok,
            'reason': None if self.reason is None else self.reason.value,
            'checkpoint_age_secs': self.checkpoint_age_secs,
            'rows_applied': self.rows_applied,
            'rows_skipped': self.rows_skipped,
        }


class _RebuildFailed(Exception):
    def __init__(self, reason: RebuildFailure, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason


# ---------------------------------------------------------------------------
# The owner
# ---------------------------------------------------------------------------


class BatchState:
    """One lane's batch state; ``SpeculativeMergeWorker`` holds one for its lifetime."""

    def __init__(
        self,
        *,
        store: BatchStateStore | None,
        escalations: EscalationPort,
        settings: MergeEvidenceConfig,
        now: Callable[[], float],
    ) -> None:
        self._store = store
        self._escalations = escalations
        self._settings = settings
        self._now = now
        self._tables = _Tables()
        self._tested: dict[str, str | None] = {}
        self._kept: OrderedDict[str, Kind] = OrderedDict()
        self._changes_since_checkpoint = 0
        self._write_failures = 0
        self._rebuilt_ok: bool | None = None

    # -- reads ---------------------------------------------------------------

    @property
    def rebuilt_ok(self) -> bool | None:
        """Whether this start's rebuild succeeded; None before it ran."""
        return self._rebuilt_ok

    def alone(self, request_id: str) -> bool:
        return request_id in self._tables.alone

    def alone_reason(self, request_id: str) -> Alone | None:
        return self._tables.alone.get(request_id)

    def cleared_at(self, request_id: str) -> str | None:
        """The tip the request was cleared at, or None; at any other tip it is new."""
        return self._tables.cleared.get(request_id)

    def kind(self, request_id: str, tip: str | None) -> Kind:
        return self._tables.kind(request_id, tip)

    def in_scan(self, request_id: str) -> bool:
        if request_id in self._tables.convictions:
            return True
        return any(m.request_id == request_id for scan in self._tables.scans.values() for m in scan.members)

    def pending_convictions(self) -> Mapping[str, Conviction]:
        return MappingProxyType(dict(self._tables.convictions))

    def open_scans(self) -> tuple[ScanInput, ...]:
        return tuple(self._tables.scans.values())

    # -- changes -------------------------------------------------------------

    def verify_alone(
        self, request_ids: Collection[str], *, red_set: str | None, reason: AloneReason, scanning: bool,
    ) -> None:
        _require(bool(request_ids), 'alone', 'requests sent alone need a request', f'red_set={red_set!r}')
        self._commit(_AloneChange(tuple(request_ids), red_set, reason, scanning))

    def unclear(self, request_ids: Collection[str], *, red_set: str | None, scanning: bool) -> None:
        _require(bool(request_ids), 'uncleared', 'requests made new need a request', f'red_set={red_set!r}')
        self._commit(_UnclearedChange(tuple(request_ids), red_set, scanning))

    def clear(self, request_id: str, tip: str) -> None:
        self._commit(_ClearedChange(request_id, tip, self.kind(request_id, tip)))

    def note_blocked(self, request_id: str) -> tuple[str, ...]:
        """The release rule (L9): the others of the blocked request's red set, now new requests."""
        alone = self._tables.alone.get(request_id)
        red_set = None if alone is None else alone.red_set
        released = () if red_set is None else tuple(sorted(
            rid for rid, other in self._tables.alone.items() if rid != request_id and other.red_set == red_set
        ))
        kind = self.kind(request_id, self._tested.get(request_id))
        self._commit(_BlockedChange(request_id, kind, red_set, released))
        return released

    def note_verdict(
        self,
        members: Sequence[MemberTip],
        *,
        passed: bool,
        facts: VerdictFacts | None,
        observation_id: str | None,
        scan: ScanInput | None,
        scanning: bool,
        scan_busy: bool,
    ) -> bool:
        """A dispatched entry's verdict over its own members (6.4's table); True when it began *scan*."""
        for member in members:
            self._tested[member.request_id] = member.tip
        route = scan_route(len(members), passed, facts, scan, scanning=scanning, busy=scan_busy)
        if route is None:
            return False
        if isinstance(route, ScanInput):
            self.begin_scan(route)
            return True
        self._fallback(members, observation_id or uuid.uuid4().hex, route, scanning=scanning)
        return False

    def note_outcome(self, request_id: str, *, landed: bool) -> None:
        """A request's outcome was delivered; a landing is recorded with the kind it had."""
        kind = self._kept.pop(request_id, None)
        if kind is None:
            kind = self.kind(request_id, self._tested.get(request_id))
        if landed:
            self._commit(_OutcomeChange(request_id, kind))

    def forget(self, request_id: str) -> None:
        """The request left the lane; its kind is kept for its outcome callback, which removes it."""
        self._kept[request_id] = self.kind(request_id, self._tested.pop(request_id, None))
        self._kept.move_to_end(request_id)
        while len(self._kept) > _KEPT_LIMIT:
            self._kept.popitem(last=False)
        if self._tables.holds(request_id):
            self._commit(_ForgottenChange(request_id))

    def begin_scan(self, scan: ScanInput) -> None:
        obs = scan.observation_id
        _require(obs not in self._tables.scans, 'scan_begun', 'a scan of this observation is open', f'{obs=}')
        self._commit(_ScanBegunChange(scan))

    def apply_scan(
        self, observation_id: str, verdict: ScanVerdict, evidence: Mapping[str, FailureEvidence],
        uncounted: Collection[str] = (),
    ) -> None:
        scan = self._open_scan(observation_id)
        listed = {m.request_id for m in scan.members}
        strays = sorted(set(verdict.members) - listed)
        _require(not strays, 'scan_applied', 'the verdict names requests the scan does not hold', f'{strays=}')
        missing = _culprits_without_evidence(verdict, evidence)
        _require(not missing, 'scan_applied', 'a culprit has no failure evidence', f'{missing=}')
        strays = sorted(rid for rid in uncounted if verdict.members.get(rid) is not MemberVerdict.RELEASED)
        _require(
            not strays, 'scan_applied', 'an uncounted release names a member the scan did not release',
            f'{strays=}',
        )
        self._commit(_ScanAppliedChange(
            observation_id, verdict, MappingProxyType(dict(evidence)), frozenset(uncounted),
        ))

    def abandon_scan(self, observation_id: str) -> None:
        self._open_scan(observation_id)
        self._commit(_ScanAbandonedChange(observation_id))

    def conviction_applied(self, request_id: str) -> None:
        conviction = self._tables.convictions.get(request_id)
        if conviction is None:
            raise BatchStateViolation('convicted', 'no conviction is pending', f'{request_id=}')
        self._commit(_ConvictedChange(request_id, self.kind(request_id, conviction.tip)))

    def lapse_conviction(self, request_id: str, reason: LapseReason, tip: str | None = None) -> None:
        """The culprit cannot be blocked for *reason* (*tip* is the one read, if any): it is no longer in scan."""
        _require(
            request_id in self._tables.convictions, 'lapsed', 'no conviction is pending', f'{request_id=}',
        )
        self._commit(_LapsedChange(request_id, reason, tip))

    # -- restart -------------------------------------------------------------

    def rebuild(self, recovered: Collection[str]) -> RebuildReport:
        """Restore the state from the newest checkpoint, the rows after it and the *recovered* requests (6.6)."""
        if self._store is None:
            report = RebuildReport(ok=True, reason=None, checkpoint_age_secs=None, rows_applied=0, rows_skipped=0)
        else:
            report = self._rebuild_from(self._store, recovered)
            self._write(EventType.merge_batch_state_rebuild, report.to_row())
            self._checkpoint()
        self._rebuilt_ok = report.ok
        return report

    def _rebuild_from(self, store: BatchStateStore, recovered: Collection[str]) -> RebuildReport:
        try:
            tables, age, applied, skipped = self._restored(store)
        except _RebuildFailed as failed:
            self._tables = _Tables()
            self._file_l1(f'merge batch state rebuild failed: {failed.reason.value}', str(failed))
            return RebuildReport(ok=False, reason=failed.reason, checkpoint_age_secs=None, rows_applied=0,
                                 rows_skipped=0)
        _drop_unrecovered(tables, recovered)
        self._tables = tables
        return RebuildReport(ok=True, reason=None, checkpoint_age_secs=age, rows_applied=applied,
                             rows_skipped=skipped)

    def _restored(self, store: BatchStateStore) -> tuple[_Tables, float | None, int, int]:
        try:
            checkpoint = store.fetch_newest(EventType.merge_batch_state_checkpoint)
            after_id = 0 if checkpoint is None else int(checkpoint['id'])
            tail = store.fetch_events_after([EventType.merge_batch_state], after_id, TAIL_LIMIT)
        except Exception as exc:
            # The store is a port: whatever its read raises (sqlite, the disk, a
            # corrupt data column, a store that is no database) is a failed read,
            # and a failed read starts the state empty rather than stopping the lane.
            raise _RebuildFailed(RebuildFailure.READ_FAILED, f'a read raised: {exc!r}') from exc
        if len(tail) >= TAIL_LIMIT:
            raise _RebuildFailed(RebuildFailure.TAIL_FULL, f'{len(tail)} rows after the checkpoint fill the read')
        try:
            tables = _Tables() if checkpoint is None else _tables_from_wire(checkpoint.get('data'))
            age = None if checkpoint is None else _checkpoint_age(checkpoint, self._now())
        except MergeEvidenceDecodeError as exc:
            raise _RebuildFailed(RebuildFailure.CHECKPOINT_UNDECODABLE, f'checkpoint: {exc}') from exc
        applied, skipped = _replay(tables, tail)
        if skipped > MAX_SKIPPED_ROWS:
            raise _RebuildFailed(
                RebuildFailure.TOO_MANY_SKIPPED, f'{skipped} of {len(tail)} rows could not be decoded',
            )
        return tables, age, applied, skipped

    # -- internals -----------------------------------------------------------

    def _open_scan(self, observation_id: str) -> ScanInput:
        scan = self._tables.scans.get(observation_id)
        if scan is None:
            raise BatchStateViolation('scan', 'no scan of this observation is open', f'{observation_id=}')
        return scan

    def _fallback(
        self, members: Sequence[MemberTip], red_set: str, reason: AloneReason, *, scanning: bool,
    ) -> None:
        new, cleared = _split_fallback(self._tables, members)
        if new:
            self.verify_alone(new, red_set=red_set, reason=reason, scanning=scanning)
        if cleared:
            self.unclear(cleared, red_set=red_set, scanning=scanning)

    def _commit(self, change: _Change) -> None:
        row = change.to_row()
        self._write(EventType.merge_batch_state, row)
        _apply(self._tables, row)
        self._changes_since_checkpoint += 1
        if self._changes_since_checkpoint >= self._settings.checkpoint_every:
            self._checkpoint()

    def _checkpoint(self) -> None:
        self._write(EventType.merge_batch_state_checkpoint, _tables_to_wire(self._tables))
        self._changes_since_checkpoint = 0

    def _write(self, event_type: EventType, data: dict[str, Any]) -> None:
        if self._store is None:
            return
        if self._store.emit_checked(event_type, data=data):
            self._write_failures = 0
            return
        self._write_failures += 1
        if self._write_failures == _WRITE_FAILURE_STREAK:
            self._file_l1(
                f'merge batch state: {_WRITE_FAILURE_STREAK} row writes failed in a row',
                f'the last failed write was a {event_type.value} row; the state still changes in memory',
            )

    def _file_l1(self, summary: str, detail: str) -> None:
        self._escalations.file(EscalationRecord(
            task_id=ESCALATION_TASK_ID,
            agent_role='orchestrator-merge-batch-state',
            severity='blocking',
            level=1,
            category='infra_issue',
            summary=summary,
            detail=detail,
            suggested_action=(
                'The merge lane batch state (alone, cleared, scans) restarted empty or may not survive '
                'the next restart, as every restart did before task 11051; batching continues. Check '
                'the events db the orchestrator writes.'
            ),
        ))
