"""The records of one merge-chain round, as the merge lane writes them.

The wire types of plans/merge-chain-visibility-prd.md §8.1. A round is minted
when a deep chain is planned (``ChainRoundStarted``) and settled once at its
exit (``ChainRoundSettled``). A record the ledger could not write becomes a
``ChainRecordRejected``. Invariants I2-I4 hold at construction, so a decoded
record obeys them too. ``check_settle_covers_round`` holds the one I3 clause
that needs both records. ``from_event_data`` raises ``ChainRecordError``
naming the field and value for an unknown enum value, or a missing or
ill-typed field (I5). ``audit_round_records`` re-checks a window of stored
rows: a row that breaks I2-I5 does not decode, and is counted without failing
the audit, whose ``ok`` reads only its violations and its refusal.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Any, TypeVar

from shared.merge_evidence import NoEvidence

__all__ = [
    'NO_DEEP_VERIFIES_NOTE',
    'NO_ROUND_RECORDS_REFUSAL',
    'ChainAudit',
    'ChainFault',
    'ChainFinal',
    'ChainMember',
    'ChainOutcome',
    'ChainRecordError',
    'ChainRecordRejected',
    'ChainRoundSettled',
    'ChainRoundStarted',
    'ChainStop',
    'ChainViolation',
    'ChainViolationKind',
    'MemberFinal',
    'MemberKind',
    'audit_round_records',
    'check_settle_covers_round',
]


class MemberKind(StrEnum):
    NEW = 'new'
    CLEARED = 'cleared'


class ChainOutcome(StrEnum):
    BUILD_DECLINED = 'build_declined'
    LANDED_WHOLE = 'landed_whole'
    LANDED_PREFIX = 'landed_prefix'
    TIP_RED = 'tip_red'
    TIP_NO_EVIDENCE = 'tip_no_evidence'
    HEAD_NOT_LANDED = 'head_not_landed'
    VOIDED_AT_ADOPTION = 'voided_at_adoption'
    CANCELLED = 'cancelled'
    ABORTED = 'aborted'
    SHUTDOWN = 'shutdown'


class ChainStop(StrEnum):
    LINK_TAKEN_ELSEWHERE = 'link_taken_elsewhere'
    LINK_ABANDONED = 'link_abandoned'
    CAS_NOT_ADVANCED = 'cas_not_advanced'
    HALT_FAULT = 'halt_fault'
    LEASE_CONTENDED = 'lease_contended'
    LINK_RAISED = 'link_raised'
    HEAD_LANDED_BY_SUCCESSOR = 'head_landed_by_successor'
    WALK_INTERRUPTED = 'walk_interrupted'


class ChainFault(StrEnum):
    VERIFY_RAISED = 'verify_raised'
    RUNNER_UNAVAILABLE = 'runner_unavailable'
    VERIFY_LEASE_CONTENDED = 'verify_lease_contended'
    REBASED_AT_GATE = 'rebased_at_gate'
    GATE_RED = 'gate_red'
    CAS_EXHAUSTED = 'cas_exhausted'
    FINALIZE_RAISED = 'finalize_raised'
    UNATTRIBUTED = 'unattributed'


class MemberFinal(StrEnum):
    LANDED = 'landed'
    RESTORED = 'restored'
    BLOCKED = 'blocked'
    CANCELLED = 'cancelled'
    NOT_BUILT = 'not_built'


_UNLANDED_OUTCOMES = frozenset({
    ChainOutcome.TIP_RED,
    ChainOutcome.TIP_NO_EVIDENCE,
    ChainOutcome.VOIDED_AT_ADOPTION,
    ChainOutcome.HEAD_NOT_LANDED,
    ChainOutcome.CANCELLED,
    ChainOutcome.ABORTED,
    ChainOutcome.SHUTDOWN,
})
_FAULTED_OUTCOMES = frozenset({ChainOutcome.ABORTED, ChainOutcome.HEAD_NOT_LANDED})


class ChainRecordError(ValueError):
    """A round record that breaks an invariant or cannot be decoded.

    ``field`` names the offending field (a dotted path when decoding) and
    ``value`` the offending value, rendered as a string.
    """

    def __init__(self, field: str, value: object, problem: str) -> None:
        super().__init__(f'{field}={value!r}: {problem}')
        self.field = field
        self.value = value if isinstance(value, str) else repr(value)


def _require(holds: bool, field: str, value: object, rule: str) -> None:
    if not holds:
        raise ChainRecordError(field, value, rule)


def _wire(value: StrEnum | None) -> str | None:
    return None if value is None else value.value


@dataclass(frozen=True)
class ChainMember:
    """One planned member: its request, its task, and the kind the batch rule planned it as."""

    request_id: str
    task_id: str
    kind: MemberKind

    def to_event_data(self) -> dict[str, Any]:
        return {'request_id': self.request_id, 'task_id': self.task_id, 'kind': self.kind.value}

    @classmethod
    def from_event_data(cls, data: object) -> ChainMember:
        return _decode_member(data, '')


@dataclass(frozen=True)
class ChainRoundStarted:
    """A round minted: its planned members in land order, owner first, and its deadlines."""

    chain_id: str
    owner: ChainMember
    members: tuple[ChainMember, ...]
    tip_budget_deadline_ts: float
    lifetime_deadline_ts: float

    def __post_init__(self) -> None:
        _require(len(self.members) >= 2, 'members', len(self.members), 'a round needs at least 2 members')
        first = self.members[0].request_id
        _require(self.members[0] == self.owner, 'members', first, 'members[0] must be the owner')
        repeated = sorted(rid for rid, n in Counter(m.request_id for m in self.members).items() if n > 1)
        _require(not repeated, 'members', ','.join(repeated), 'member request ids must be distinct')

    def to_event_data(self) -> dict[str, Any]:
        return {
            'chain_id': self.chain_id,
            'owner': self.owner.to_event_data(),
            'members': [m.to_event_data() for m in self.members],
            'tip_budget_deadline_ts': self.tip_budget_deadline_ts,
            'lifetime_deadline_ts': self.lifetime_deadline_ts,
        }

    @classmethod
    def from_event_data(cls, data: object) -> ChainRoundStarted:
        row = _require_mapping(data, '')
        raw_members = _field(row, '', 'members', (list, tuple))
        return cls(
            chain_id=_field(row, '', 'chain_id', (str,)),
            owner=_decode_member(_field(row, '', 'owner', (Mapping,)), 'owner'),
            members=tuple(_decode_member(raw, f'members[{i}]') for i, raw in enumerate(raw_members)),
            tip_budget_deadline_ts=float(_field(row, '', 'tip_budget_deadline_ts', (int, float))),
            lifetime_deadline_ts=float(_field(row, '', 'lifetime_deadline_ts', (int, float))),
        )


@dataclass(frozen=True)
class ChainFinal:
    """Where one planned member ended up when its round settled."""

    request_id: str
    final: MemberFinal

    def to_event_data(self) -> dict[str, Any]:
        return {'request_id': self.request_id, 'final': self.final.value}

    @classmethod
    def from_event_data(cls, data: object) -> ChainFinal:
        return _decode_final(data, '')


@dataclass(frozen=True)
class ChainRoundSettled:
    """A round's one end.

    ``built`` and ``landed`` count members including the owner; ``built`` is
    None when no build finished. ``cancel_cause`` is a VerifyCancelCause value.
    ``vouched_by`` is the request id of the verify the round landed on, when
    that verify is not its own. ``landed`` counts members main holds, even one
    whose request the lane did not resolve as landed.
    """

    chain_id: str
    outcome: ChainOutcome
    built: int | None
    truncated_reason: str | None
    landed: int
    stop: ChainStop | None
    cancel_cause: str | None
    fault: ChainFault | None
    no_evidence: NoEvidence | None
    observation_id: str | None
    vouched_by: str | None
    finals: tuple[ChainFinal, ...]

    def __post_init__(self) -> None:
        self._check_counts()
        self._check_outcome()

    def _check_counts(self) -> None:
        repeated = sorted(rid for rid, n in Counter(f.request_id for f in self.finals).items() if n > 1)
        _require(not repeated, 'finals', ','.join(repeated), 'finals name each member once')
        landed_finals = sum(1 for f in self.finals if f.final is MemberFinal.LANDED)
        _require(
            self.landed == landed_finals,
            'landed',
            self.landed,
            f'landed must count the {landed_finals} landed final(s)',
        )
        _require(
            self.built is None or self.built >= self.landed,
            'built',
            self.built,
            f'built must not be less than landed={self.landed}',
        )

    def _check_outcome(self) -> None:
        outcome = self.outcome
        declined = outcome is ChainOutcome.BUILD_DECLINED
        if declined:
            _require(self.built is None, 'built', self.built, 'build_declined has built null')
            stray = next((f for f in self.finals if f.final is not MemberFinal.NOT_BUILT), None)
            _require(
                stray is None,
                'finals',
                None if stray is None else f'{stray.request_id}={stray.final.value}',
                'build_declined has every final not_built',
            )
            _require(
                self.observation_id is None,
                'observation_id',
                self.observation_id,
                'build_declined has observation_id null',
            )
        if outcome is ChainOutcome.LANDED_WHOLE:
            _require(self.landed == self.built, 'landed', self.landed, f'landed_whole lands built={self.built}')
        if outcome is ChainOutcome.LANDED_PREFIX:
            _require(
                self.built is not None and 1 <= self.landed < self.built,
                'landed',
                self.landed,
                f'landed_prefix lands at least 1 and fewer than built={self.built}',
            )
        if outcome in _UNLANDED_OUTCOMES:
            _require(self.landed == 0, 'landed', self.landed, f'{outcome.value} lands nothing')
        is_cancelled = outcome is ChainOutcome.CANCELLED
        _require(
            (self.cancel_cause is not None) == is_cancelled,
            'cancel_cause',
            self.cancel_cause,
            'cancel_cause is set exactly when the outcome is cancelled',
        )
        _require(
            (self.fault is not None) == (outcome in _FAULTED_OUTCOMES),
            'fault',
            _wire(self.fault),
            'fault is set exactly when the outcome is aborted or head_not_landed',
        )
        _require(
            (self.stop is not None) == (outcome is ChainOutcome.LANDED_PREFIX),
            'stop',
            _wire(self.stop),
            'stop is set exactly when the outcome is landed_prefix',
        )
        _require(
            self.no_evidence is None or outcome is ChainOutcome.TIP_NO_EVIDENCE,
            'no_evidence',
            _wire(self.no_evidence),
            'no_evidence is set only with tip_no_evidence',
        )

    def to_event_data(self) -> dict[str, Any]:
        return {
            'chain_id': self.chain_id,
            'outcome': self.outcome.value,
            'built': self.built,
            'truncated_reason': self.truncated_reason,
            'landed': self.landed,
            'stop': _wire(self.stop),
            'cancel_cause': self.cancel_cause,
            'fault': _wire(self.fault),
            'no_evidence': _wire(self.no_evidence),
            'observation_id': self.observation_id,
            'vouched_by': self.vouched_by,
            'finals': [f.to_event_data() for f in self.finals],
        }

    @classmethod
    def from_event_data(cls, data: object) -> ChainRoundSettled:
        row = _require_mapping(data, '')
        raw_finals = _field(row, '', 'finals', (list, tuple))
        return cls(
            chain_id=_field(row, '', 'chain_id', (str,)),
            outcome=_member(ChainOutcome, _field(row, '', 'outcome', (str,)), 'outcome'),
            built=_field(row, '', 'built', (int, type(None))),
            truncated_reason=_field(row, '', 'truncated_reason', (str, type(None))),
            landed=_field(row, '', 'landed', (int,)),
            stop=_optional_member(ChainStop, row, 'stop'),
            cancel_cause=_field(row, '', 'cancel_cause', (str, type(None))),
            fault=_optional_member(ChainFault, row, 'fault'),
            no_evidence=_optional_member(NoEvidence, row, 'no_evidence'),
            observation_id=_field(row, '', 'observation_id', (str, type(None))),
            vouched_by=_field(row, '', 'vouched_by', (str, type(None))),
            finals=tuple(_decode_final(raw, f'finals[{i}]') for i, raw in enumerate(raw_finals)),
        )


def check_settle_covers_round(started: ChainRoundStarted, settled: ChainRoundSettled) -> None:
    """I3's cross-record clause: ``finals`` names every planned member and no other."""
    planned = [m.request_id for m in started.members]
    named = {f.request_id for f in settled.finals}
    strangers = sorted(named.difference(planned))
    _require(not strangers, 'finals', ','.join(strangers), 'finals must name only planned members')
    missing = [rid for rid in planned if rid not in named]
    _require(not missing, 'finals', ','.join(missing), 'finals must name every planned member')


@dataclass(frozen=True)
class ChainRecordRejected:
    """A round record the ledger could not write: which record, which round, and why."""

    record_type: str
    chain_id: str | None
    field: str
    value: str
    error: str

    def to_event_data(self) -> dict[str, Any]:
        return {
            'record_type': self.record_type,
            'chain_id': self.chain_id,
            'field': self.field,
            'value': self.value,
            'error': self.error,
        }

    @classmethod
    def from_event_data(cls, data: object) -> ChainRecordRejected:
        row = _require_mapping(data, '')
        return cls(
            record_type=_field(row, '', 'record_type', (str,)),
            chain_id=_field(row, '', 'chain_id', (str, type(None))),
            field=_field(row, '', 'field', (str,)),
            value=_field(row, '', 'value', (str,)),
            error=_field(row, '', 'error', (str,)),
        )


_E = TypeVar('_E', bound=StrEnum)


def _path(at: str, key: str) -> str:
    return f'{at}.{key}' if at else key


def _require_mapping(data: object, at: str) -> Mapping[str, Any]:
    if not isinstance(data, Mapping):
        raise ChainRecordError(at or '<row>', data, 'expected a mapping')
    return data


def _field(data: Mapping[str, Any], at: str, key: str, types: tuple[type, ...]) -> Any:
    where = _path(at, key)
    if key not in data:
        raise ChainRecordError(where, None, 'missing')
    value = data[key]
    is_stray_bool = isinstance(value, bool) and bool not in types
    if is_stray_bool or not isinstance(value, types):
        names = ' or '.join('null' if t is type(None) else t.__name__ for t in types)
        raise ChainRecordError(where, value, f'expected {names}')
    return value


def _member(enum: type[_E], raw: str, where: str) -> _E:
    try:
        return enum(raw)
    except ValueError:
        raise ChainRecordError(
            where, raw, f'not a {enum.__name__} value ({", ".join(m.value for m in enum)})'
        ) from None


def _optional_member(enum: type[_E], data: Mapping[str, Any], key: str) -> _E | None:
    raw = _field(data, '', key, (str, type(None)))
    return None if raw is None else _member(enum, raw, key)


def _decode_member(data: object, at: str) -> ChainMember:
    row = _require_mapping(data, at)
    return ChainMember(
        request_id=_field(row, at, 'request_id', (str,)),
        task_id=_field(row, at, 'task_id', (str,)),
        kind=_member(MemberKind, _field(row, at, 'kind', (str,)), _path(at, 'kind')),
    )


def _decode_final(data: object, at: str) -> ChainFinal:
    row = _require_mapping(data, at)
    return ChainFinal(
        request_id=_field(row, at, 'request_id', (str,)),
        final=_member(MemberFinal, _field(row, at, 'final', (str,)), _path(at, 'final')),
    )


class ChainViolationKind(StrEnum):
    DOUBLE_SETTLE = 'double_settle'
    UNATTRIBUTED_FAULT = 'unattributed_fault'
    FINALS_MISMATCH = 'finals_mismatch'
    OWNER_PROGRESSED_UNSETTLED = 'owner_progressed_unsettled'
    DEEP_VERIFY_WITHOUT_ROUND = 'deep_verify_without_round'


@dataclass(frozen=True)
class ChainViolation:
    """One broken audit rule: a round's ``chain_id``, or the ``row_id`` of a row outside any round."""

    kind: ChainViolationKind
    chain_id: str | None = None
    row_id: int | None = None


NO_ROUND_RECORDS_REFUSAL = 'deep verifies but no round records: β not deployed or not recording'
NO_DEEP_VERIFIES_NOTE = 'no deep verifies in window: batching off or every batch of one'


@dataclass(frozen=True)
class ChainAudit:
    """What ``audit_round_records`` found in one window of event rows."""

    started: int
    settled: int
    rejected: int
    undecodable: int
    violations: tuple[ChainViolation, ...]
    refusal: str | None
    note: str | None

    @property
    def ok(self) -> bool:
        return not self.violations and self.refusal is None


Row = Mapping[str, Any]


def audit_round_records(
    *,
    started: Sequence[Row],
    settled: Sequence[Row],
    rejected: Sequence[Row],
    merge_verify: Sequence[Row],
    merge_finalized: Sequence[Row],
) -> ChainAudit:
    """Audit one window of rows shaped as ``EventStore`` fetches return them.

    Every round row is decoded, so I2-I5 are re-checked at decoding; a row
    that does not decode is counted, not raised. I1 is re-checked by counting
    settles per chain. An unsettled round whose owner later finalized, or
    verified outside the round, in the same run is a lost settle. A deep verify
    (``chain_items >= 2``) carries its round's ``chain_id``.
    """
    starts, bad_starts = _decode_rows(started, ChainRoundStarted.from_event_data)
    settles, bad_settles = _decode_rows(settled, ChainRoundSettled.from_event_data)
    rejects, bad_rejects = _decode_rows(rejected, ChainRecordRejected.from_event_data)
    deep = [row for row in merge_verify if _chain_items(row) >= 2]
    any_round_rows = bool(started or settled or rejected)
    violations = (
        *_settle_violations(starts, settles),
        *_owner_progress_violations(starts, settles, merge_verify, merge_finalized),
        *(
            ChainViolation(ChainViolationKind.DEEP_VERIFY_WITHOUT_ROUND, row_id=row['id'])
            for row in deep
            if row['data'].get('chain_id') is None
        ),
    )
    return ChainAudit(
        started=len(starts),
        settled=len(settles),
        rejected=len(rejects),
        undecodable=bad_starts + bad_settles + bad_rejects,
        violations=violations,
        refusal=NO_ROUND_RECORDS_REFUSAL if deep and not any_round_rows else None,
        note=None if deep else NO_DEEP_VERIFIES_NOTE,
    )


_R = TypeVar('_R')


def _decode_rows(rows: Sequence[Row], decode: Callable[[object], _R]) -> tuple[list[tuple[Row, _R]], int]:
    decoded: list[tuple[Row, _R]] = []
    for row in rows:
        try:
            decoded.append((row, decode(row['data'])))
        except ValueError:
            continue
    return decoded, len(rows) - len(decoded)


def _chain_items(row: Row) -> int:
    items = row['data'].get('chain_items')
    return items if isinstance(items, int) and not isinstance(items, bool) else 0


def _settle_violations(
    starts: list[tuple[Row, ChainRoundStarted]], settles: list[tuple[Row, ChainRoundSettled]]
) -> list[ChainViolation]:
    started_by_id = {record.chain_id: record for _, record in starts}
    per_chain = Counter(record.chain_id for _, record in settles)
    violations = [
        ChainViolation(ChainViolationKind.DOUBLE_SETTLE, chain_id=chain_id)
        for chain_id, count in per_chain.items()
        if count > 1
    ]
    for _, record in settles:
        if record.fault is ChainFault.UNATTRIBUTED:
            violations.append(ChainViolation(ChainViolationKind.UNATTRIBUTED_FAULT, chain_id=record.chain_id))
        if not _covers(started_by_id.get(record.chain_id), record):
            violations.append(ChainViolation(ChainViolationKind.FINALS_MISMATCH, chain_id=record.chain_id))
    return violations


def _covers(started: ChainRoundStarted | None, settled: ChainRoundSettled) -> bool:
    if started is None:
        return True
    try:
        check_settle_covers_round(started, settled)
    except ChainRecordError:
        return False
    return True


def _owner_progress_violations(
    starts: list[tuple[Row, ChainRoundStarted]],
    settles: list[tuple[Row, ChainRoundSettled]],
    merge_verify: Sequence[Row],
    merge_finalized: Sequence[Row],
) -> list[ChainViolation]:
    settled_ids = {record.chain_id for _, record in settles}
    return [
        ChainViolation(ChainViolationKind.OWNER_PROGRESSED_UNSETTLED, chain_id=record.chain_id)
        for row, record in starts
        if record.chain_id not in settled_ids and _owner_progressed(row, record, merge_verify, merge_finalized)
    ]


def _owner_progressed(
    start_row: Row, record: ChainRoundStarted, merge_verify: Sequence[Row], merge_finalized: Sequence[Row]
) -> bool:
    def later_owner_row(row: Row) -> bool:
        return (
            row['id'] > start_row['id']
            and row['run_id'] == start_row['run_id']
            and row['task_id'] == record.owner.task_id
        )

    finalized = any(later_owner_row(row) for row in merge_finalized)
    verified_outside = any(
        later_owner_row(row) and row['data'].get('chain_id') != record.chain_id for row in merge_verify
    )
    return finalized or verified_outside
