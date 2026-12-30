"""What one write-triage rollout evaluation reads (PRD plans/write-triage-shadow-prd.md §§1, 4–6, leaf ζ).

Typed, frozen and I/O-free: :class:`RolloutInputs` is the whole input of
``maintenance/triage_gates.py::evaluate_rollout``, and :meth:`RolloutInputs.digest`
is the digest a decision publishes its inputs by.

One :class:`CohortOp` per comparable write W, which is a settled, single-id
durable add that the caller did not steer (PRD §1). Membership follows from
its fields:

* L, the writes with a baseline child link: ``parent_id`` is set. For a
  treated separation it is the parent the baseline would have linked
  (``maintenance/triage_audit.py::withheld_link``). A link
  to a parent other than the one the write's pair froze (an unhashed link)
  stays in L with a MISSING sweep rating, so it never enters M.
* M, the decisive links: L with a WRONG or USEFUL earliest exact sweep rating.
* changed: the candidate separates (STANDALONE, with or without a preview).
* R: M minus changed.

The adapters build these inputs from ε's text-free audit snapshot
(``maintenance/triage_audit.py::audit_snapshot``) and β's settled trials
(``services/triage_store.py::TriageStore.evaluated_trials``).
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import math
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, fields
from datetime import datetime
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final, TypeVar

from fused_memory.llm.list_prices import ListPrice
from fused_memory.maintenance.link_heal import BELONGS_VERDICTS, MISFILE_VERDICTS, Verdict
from fused_memory.maintenance.triage_audit import (
    AuditRefusal,
    AuditSnapshot,
    OpAudit,
    OpFlag,
    baseline_link,
    withheld_link,
)
from fused_memory.maintenance.triage_readers import Clutter, Question, ReaderId
from fused_memory.maintenance.triage_sweep_evidence import SweepRating
from fused_memory.services.triage_evidence import (
    SEPARATIONS,
    EvaluatedTrial,
    Phase,
    SeparationCheck,
    TrialRecord,
    WorkState,
)
from fused_memory.services.triage_observation import (
    ObservedAction,
    ShadowVerdict,
    TrialMeasures,
)

__all__ = [
    'BASELINE_PRICE',
    'DECISIVE_RATINGS',
    'MISSING_USAGE_INPUT_TOKENS',
    'MISSING_USAGE_OUTPUT_TOKENS',
    'PENDING_FLAGS',
    'Arm',
    'CohortOp',
    'Component',
    'FailOpenCounts',
    'OperationalHealth',
    'ReaderAnswers',
    'ResolvedEvidence',
    'RolloutInputs',
    'WriteCost',
    'cohort_ops',
    'reader_answers',
    'write_cost',
]

#: The frozen price assumption of PRD §Evidence for every baseline judge attempt, per million tokens.
BASELINE_PRICE: Final = ListPrice(2.00, 10.00)
#: A baseline attempt with no usage is charged as this many input tokens, conservatively.
MISSING_USAGE_INPUT_TOKENS: Final = 32_000
#: ...and as the judge's whole output allowance (``server/write_triage_judge.py``'s max_output_tokens).
MISSING_USAGE_OUTPUT_TOKENS: Final = 2_048

DECISIVE_RATINGS: Final = frozenset({SweepRating.WRONG, SweepRating.USEFUL})
#: Op facts that say evidence is still owed.
PENDING_FLAGS: Final = frozenset({OpFlag.UNRESOLVED, OpFlag.OVERDUE})


class Arm(StrEnum):
    #: A baseline write whose candidate decision is counterfactual.
    SHADOW = 'shadow'
    #: A live write whose candidate decision was applied.
    TREATED = 'treated'
    #: A canary write routed to keep the baseline decision.
    CONTROL = 'control'


class Component(StrEnum):
    """A part of the pipeline whose actual liveness has been proven (PRD §5)."""

    PRODUCER = 'producer'
    JOURNAL = 'journal'
    READERS = 'readers'
    SWEEP = 'sweep'
    MODEL = 'model'


def _require_aware(name: str, value: datetime | None) -> None:
    if value is not None and value.tzinfo is None:
        raise ValueError(f'{name} needs a timezone; got naive {value.isoformat()}')


def _require_not_after(name: str, value: datetime | None, now: datetime) -> None:
    if value is not None and value > now:
        raise ValueError(f'{name} at {value.isoformat()} is after now {now.isoformat()}')


def _require_count(name: str, value: object, *, optional: bool = False) -> None:
    if optional and value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f'{name} is a non-negative int; got {value!r}')


def _require_amount(name: str, value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value) or value < 0:
        raise ValueError(f'{name} is a finite non-negative number; got {value!r}')


# ---------------------------------------------------------------------------
# Record codec: each from_record parses what JSON cannot carry, then builds
# through the class so its invariants hold on every decoded value.
# ---------------------------------------------------------------------------

_E = TypeVar('_E', bound=StrEnum)


def _at(path: str, name: str) -> str:
    """*name* qualified by the *path* of the record it sits in, so a nested refusal says where it is."""
    return f'{path}.{name}' if path else name


def _record_fields(cls: type, record: object, path: str = '') -> Mapping[str, Any]:
    """*record* when it is a mapping with exactly *cls*'s dataclass field names as keys."""
    where = f' at {path}' if path else ''
    if not isinstance(record, Mapping):
        raise ValueError(f'a {cls.__name__} record{where} is a mapping; got {record!r}')
    expected = {item.name for item in fields(cls)}
    missing, unknown = sorted(expected - set(record)), sorted(set(record) - expected)
    if missing or unknown:
        raise ValueError(f'a {cls.__name__} record{where} has missing keys {missing} and unknown keys {unknown}')
    return record


def _member(enum: type[_E], name: str, value: object) -> _E:
    if isinstance(value, str):
        try:
            return enum(value)
        except ValueError:
            pass
    raise ValueError(f'{name} is a {enum.__name__}; got {value!r}')


def _optional_member(enum: type[_E], name: str, value: object) -> _E | None:
    return None if value is None else _member(enum, name, value)


def _members(enum: type[_E], name: str, value: object) -> frozenset[_E]:
    if not isinstance(value, list | tuple):
        raise ValueError(f'{name} is a list of {enum.__name__}; got {value!r}')
    return frozenset(_member(enum, f'{name}[{index}]', item) for index, item in enumerate(value))


def _instant(name: str, value: object) -> datetime:
    """An ISO-8601 instant; a naive one is left to the constructor's ``_require_aware``."""
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    raise ValueError(f'{name} is an ISO-8601 instant; got {value!r}')


def _optional_instant(name: str, value: object) -> datetime | None:
    return None if value is None else _instant(name, value)


def _text(name: str, value: object) -> str:
    if isinstance(value, str):
        return value
    raise ValueError(f'{name} is a str; got {value!r}')


def _optional_text(name: str, value: object) -> str | None:
    return None if value is None else _text(name, value)


def _bool(name: str, value: object) -> bool:
    """Exactly a bool: 0, 1 and 'true' are refused."""
    if isinstance(value, bool):
        return value
    raise ValueError(f'{name} is a bool; got {value!r}')


def _optional_bool(name: str, value: object) -> bool | None:
    return None if value is None else _bool(name, value)


def _require_cost(path: str, values: Mapping[str, object]) -> None:
    """WriteCost's invariant, its one home: finite non-negative amounts and an exactly-bool bound."""
    for name in ('judge_seconds', 'extra_seconds', 'spend_usd'):
        _require_amount(_at(path, name), values[name])
    _bool(_at(path, 'spend_is_bound'), values['spend_is_bound'])


def _readers_of(path: str, value: object) -> dict[ReaderId, ReaderAnswers]:
    """The reader-keyed answers map at *path*; a refusal names the reader it is about."""
    if not isinstance(value, Mapping):
        raise ValueError(f'{path} is a mapping of reader id to answers; got {value!r}')
    return {
        _member(ReaderId, f'{path} key', key): ReaderAnswers.from_record(item, path=f'{path}[{key}]')
        for key, item in value.items()
    }


@dataclass(frozen=True, slots=True)
class ReaderAnswers:
    """One blind reader's resolved answers on one op; ``None`` is unresolved, never a NO."""

    membership: Verdict | None = None
    #: The reader's word for this op's own preview on the worst rendering.
    clutter: Clutter | None = None

    @property
    def answered(self) -> bool:
        return self.membership is not None

    @property
    def avoided(self) -> bool:
        """The reader judged the separated link wrong: a wrong link avoided."""
        return self.membership in MISFILE_VERDICTS

    @property
    def lost(self) -> bool:
        """The reader judged the separated link useful: a useful link lost."""
        return self.membership in BELONGS_VERDICTS

    @property
    def distracting(self) -> bool:
        """UNCLEAR counts as distracting (PRD §4)."""
        return self.clutter in (Clutter.DISTRACTING, Clutter.UNCLEAR)

    def as_record(self) -> dict[str, Any]:
        return {
            'membership': None if self.membership is None else self.membership.value,
            'clutter': None if self.clutter is None else self.clutter.value,
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any], *, path: str = '') -> ReaderAnswers:
        """*path* is where the record sits in its container, and prefixes every refusal."""
        values = _record_fields(cls, record, path)
        return cls(
            membership=_optional_member(Verdict, _at(path, 'membership'), values['membership']),
            clutter=_optional_member(Clutter, _at(path, 'clutter'), values['clutter']),
        )


@dataclass(frozen=True, slots=True)
class ResolvedEvidence:
    """An op's reader answers and audit facts at an evaluation that found its evidence resolved
    (:attr:`CohortOp.evidence_resolved`)."""

    readers: Mapping[ReaderId, ReaderAnswers] = field(default_factory=lambda: MappingProxyType({}))
    flags: frozenset[OpFlag] = frozenset()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'readers', MappingProxyType(dict(self.readers)))
        object.__setattr__(self, 'flags', frozenset(self.flags))

    def standing_flags(self, current: frozenset[OpFlag]) -> frozenset[OpFlag]:
        """These facts plus every *current* one that owes no evidence, so a stand-in never hides harm found since."""
        return self.flags | (current - PENDING_FLAGS)

    def as_record(self) -> dict[str, Any]:
        return {
            'readers': {reader.value: answers.as_record() for reader, answers in sorted(self.readers.items())},
            'flags': sorted(flag.value for flag in self.flags),
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any], *, path: str = '') -> ResolvedEvidence:
        """*path* is where the record sits in its container, and prefixes every refusal."""
        values = _record_fields(cls, record, path)
        return cls(
            readers=_readers_of(_at(path, 'readers'), values['readers']),
            flags=_members(OpFlag, _at(path, 'flags'), values['flags']),
        )


@dataclass(frozen=True, slots=True)
class WriteCost:
    """One write's judge critical path and spend: the baseline's, plus the candidate's where it ran."""

    judge_seconds: float
    extra_seconds: float
    spend_usd: float
    spend_is_bound: bool

    def __post_init__(self) -> None:
        _require_cost('', {item.name: getattr(self, item.name) for item in fields(self)})

    @property
    def total_seconds(self) -> float:
        return self.judge_seconds + self.extra_seconds

    def as_record(self) -> dict[str, Any]:
        return {
            'judge_seconds': self.judge_seconds, 'extra_seconds': self.extra_seconds,
            'spend_usd': self.spend_usd, 'spend_is_bound': self.spend_is_bound,
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any], *, path: str = '') -> WriteCost:
        """*path* is where the record sits in its container, and prefixes every refusal."""
        values = _record_fields(cls, record, path)
        _require_cost(path, values)
        return cls(**values)


@dataclass(frozen=True, slots=True)
class CohortOp:
    """One comparable write; see the module docstring for how W, L, M and R follow from it."""

    op_id: str
    project_id: str
    settled_at: datetime
    arm: Arm
    parent_id: str | None = None
    #: The earliest exact sweep rating of the baseline link; ``None`` off L or where labels are not imputed.
    sweep: SweepRating | None = None
    #: The candidate's decision; ``None`` while no verdict exists.
    action: ObservedAction | None = None
    readers: Mapping[ReaderId, ReaderAnswers] = field(default_factory=lambda: MappingProxyType({}))
    flags: frozenset[OpFlag] = frozenset()
    cost: WriteCost | None = None
    #: A treated change was stored as the candidate decided and a read shows it; ``None`` until known.
    delivered: bool | None = None
    #: The separated note duplicates, by exact normalized content, a standalone already in scope; ``None`` until checked.
    duplicate: bool | None = None
    near_duplicate: bool | None = None
    #: The candidate's verdict on this linked write is still being computed: evidence still owed.
    verdict_pending: bool = False
    #: An erasure took the pair text ε asks on, so no reader can answer again: nothing more is owed.
    pair_erased: bool = False
    #: When the evidence this op still owes (:attr:`owes_evidence`) first became
    #: owed, in an unbroken run of evaluations that found it owed; :func:`cohort_ops`
    #: derives it from the op the caller's previous evaluation returned. ``None``
    #: means owed since *settled_at*. Only FULL monitoring ages an op by it; SHADOW
    #: and CANARY hold a cut cohort to the cut's own deadline.
    owed_since: datetime | None = None
    #: While this op owes evidence, its answers and facts at the latest evaluation
    #: that found its evidence resolved, carried through every owing evaluation since;
    #: :func:`cohort_ops` derives it and falls back on it once the pair text is
    #: gone. ``None`` when the op owes nothing or its evidence was never found resolved.
    #: An op carries ``owed_since`` exactly when it carries ``last_resolved``: only
    #: evidence it once resolved can be re-owed from a later time, so evidence it
    #: never resolved is always owed from *settled_at*, on a clock nothing resets.
    last_resolved: ResolvedEvidence | None = None

    def __post_init__(self) -> None:
        _require_aware('settled_at', self.settled_at)
        _require_aware('owed_since', self.owed_since)
        if self.owed_since is not None and self.owed_since < self.settled_at:
            raise ValueError(
                f'op {self.op_id!r} owes evidence since {self.owed_since.isoformat()}, '
                f'before it settled at {self.settled_at.isoformat()}'
            )
        if self.verdict_pending and (self.action is not None or self.parent_id is None):
            raise ValueError(
                f'op {self.op_id!r} has a verdict pending, so it needs a baseline link and no action yet; '
                f'got action={self.action} parent_id={self.parent_id!r}'
            )
        if self.verdict_pending and self.pair_erased:
            raise ValueError(
                f'op {self.op_id!r} has its pair erased with a verdict still pending; an erasure ends pending work'
            )
        if self.action in SEPARATIONS and self.parent_id is None:
            raise ValueError(f'op {self.op_id!r} separates ({self.action}) but names no parent it separates from')
        if self.sweep is not None and self.parent_id is None:
            raise ValueError(f'op {self.op_id!r} carries a sweep rating ({self.sweep}) without a baseline link')
        object.__setattr__(self, 'arm', Arm(self.arm))
        object.__setattr__(self, 'readers', MappingProxyType(dict(self.readers)))
        object.__setattr__(self, 'flags', frozenset(self.flags))
        if self.last_resolved is not None and not self.owes_evidence:
            raise ValueError(f'op {self.op_id!r} owes nothing, so it carries no earlier resolved evidence')
        if (self.owed_since is None) != (self.last_resolved is None):
            raise ValueError(
                f'op {self.op_id!r} carries owed_since={self.owed_since!r} with last_resolved={self.last_resolved!r}; '
                f'only evidence it once resolved is re-owed from a later time, so it needs both or neither'
            )

    @property
    def linked(self) -> bool:
        return self.parent_id is not None

    @property
    def matched(self) -> bool:
        return self.linked and self.sweep in DECISIVE_RATINGS

    @property
    def changed(self) -> bool:
        return self.action in SEPARATIONS

    @property
    def preview(self) -> bool:
        return self.action is ObservedAction.STANDALONE_WITH_PREVIEW

    @property
    def cluster(self) -> tuple[str, str]:
        """The whole-parent resampling unit: (project, parent), or the op alone when it links nothing."""
        return (self.project_id, self.parent_id if self.parent_id is not None else self.op_id)

    def _unanswered_readers(self) -> tuple[ReaderId, ...]:
        """The readers with no membership answer, or no clutter word on a preview, about this change."""
        if not self.changed:
            return ()
        return tuple(
            reader for reader in ReaderId
            if (answers := self.answers(reader)).membership is None or (self.preview and answers.clutter is None)
        )

    def _unresolved_flags(self) -> frozenset[OpFlag]:
        """The audit facts on this change that say its evidence is not resolved."""
        return self.flags & PENDING_FLAGS if self.changed else frozenset()

    @property
    def missing_readers(self) -> tuple[ReaderId, ...]:
        """The readers that still owe an answer about this change; none once an erasure took its pair."""
        return () if self.pair_erased else self._unanswered_readers()

    @property
    def pending_flags(self) -> frozenset[OpFlag]:
        """The audit facts on this change that say evidence is still owed; none once an erasure took its pair."""
        return frozenset() if self.pair_erased else self._unresolved_flags()

    @property
    def evidence_withdrawn(self) -> bool:
        """An erasure took this change's pair while it still lacked a reader answer or had a pending flag,
        so that evidence is withdrawn rather than owed."""
        return self.pair_erased and bool(self._unanswered_readers() or self._unresolved_flags())

    @property
    def owes_evidence(self) -> bool:
        """The one definition of owed evidence: a pending verdict, a missing reader answer or a pending flag."""
        return self.verdict_pending or bool(self.missing_readers) or bool(self.pending_flags)

    @property
    def evidence_resolved(self) -> bool:
        """The one definition of resolved evidence: owing nothing, and with nothing an erasure withdrew."""
        return not self.owes_evidence and not self.evidence_withdrawn

    @property
    def owed_from(self) -> datetime:
        """When the evidence this op still owes became owed: in FULL its deadline is this plus the grace."""
        return self.settled_at if self.owed_since is None else self.owed_since

    def answers(self, reader: ReaderId) -> ReaderAnswers:
        return self.readers.get(reader, ReaderAnswers())

    def on_last_resolved(self) -> CohortOp:
        """This op with the answers it last resolved standing in for the evidence it re-owes,
        or the op itself when it never resolved any."""
        kept = self.last_resolved
        if kept is None:
            return self
        return dataclasses.replace(
            self, readers=kept.readers, flags=kept.standing_flags(self.flags), owed_since=None, last_resolved=None,
        )

    def as_record(self) -> dict[str, Any]:
        return {
            'op_id': self.op_id,
            'project_id': self.project_id,
            'settled_at': self.settled_at.isoformat(),
            'arm': self.arm.value,
            'parent_id': self.parent_id,
            'sweep': None if self.sweep is None else self.sweep.value,
            'action': None if self.action is None else self.action.value,
            'readers': {reader.value: answers.as_record() for reader, answers in sorted(self.readers.items())},
            'flags': sorted(flag.value for flag in self.flags),
            'cost': None if self.cost is None else self.cost.as_record(),
            'delivered': self.delivered,
            'duplicate': self.duplicate,
            'near_duplicate': self.near_duplicate,
            'verdict_pending': self.verdict_pending,
            'pair_erased': self.pair_erased,
            'owed_since': None if self.owed_since is None else self.owed_since.isoformat(),
            'last_resolved': None if self.last_resolved is None else self.last_resolved.as_record(),
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> CohortOp:
        """The op *record* (an :meth:`as_record`, possibly through JSON) describes; ValueError names a bad field."""
        values = _record_fields(cls, record)
        return cls(
            op_id=_text('op_id', values['op_id']),
            project_id=_text('project_id', values['project_id']),
            settled_at=_instant('settled_at', values['settled_at']),
            arm=_member(Arm, 'arm', values['arm']),
            parent_id=_optional_text('parent_id', values['parent_id']),
            sweep=_optional_member(SweepRating, 'sweep', values['sweep']),
            action=_optional_member(ObservedAction, 'action', values['action']),
            readers=_readers_of('readers', values['readers']),
            flags=_members(OpFlag, 'flags', values['flags']),
            cost=None if values['cost'] is None else WriteCost.from_record(values['cost'], path='cost'),
            delivered=_optional_bool('delivered', values['delivered']),
            duplicate=_optional_bool('duplicate', values['duplicate']),
            near_duplicate=_optional_bool('near_duplicate', values['near_duplicate']),
            verdict_pending=_bool('verdict_pending', values['verdict_pending']),
            pair_erased=_bool('pair_erased', values['pair_erased']),
            owed_since=_optional_instant('owed_since', values['owed_since']),
            last_resolved=(
                None if values['last_resolved'] is None else ResolvedEvidence.from_record(values['last_resolved'], path='last_resolved')
            ),
        )


@dataclass(frozen=True, slots=True)
class FailOpenCounts:
    attempts: int
    fail_opens: int

    def __post_init__(self) -> None:
        _require_count('attempts', self.attempts)
        _require_count('fail_opens', self.fail_opens)
        if self.fail_opens > self.attempts:
            raise ValueError(f'fail_opens={self.fail_opens} exceeds attempts={self.attempts}')

    def as_record(self) -> dict[str, int]:
        return {'attempts': self.attempts, 'fail_opens': self.fail_opens}


@dataclass(frozen=True, slots=True)
class OperationalHealth:
    """The window's operational measurements the ops themselves do not carry (PRD §6).

    Every field is optional because a missing measurement must fail closed,
    never read as healthy.
    """

    fail_open: FailOpenCounts | None = None
    baseline_fail_open: FailOpenCounts | None = None
    #: Concurrent canary controls, where available.
    control_fail_open: FailOpenCounts | None = None
    eligible_pairs: int | None = None
    executed_pairs: int | None = None
    journal_writes: int | None = None
    reconciled_writes: int | None = None
    #: Pending heals older than 48 h now, against the baseline's daily maximum.
    overdue_repair: int | None = None
    baseline_overdue_repair_max: int | None = None
    #: Some project's last sweep finished more than 48 h ago.
    sweep_overdue: bool | None = None
    #: The p95 of the time decoration added to a served reply.
    decorated_read_extra_p95_ms: float | None = None
    #: The replies it is taken over, and those of them that considered a related note.
    decorated_reads: int | None = None
    noted_reads: int | None = None
    #: The shadow's add_memory p95, end to end, over the baseline's.
    add_p95_extra_ms: float | None = None
    add_samples: int | None = None
    baseline_add_samples: int | None = None

    def __post_init__(self) -> None:
        for name in (
            'eligible_pairs', 'executed_pairs', 'journal_writes', 'reconciled_writes',
            'overdue_repair', 'baseline_overdue_repair_max',
            'decorated_reads', 'noted_reads', 'add_samples', 'baseline_add_samples',
        ):
            _require_count(name, getattr(self, name), optional=True)

    def as_record(self) -> dict[str, Any]:
        record: dict[str, Any] = {}
        for item in fields(self):
            value = getattr(self, item.name)
            record[item.name] = value.as_record() if isinstance(value, FailOpenCounts) else value
        return record


@dataclass(frozen=True, slots=True)
class RolloutInputs:
    """Everything one evaluation of *epoch_id* reads; :meth:`digest` publishes it."""

    epoch_id: str
    phase: Phase
    phase_started_at: datetime
    now: datetime
    #: Every op of the epoch, not only this phase's: FULL audits every live
    #: change, so the canary's treated ops must be passed into FULL as well.
    #: Phase-scoped counts filter on *phase_started_at* themselves.
    ops: tuple[CohortOp, ...] = ()
    health: OperationalHealth = field(default_factory=OperationalHealth)
    liveness: frozenset[Component] = frozenset()
    #: Each refusal of ε's latest snapshot, with when it was first seen in an unbroken run of refusing snapshots.
    audit_refusals: Mapping[AuditRefusal, datetime] = field(default_factory=lambda: MappingProxyType({}))
    #: The cut an earlier evaluation chose and the caller persisted; it is never re-selected.
    frozen_cut: datetime | None = None

    def __post_init__(self) -> None:
        for name in ('phase_started_at', 'now', 'frozen_cut'):
            _require_aware(name, getattr(self, name))
        ops = tuple(sorted(self.ops, key=lambda op: op.op_id))
        op_ids = [op.op_id for op in ops]
        if len(set(op_ids)) != len(op_ids):
            duplicates = sorted({op_id for op_id in op_ids if op_ids.count(op_id) > 1})
            raise ValueError(f'duplicate op ids {duplicates}')
        for op in ops:
            _require_not_after(f'op {op.op_id!r} owed_since', op.owed_since, self.now)
        object.__setattr__(self, 'ops', ops)
        object.__setattr__(self, 'phase', Phase(self.phase))
        object.__setattr__(self, 'liveness', frozenset(self.liveness))
        refusals = {AuditRefusal(refusal): seen for refusal, seen in self.audit_refusals.items()}
        for refusal, seen in refusals.items():
            _require_aware(f'audit_refusals[{refusal.value}]', seen)
            _require_not_after(f'refusal {refusal.value} first seen', seen, self.now)
        object.__setattr__(self, 'audit_refusals', MappingProxyType(refusals))

    def as_record(self) -> dict[str, Any]:
        return {**self._header_record(), 'ops': [op.as_record() for op in self.ops]}

    def _header_record(self) -> dict[str, Any]:
        """Every key of :meth:`as_record` except ``ops``."""
        return {
            'epoch_id': self.epoch_id,
            'phase': self.phase.value,
            'phase_started_at': self.phase_started_at.isoformat(),
            'now': self.now.isoformat(),
            'health': self.health.as_record(),
            'liveness': sorted(component.value for component in self.liveness),
            'audit_refusals': {
                refusal.value: seen.isoformat() for refusal, seen in sorted(self.audit_refusals.items())
            },
            'frozen_cut': None if self.frozen_cut is None else self.frozen_cut.isoformat(),
        }

    def digest(self) -> str:
        """sha256 over the canonical JSON of :meth:`as_record`, fed one op at a time so no evaluation holds the whole record."""
        header = self._header_record()
        # The ops array is spliced between the sorted header keys either side of 'ops'.
        before = {key: value for key, value in header.items() if key < 'ops'}
        after = {key: value for key, value in header.items() if key > 'ops'}
        hasher = hashlib.sha256()
        hasher.update(_canonical(before)[:-1].encode('utf-8'))
        hasher.update(b',"ops":[')
        for index, op in enumerate(self.ops):
            if index:
                hasher.update(b',')
            hasher.update(_canonical(op.as_record()).encode('utf-8'))
        hasher.update(b'],')
        hasher.update(_canonical(after)[1:].encode('utf-8'))
        return hasher.hexdigest()


def _canonical(value: Any) -> str:
    """The canonical JSON every published digest is taken over."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


# ---------------------------------------------------------------------------
# Adapters from ε and β.
# ---------------------------------------------------------------------------


def _reading(answer: Mapping[str, Any] | None) -> Mapping[str, Any] | None:
    """The reading of a current answer; ``None`` when unanswered, stale or faulted."""
    if answer is None or answer.get('stale'):
        return None
    reading = answer.get('reading')
    return reading if isinstance(reading, Mapping) else None


def _membership(answer: Mapping[str, Any] | None) -> Verdict | None:
    reading = _reading(answer)
    try:
        return None if reading is None else Verdict(reading.get('verdict'))
    except ValueError:
        return None


def _own_clutter(answer: Mapping[str, Any] | None, source_id: str | None) -> Clutter | None:
    reading = _reading(answer)
    if reading is None or source_id is None:
        return None
    for preview in reading.get('previews') or ():
        if isinstance(preview, Mapping) and preview.get('source_id') == source_id:
            try:
                return Clutter(preview.get('clutter'))
            except ValueError:
                return None
    return None


def reader_answers(op: OpAudit) -> dict[ReaderId, ReaderAnswers]:
    """Each reader's resolved answers on *op*, read from ε's text-free reading records."""
    answers: dict[ReaderId, ReaderAnswers] = {}
    for reader in ReaderId:
        by_question = op.readings.get(reader, {})
        answers[reader] = ReaderAnswers(
            membership=_membership(by_question.get(Question.MEMBERSHIP)),
            clutter=_own_clutter(by_question.get(Question.RENDERED), op.child_id) if op.preview else None,
        )
    return answers


def write_cost(
    measures: TrialMeasures | None, verdict: ShadowVerdict | None, *, candidate_due: bool,
) -> WriteCost | None:
    """One write's judge time and spend; ``None`` when a part of it was not measured.

    Every baseline attempt is priced at :data:`BASELINE_PRICE`, and an attempt
    with no usage at the conservative bound. The candidate adds its critical
    path and spend wherever it was *candidate_due*; a due candidate with no
    verdict is unmeasured.
    """
    if measures is None or (candidate_due and verdict is None):
        return None
    spend, bound = 0.0, False
    for attempt in measures.judge.attempts:
        if attempt.input_tokens is not None and attempt.output_tokens is not None:
            spend += BASELINE_PRICE.usd(attempt.input_tokens, attempt.output_tokens)
        else:
            spend += BASELINE_PRICE.usd(MISSING_USAGE_INPUT_TOKENS, MISSING_USAGE_OUTPUT_TOKENS)
            bound = True
    extra = 0.0
    if candidate_due and verdict is not None:
        extra = verdict.critical_path_seconds
        spend += verdict.spend_usd
        bound = bound or verdict.spend_is_bound
    return WriteCost(
        judge_seconds=measures.judge.elapsed_seconds, extra_seconds=extra, spend_usd=spend, spend_is_bound=bound,
    )


def _op_id(record: TrialRecord) -> str:
    return f'{record.key.write_key}/{record.key.lifetime}'


def cohort_ops(
    snapshot: AuditSnapshot,
    trials: Iterable[EvaluatedTrial],
    *,
    arm_of: Callable[[TrialRecord], Arm],
    now: datetime,
    prior: Mapping[str, CohortOp] = MappingProxyType({}),
) -> tuple[CohortOp, ...]:
    """One op per comparable write among *trials*, joined to *snapshot*'s sweep matches and audits.

    A trial the caller steered (``measures.excluded``) or with no stored id is
    not comparable. A baseline link absent from the snapshot's sweep matches is
    MISSING, and so is an unhashed link. A verdict is pending only on a hashed
    link whose candidate work is still pending, so an unhashed link is never
    owed one; a link whose work ended without a verdict is priced
    baseline-only, the candidate never having run. A treated separation takes
    its parent from its withheld link, with no sweep rating. A separation's
    duplicate, and a treated one's delivery (:func:`_delivered`), need the
    check recorded for its trial and are unknown until it is.

    *prior* maps an op id to the op this function returned at the caller's
    previous evaluation, which the caller persisted unchanged; the caller never
    derives owed evidence itself. Three things carry over from it:

    * ``owed_since``: an op that owes evidence (:attr:`CohortOp.owes_evidence`)
      keeps its prior ``owed_since`` while it stayed owed, owes since *now* when
      its evidence was resolved before, and owes since it settled when it was
      never seen. An op that owes nothing has none.
    * ``last_resolved``: an op that owes evidence carries the answers and facts
      of the latest evaluation that found its evidence resolved, through any
      number of owing evaluations (a sibling landing on the parent re-opens a
      preview's answer until ε re-asks it).
    * Answers: once a trial's pair text is gone (purged or erased) ε can no
      longer re-render it, so its answers go stale for good; an op that was
      ever found with its evidence resolved keeps those last resolved answers instead of
      owing evidence nobody can ever supply, whatever it owed in between.
      While the pair text exists ε's current answers stand. Otherwise an
      erasure withdraws whatever reader evidence was still owed (the op stays
      in W and in harm, :attr:`CohortOp.evidence_withdrawn` names it), whereas a
      purge of never-resolved evidence keeps it owed.
    """
    _require_aware('now', now)
    audits = {audit.key: audit for audit in snapshot.ops}
    sweeps = {match.link: match.rating for match in snapshot.sweep_matches}
    ops: list[CohortOp] = []
    for trial in trials:
        record, measures, verdict = trial.evidence.record, trial.evidence.measures, trial.evidence.verdict
        check = trial.evidence.check
        if record.stored_id is None or record.settled_at is None or (measures is not None and measures.excluded):
            continue
        link = baseline_link(trial)
        action = None if verdict is None else verdict.action
        separated = action in SEPARATIONS
        # A verdict is pending only on a hashed link whose candidate work is still
        # pending, so an unhashed link is never owed one. A hashed link whose work
        # ended without a verdict (shed, or erased) never ran, so it is priced
        # baseline-only and its absence is left to the coverage gate.
        pending = link is not None and verdict is None and record.work is WorkState.PENDING
        candidate_due = separated or (link is not None and verdict is not None) or pending
        if link is not None:
            parent_id, sweep = link.parent_id, sweeps.get(link, SweepRating.MISSING)
        elif record.linked_parent_id is not None:
            # An unhashed link: in L, never in M; the pair was dropped, so the candidate was not due.
            parent_id, sweep = record.linked_parent_id, SweepRating.MISSING
        elif (withheld := withheld_link(trial)) is not None:
            # A treated separation: PRD §5 imputes no sweep label for an absent link.
            parent_id, sweep = withheld.parent_id, None
        else:
            parent_id, sweep = None, None
        audit = audits.get(record.key)
        readers = reader_answers(audit) if audit is not None else {}
        flags = audit.flags if audit is not None else frozenset()
        before = prior.get(_op_id(record))
        kept = _last_resolved(before)
        arm = arm_of(record)
        if trial.pair is None and kept is not None:
            readers, flags = kept.readers, kept.standing_flags(flags)
        op = CohortOp(
            op_id=_op_id(record),
            project_id=record.project_id,
            settled_at=record.settled_at,
            arm=arm,
            parent_id=parent_id,
            sweep=sweep,
            action=action,
            readers=readers,
            flags=flags,
            cost=write_cost(measures, verdict, candidate_due=candidate_due),
            verdict_pending=pending,
            pair_erased=trial.pair_erased,
            delivered=_delivered(record, action, arm, check),
            duplicate=check.duplicate if separated and check is not None else None,
        )
        if op.owes_evidence:
            op = dataclasses.replace(op, owed_since=_owed_since(op, before, now), last_resolved=kept)
        ops.append(op)
    return tuple(ops)


def _delivered(
    record: TrialRecord, action: ObservedAction | None, arm: Arm, check: SeparationCheck | None,
) -> bool | None:
    """Whether a treated separation reached its reader as decided; ``None`` for any other op.

    The receipt must have stored a standalone, carrying a related-note
    reference to the pair's parent exactly when the action asked for a preview;
    then the recorded *check* says whether a read shows it, ``None`` until one
    is recorded.
    """
    if arm is not Arm.TREATED or action not in SEPARATIONS:
        return None
    wanted = record.parent_id if action is ObservedAction.STANDALONE_WITH_PREVIEW else None
    if record.linked_parent_id is not None or record.related_earlier_id != wanted:
        return False
    return None if check is None else check.readable


def _last_resolved(before: CohortOp | None) -> ResolvedEvidence | None:
    """The answers and facts of the latest evaluation, up to *before*, that found the op's evidence resolved."""
    if before is None:
        return None
    if not before.evidence_resolved:
        return before.last_resolved
    return ResolvedEvidence(readers=before.readers, flags=before.flags)


def _owed_since(op: CohortOp, before: CohortOp | None, now: datetime) -> datetime | None:
    """When *op*, which owes evidence, first owed it: None (since settling) when it was never seen
    or its evidence was never resolved."""
    if before is None:
        return None
    if not before.evidence_resolved:
        return before.owed_since
    return max(now, op.settled_at)
