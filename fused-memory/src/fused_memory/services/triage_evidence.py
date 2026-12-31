"""The typed, I/O-free vocabulary of the write-triage rollout store: phases, routing, trials and limits.

Contract: ``plans/write-triage-shadow-prd.md`` §§4–6. The store that persists
these records is ``fused_memory/services/triage_store.py::TriageStore``.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from types import MappingProxyType

from fused_memory.services.triage_observation import ObservedAction, ShadowVerdict, TrialMeasures

#: The verdicts that file a note apart from its pair's parent.
SEPARATIONS: frozenset[ObservedAction] = frozenset({ObservedAction.STANDALONE, ObservedAction.STANDALONE_WITH_PREVIEW})


class Phase(StrEnum):
    OFF = 'off'
    BASELINE = 'baseline'
    SHADOW = 'shadow'
    CANARY = 'canary'
    FULL = 'full'
    STOPPED = 'stopped'


class TransitionCause(StrEnum):
    ARMED = 'armed'
    PROMOTED = 'promoted'
    POLICY_STOP = 'policy_stop'
    OPERATOR_STOP = 'operator_stop'


class TransitionRefusal(StrEnum):
    """Why an arm, transition or stop changed nothing."""

    STALE_EPOCH = 'stale_epoch'
    STALE_VERSION = 'stale_version'
    ILLEGAL_EDGE = 'illegal_edge'
    RELEASE_CONSUMED = 'release_consumed'
    EPOCH_LIVE = 'epoch_live'
    DUPLICATE_REPORT = 'duplicate_report'


class WatermarkSource(StrEnum):
    JOURNAL = 'journal'
    LEDGER = 'ledger'


class GapReason(StrEnum):
    """A trial or evaluation that was not observed, counted rather than dropped silently."""

    QUEUE_FULL = 'queue_full'
    SHED = 'shed'
    RECEIPT_EXPIRED = 'receipt_expired'
    EVIDENCE_EXPIRED = 'evidence_expired'
    SOURCE_ERASED = 'source_erased'
    #: The observer's in-memory handoff was full, so a write was never offered.
    HANDOFF_FULL = 'handoff_full'
    #: The journal shows an eligible write that no trial was offered for.
    MISSING_OFFER = 'missing_offer'
    #: The observer stopped before a handed-off write was enrolled.
    OBSERVER_CLOSED = 'observer_closed'
    #: A fresh write of a key whose replay lifetime already holds a trial; this write is not observed.
    LIFETIME_TAKEN = 'lifetime_taken'
    #: The journal shows an owed write with no trial and no write_ops row: a process death or a
    #: recovery path interrupted it, so it is not evidence that a producer skipped the hook.
    INTERRUPTED = 'interrupted'
    #: The journal row of an owed write with no trial does not decode, so the audit cannot tell
    #: what the write did.
    UNDECODABLE_JOURNAL_ROW = 'undecodable_journal_row'
    #: A write in a project outside the epoch's frozen scope: it keeps its baseline filing and is
    #: never a trial, so it is an exclusion, not a shortfall.
    OUT_OF_SCOPE = 'out_of_scope'


#: Offers the observer or the store saw that never became trials, each recorded once by its write_op_id.
UNENROLLED_GAPS: frozenset[GapReason] = frozenset({
    GapReason.QUEUE_FULL, GapReason.HANDOFF_FULL, GapReason.OBSERVER_CLOSED, GapReason.LIFETIME_TAKEN,
    GapReason.OUT_OF_SCOPE,
})

#: The writes the journal audit finds with no trial, recorded per write_op_id in the same unit as
#: the watermark covering them.
JOURNAL_AUDIT_GAPS: frozenset[GapReason] = frozenset({
    GapReason.MISSING_OFFER, GapReason.INTERRUPTED, GapReason.UNDECODABLE_JOURNAL_ROW, GapReason.OUT_OF_SCOPE,
})

#: Every gap counted once per write_op_id, never as a bare count.
PER_WRITE_GAPS: frozenset[GapReason] = UNENROLLED_GAPS | JOURNAL_AUDIT_GAPS

#: Every gap that may enter as a bare count: those not counted per write_op_id.
BARE_COUNT_GAPS: frozenset[GapReason] = frozenset(GapReason) - PER_WRITE_GAPS


class Tally(StrEnum):
    """An independent per-epoch counter the observer keeps beside the trials."""

    #: A read promoted a settled, linked trial's stored child to its parent.
    REDIRECT = 'redirect'


class WorkPriority(StrEnum):
    """Live traffic is served first; background work is shed first."""

    LIVE = 'live'
    BACKGROUND = 'background'


class TrialState(StrEnum):
    OFFERED = 'offered'
    SETTLED = 'settled'
    AMBIGUOUS = 'ambiguous'
    FAILED = 'failed'
    EXPIRED = 'expired'


class WorkState(StrEnum):
    """Where a trial's evaluation work stands; only PENDING counts against capacity."""

    PENDING = 'pending'
    DONE = 'done'
    SHED = 'shed'


class ReceiptState(StrEnum):
    """What the write journal says about a trial's write."""

    DURABLE = 'durable'
    PENDING = 'pending'
    FAILED = 'failed'


class OfferOutcome(StrEnum):
    ENROLLED = 'enrolled'
    SAME_LIFETIME = 'same_lifetime'
    WRITE_OP_CONFLICT = 'write_op_conflict'
    QUEUE_FULL = 'queue_full'
    NO_LIVE_EPOCH = 'no_live_epoch'


class SettleOutcome(StrEnum):
    SETTLED = 'settled'
    AMBIGUOUS = 'ambiguous'
    FAILED = 'failed'
    STILL_PENDING = 'still_pending'
    ALREADY_TERMINAL = 'already_terminal'
    UNKNOWN_WRITE_OP = 'unknown_write_op'
    #: The write's offer never became a trial and is already counted as a gap.
    UNENROLLED = 'unenrolled'


#: The one table of legal phase edges. STOPPED has no successor: a stop is latched.
PHASE_SUCCESSORS: Mapping[Phase, frozenset[Phase]] = MappingProxyType({
    Phase.OFF: frozenset({Phase.BASELINE}),
    Phase.BASELINE: frozenset({Phase.SHADOW, Phase.STOPPED}),
    Phase.SHADOW: frozenset({Phase.CANARY, Phase.STOPPED}),
    Phase.CANARY: frozenset({Phase.FULL, Phase.STOPPED}),
    Phase.FULL: frozenset({Phase.STOPPED}),
    Phase.STOPPED: frozenset(),
})

#: The causes the history may record for a move into each phase: an arm, a promotion or a stop, never one for another.
TARGET_CAUSES: Mapping[Phase, frozenset[TransitionCause]] = MappingProxyType({
    Phase.OFF: frozenset(),
    Phase.BASELINE: frozenset({TransitionCause.ARMED}),
    Phase.SHADOW: frozenset({TransitionCause.PROMOTED}),
    Phase.CANARY: frozenset({TransitionCause.PROMOTED}),
    Phase.FULL: frozenset({TransitionCause.PROMOTED}),
    Phase.STOPPED: frozenset({TransitionCause.POLICY_STOP, TransitionCause.OPERATOR_STOP}),
})

#: The phases of a live epoch, in which trials are enrolled.
TRIAL_PHASES: frozenset[Phase] = frozenset({Phase.BASELINE, Phase.SHADOW, Phase.CANARY, Phase.FULL})

ROUTING_BUCKETS = 10_000

_SHA256_HEX = re.compile(r'[0-9a-f]{64}')

#: A frozen report's metric values: numbers only, so no text can be frozen into one.
MetricValue = int | float | bool | None


def may_transition(current: Phase, target: Phase) -> bool:
    return target in PHASE_SUCCESSORS[current]


def may_record(target: Phase, cause: TransitionCause) -> bool:
    return cause in TARGET_CAUSES[target]


def require_cause(target: Phase, cause: TransitionCause) -> None:
    """Raise ValueError unless *cause* may be recorded for a move to *target*."""
    if not may_record(target, cause):
        raise ValueError(f'a {cause.value} cause cannot record a move to {target.value}')


def require_gap_in(reason: GapReason, allowed: frozenset[GapReason], what: str) -> None:
    """Raise ValueError unless *reason* is in *allowed*, the gap set an entry point accepts; *what* names that set.

    The one check of gap-set membership, so every gap set is enforced alike.
    """
    if reason not in allowed:
        raise ValueError(
            f'{reason.value!r} is not {what} gap; expected one of {sorted(r.value for r in allowed)}',
        )


def routing_bucket(salt: str, write_key: str) -> int:
    """The bucket in ``range(ROUTING_BUCKETS)`` that routes *write_key* under *salt*.

    Stable across retries and restarts because both inputs are; a re-armed
    epoch draws a new salt and so a new partition.
    """
    digest = hashlib.sha256(salt.encode() + b'\x00' + write_key.encode()).digest()
    return int.from_bytes(digest[:8], 'big') % ROUTING_BUCKETS


@dataclass(frozen=True, slots=True)
class EpochState:
    epoch_id: str
    phase: Phase
    version: int
    routing_salt: str
    policy_digest: str
    release_id: str
    phase_started_at: datetime
    armed_at: datetime

    def bucket(self, write_key: str) -> int:
        return routing_bucket(self.routing_salt, write_key)


@dataclass(frozen=True, slots=True)
class ArmRequest:
    """Arm a fresh epoch from *release_id*, provided the latest epoch is still *expected_prior_epoch*."""

    release_id: str
    policy_digest: str
    expected_prior_epoch: str | None
    at: datetime


@dataclass(frozen=True, slots=True)
class FrozenReport:
    """An immutable aggregate report: numeric metrics only, copied into a read-only mapping."""

    report_id: str
    metrics: Mapping[str, MetricValue]

    def __post_init__(self) -> None:
        for key, value in self.metrics.items():
            if not isinstance(key, str):
                raise ValueError(
                    f'a frozen report names its metrics with str; got a {type(key).__name__} key',
                )
            if value is not None and not isinstance(value, int | float):
                raise ValueError(
                    f'metric {key!r} has type {type(value).__name__}; '
                    'a frozen report holds int, float, bool or None only',
                )
        object.__setattr__(self, 'metrics', MappingProxyType(dict(self.metrics)))


@dataclass(frozen=True, slots=True)
class TransitionRequest:
    """Move *epoch_id* from *expected_version* to *target*, with its report and watermarks, atomically.

    Its *cause* must name the move (:data:`TARGET_CAUSES`), so the durable
    history never records a promotion as a stop or a stop as a promotion.
    """

    epoch_id: str
    expected_version: int
    target: Phase
    cause: TransitionCause
    at: datetime
    report: FrozenReport | None = None
    watermarks: Mapping[WatermarkSource, int] = field(
        default_factory=lambda: MappingProxyType({}),
    )

    def __post_init__(self) -> None:
        require_cause(self.target, self.cause)
        object.__setattr__(self, 'watermarks', MappingProxyType(dict(self.watermarks)))


@dataclass(frozen=True, slots=True)
class EpochChange:
    """The epoch as it stands after a request, and why nothing changed when *refusal* is set."""

    state: EpochState | None
    refusal: TransitionRefusal | None

    @property
    def applied(self) -> bool:
        return self.refusal is None


@dataclass(frozen=True, slots=True)
class JournalAudit:
    """One journal-audit pass: the rows after *after* up to *position*, and the per-write gaps it found.

    *after* is the JOURNAL watermark the pass read from; the store applies
    the audit only while the watermark still stands there, so one journal
    range is audited once. Each reason's ids are deduplicated in order.
    """

    epoch_id: str
    after: int
    position: int
    gaps: Mapping[GapReason, Sequence[str]]
    at: datetime

    def __post_init__(self) -> None:
        if self.position < self.after:
            raise ValueError(
                f'a journal audit cannot end at {self.position}, before it starts at {self.after}',
            )
        frozen: dict[GapReason, tuple[str, ...]] = {}
        for reason, ids in self.gaps.items():
            require_gap_in(reason, JOURNAL_AUDIT_GAPS, 'a journal-audit')
            if isinstance(ids, str):
                raise ValueError(
                    f'{reason.value} holds a sequence of write_op_ids, not one str; got {ids!r}',
                )
            frozen[reason] = tuple(dict.fromkeys(ids))
        object.__setattr__(self, 'gaps', MappingProxyType(frozen))


@dataclass(frozen=True, slots=True)
class JournalAuditResult:
    """What a :class:`JournalAudit` did: whether it applied, the JOURNAL position after it, and the new gaps.

    *recorded* counts the ids newly recorded per reason, zeros omitted; a
    stale audit (*applied* False) records nothing and reports the stored position.
    """

    applied: bool
    position: int
    recorded: Mapping[GapReason, int]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, 'recorded',
            MappingProxyType({reason: n for reason, n in self.recorded.items() if n}),
        )


@dataclass(frozen=True, slots=True)
class PhaseChange:
    """One row of an epoch's transition history."""

    epoch_id: str
    version: int
    from_phase: Phase
    to_phase: Phase
    cause: TransitionCause
    at: datetime
    report_id: str | None


@dataclass(frozen=True, slots=True)
class TrialPair:
    """The exact frozen pair a trial is evaluated on. Its texts never appear in a repr."""

    parent_id: str
    parent_sha256: str
    child_sha256: str
    parent_text: str = field(repr=False)
    child_text: str = field(repr=False)

    def __post_init__(self) -> None:
        for name in ('parent_sha256', 'child_sha256'):
            if _SHA256_HEX.fullmatch(getattr(self, name)) is None:
                raise ValueError(f'{name} must be 64 lowercase hex characters')


@dataclass(frozen=True, slots=True)
class TrialOffer:
    epoch_id: str
    phase_version: int
    write_key: str
    write_op_id: str
    project_id: str
    priority: WorkPriority
    at: datetime
    pair: TrialPair | None = None
    #: What the shadow measured for this write, persisted in the offer's unit.
    measures: TrialMeasures | None = None


@dataclass(frozen=True, slots=True)
class TrialKey:
    """A trial's identity: its write_key and the replay lifetime it was enrolled in."""

    write_key: str
    lifetime: int


@dataclass(frozen=True, slots=True)
class TrialRecord:
    """A trial as stored: ids and digests, never text."""

    key: TrialKey
    epoch_id: str
    phase_version: int
    write_op_id: str
    project_id: str
    bucket: int
    priority: WorkPriority
    state: TrialState
    work: WorkState
    offered_at: datetime
    settled_at: datetime | None
    stored_id: str | None
    parent_id: str | None
    parent_sha256: str | None
    child_sha256: str | None
    #: The parent the durable write actually linked to, from its receipt.
    linked_parent_id: str | None = None
    #: The earlier record the stored note's related-note reference names, from its receipt.
    related_earlier_id: str | None = None


@dataclass(frozen=True, slots=True)
class Receipt:
    """The write journal's account of one write_op_id: the only thing that settles a trial."""

    write_op_id: str
    state: ReceiptState
    stored_ids: tuple[str, ...]
    at: datetime
    #: The parent the stored record links to, as its journaled intent says; ``None`` for a standalone.
    linked_parent_id: str | None = None
    #: The earlier record the stored note's related-note reference names; ``None`` when it carries none.
    related_earlier_id: str | None = None


@dataclass(frozen=True, slots=True)
class SeparationCheck:
    """What the live stores showed about one settled separation, looked up once."""

    #: A standalone with the same text was already there before the write.
    duplicate: bool
    #: Whether a read shows the change; ``None`` when no standalone was stored.
    readable: bool | None
    checked_at: datetime


@dataclass(frozen=True, slots=True)
class UncheckedSeparation:
    """A settled separation whose :class:`SeparationCheck` is still due."""

    trial: TrialRecord
    action: ObservedAction
    child_text: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class TrialEvidence:
    """One trial with what was measured at offer, decided at finish and checked after it settled, for joins."""

    record: TrialRecord
    measures: TrialMeasures | None
    verdict: ShadowVerdict | None
    check: SeparationCheck | None = None


@dataclass(frozen=True, slots=True)
class EvaluatedCursor:
    """Where a page of :meth:`TriageStore.evaluated_trials` ended: the last row's settle order key."""

    settled_at: datetime
    write_key: str
    lifetime: int


@dataclass(frozen=True, slots=True)
class EvaluatedTrial:
    """One receipted trial of an epoch for the audit: its evidence, and its frozen pair while the text is kept.

    ``evidence.verdict`` is ``None`` while the evaluation is pending; ``pair``
    is ``None`` once retention purged, or an erasure dropped, the pair text,
    and ``pair_erased`` says which.
    """

    evidence: TrialEvidence
    pair: TrialPair | None
    #: An erasure dropped this trial's pair text, at offer, at settle or after; never set for a purge.
    pair_erased: bool = False

    def __post_init__(self) -> None:
        if self.pair_erased and self.pair is not None:
            raise ValueError(
                f'trial {self.evidence.record.key} has pair_erased set, so it carries no pair text',
            )

    @property
    def cursor(self) -> EvaluatedCursor:
        record = self.evidence.record
        if record.settled_at is None:
            raise ValueError('an evaluated trial always has a receipt')
        return EvaluatedCursor(record.settled_at, record.key.write_key, record.key.lifetime)


@dataclass(frozen=True, slots=True)
class OfferResult:
    outcome: OfferOutcome
    trial: TrialRecord | None


@dataclass(frozen=True, slots=True)
class SettleResult:
    outcome: SettleOutcome
    trial: TrialRecord | None


@dataclass(frozen=True, slots=True)
class PendingTrial:
    """A settled trial whose evaluation is still due, with the exact pair it is evaluated on."""

    trial: TrialRecord
    pair: TrialPair


@dataclass(frozen=True, slots=True)
class PurgeReport:
    """What a retention purge or an erasure removed, and whether the WAL copies went with it."""

    pair_texts_deleted: int
    receipts_expired: int
    more_remaining: bool
    wal_truncated: bool


@dataclass(frozen=True, slots=True)
class TriageLimits:
    pending_capacity: int = 2000
    pair_text_retention: timedelta = timedelta(days=35)
    receipt_hold: timedelta = timedelta(hours=72)

    def __post_init__(self) -> None:
        if self.pending_capacity < 1:
            raise ValueError(f'pending_capacity must be positive; got {self.pending_capacity}')
        for name in ('pair_text_retention', 'receipt_hold'):
            if getattr(self, name) <= timedelta(0):
                raise ValueError(f'{name} must be positive; got {getattr(self, name)}')
