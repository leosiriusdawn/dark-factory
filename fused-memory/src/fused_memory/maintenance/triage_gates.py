"""The write-triage rollout gates: one pure, versioned evaluation per phase (PRD plans/write-triage-shadow-prd.md §§4–6, leaf ζ).

:func:`evaluate_rollout` reads one :class:`~fused_memory.maintenance.triage_cohort.RolloutInputs`
and returns a :class:`RolloutDecision`. The decision holds an outcome, the phase
to move to if any, typed findings with observed and required values, numeric
metrics ready to freeze as a ``FrozenReport``, and the digests of its inputs
and policy. Nothing here reads a store, a clock or a model, so the same inputs
always give the same decision. η (the transition authority) persists the cut,
reports and transitions.

Every threshold has one home, :class:`GatePolicy`. Boundaries are compared
exactly: D as a Fraction, every count rule in integers. Nothing is rounded to
pass.

* OFF and STOPPED are inert. A stop is latched, and nothing here reopens it.
* BASELINE promotes after seven complete UTC days with every component's
  liveness proven and its health measured; missing evidence then stops.
* SHADOW freezes the first complete UTC day d in [14, 28] whose counts alone
  meet the floors, once the 48 h sweep allowance after it has passed. A cut
  the caller persisted is never re-selected. The frozen cohort is scored
  once, after its evidence is complete or the 72 h grace has run out.
* CANARY tests delivery and safety on the treated arm only. Controls are
  reported, never scored. A treated harm or lost instrumentation stops at
  once, and cumulative treated health is enforced from the twentieth treated write.
* FULL stops at once on harm, lost instrumentation or a lost per-write cost
  measurement, and on evidence or an unreadable audit still owed after 72 h.
  Look j covers exactly the first 1000·2^(j−1) treated writes, and stops on a
  one-sided whole-parent bound at tail 0.01/(j(j+1)) once it holds 30 changes
  and 10 previews. A look scores re-owed evidence on the op's last resolved
  answers; only evidence never resolved defers it.

In every phase that scores owed evidence, evidence an erasure took before it
resolved is withdrawn, never owed. Every decision made once a phase has scored
its changes counts the withdrawn ones in one ERASED_EVIDENCE notice: FULL's
live changes, CANARY's treated changes until its cut and its cut cohort after,
and SHADOW's cut cohort (SHADOW scores no change before its cut).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import threading
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from fractions import Fraction
from types import MappingProxyType
from typing import Any, Final, Generic, TypeVarTuple

from fused_memory.maintenance.triage_audit import AuditRefusal, OpFlag
from fused_memory.maintenance.triage_cohort import (
    PENDING_FLAGS,
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    RolloutInputs,
)
from fused_memory.maintenance.triage_readers import ReaderId
from fused_memory.maintenance.triage_statistics import (
    DECISION_DRAWS,
    DECISION_SEED,
    MAX_DRAWS,
    PairedCluster,
    PairedInterval,
    RateBound,
    RatioStatistic,
    Side,
    look_draws,
    look_tail,
    nearest_rank,
    paired_difference,
    paired_interval,
    ratio_bounds,
)
from fused_memory.maintenance.triage_sweep_evidence import SweepRating
from fused_memory.services.triage_evidence import MetricValue, Phase

__all__ = [
    'GATE_POLICY',
    'GATE_POLICY_VERSION',
    'GateFinding',
    'GateOutcome',
    'GatePolicy',
    'GateReason',
    'RolloutDecision',
    'evaluate_rollout',
    'evaluate_rollout_off_loop',
]

#: Bump whenever a threshold, a definition or the evaluation's order changes.
GATE_POLICY_VERSION: Final = 8

_DAY: Final = timedelta(days=1)
_P95: Final = Fraction(19, 20)


@dataclass(frozen=True, slots=True)
class GatePolicy:
    """Every frozen threshold of PRD §§5–6; :meth:`digest` names this exact set."""

    version: int = GATE_POLICY_VERSION
    # The shadow cut.
    shadow_min_days: int = 14
    enrollment_days: int = 28
    sweep_allowance: timedelta = timedelta(hours=48)
    evidence_grace: timedelta = timedelta(hours=72)
    min_writes: int = 1000
    min_matched: int = 500
    min_changes: int = 30
    min_decisive_percent: int = 85
    # The shadow benefit.
    decision_seed: int = DECISION_SEED
    decision_draws: int = DECISION_DRAWS
    min_drop_points: Fraction = Fraction(3)
    min_mean_avoided_per_100: Fraction = Fraction(2)
    max_lost_per_100: Fraction = Fraction(1)
    concentration_min_changes: int = 5
    max_distracting_percent: int = 20
    min_previews: int = 10
    # Baseline.
    baseline_days: int = 7
    # Canary.
    canary_min_days: int = 7
    canary_min_treated: int = 100
    canary_min_changes: int = 5
    canary_min_previews: int = 2
    canary_health_from: int = 20
    # Full monitoring.
    first_look_writes: int = 1000
    look_min_changes: int = 30
    look_min_previews: int = 10
    sparse_alert_days: int = 28
    health_window: timedelta = timedelta(hours=24)
    health_min_observations: int = 100
    # Operational health.
    max_judge_p95_seconds: float = 10.0
    max_spend_per_write_usd: float = 0.01
    max_fail_open_rise_points: Fraction = Fraction(1, 2)
    min_coverage_percent: int = 99
    min_reconciliation_percent: int = 99
    max_decorated_read_extra_ms: float = 50.0
    max_add_p95_extra_ms: float = 100.0

    def as_record(self) -> dict[str, Any]:
        record: dict[str, Any] = {}
        for name in self.__dataclass_fields__:
            value = getattr(self, name)
            if isinstance(value, timedelta):
                value = value.total_seconds()
            elif isinstance(value, Fraction):
                value = str(value)
            record[name] = value
        return record

    def digest(self) -> str:
        canonical = json.dumps(self.as_record(), sort_keys=True, separators=(',', ':'))
        return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


GATE_POLICY: Final = GatePolicy()


class GateOutcome(StrEnum):
    #: Evidence or time is still owed; decide nothing yet.
    WAIT = 'wait'
    #: Move to :attr:`RolloutDecision.target`.
    PROMOTE = 'promote'
    #: Latch a stop.
    STOP = 'stop'
    #: Full-phase monitoring found nothing to stop on.
    CONTINUE = 'continue'
    #: OFF or STOPPED: nothing is evaluated.
    INERT = 'inert'


class GateReason(StrEnum):
    """Why a decision waits, stops or is inert."""

    NOT_ARMED = 'not_armed'
    LATCHED = 'latched'
    AWAITING_DAYS = 'awaiting_days'
    AWAITING_CUT = 'awaiting_cut'
    AWAITING_EVIDENCE = 'awaiting_evidence'
    #: No daily cut met the sample floors by the enrollment cap.
    INSUFFICIENT_SAMPLE = 'insufficient_sample'
    INSUFFICIENT_PREVIEWS = 'insufficient_previews'
    #: D's interval has an empty denominator or an invalid replicate.
    INVALID_INTERVAL = 'invalid_interval'
    DROP_BELOW_FLOOR = 'drop_below_floor'
    LOWER_BOUND_NOT_POSITIVE = 'lower_bound_not_positive'
    AVOIDANCE_BELOW_FLOOR = 'avoidance_below_floor'
    READER_NOT_POSITIVE = 'reader_not_positive'
    LOSS_ABOVE_CEILING = 'loss_above_ceiling'
    #: A project with enough changes lost more useful links than it avoided wrong ones, for some reader.
    PROJECT_LOSS = 'project_loss'
    CLUTTER_ABOVE_CEILING = 'clutter_above_ceiling'
    SAFETY_FAILURE = 'safety_failure'
    DUPLICATE_STANDALONE = 'duplicate_standalone'
    #: A treated change was not stored as the candidate decided, or no read shows it.
    UNDELIVERED_CHANGE = 'undelivered_change'
    DRIFT = 'drift'
    MISSING_READER = 'missing_reader'
    UNRESOLVED_EVIDENCE = 'unresolved_evidence'
    #: A linked write's candidate verdict is still being computed.
    PENDING_VERDICT = 'pending_verdict'
    AUDIT_UNAVAILABLE = 'audit_unavailable'
    EVIDENCE_EXPIRED = 'evidence_expired'
    #: A measurement a gate needs is absent; :attr:`GateFinding.check` names the gate.
    MISSING_MEASUREMENT = 'missing_measurement'
    #: A pipeline component's liveness is unproven.
    MISSING_INSTRUMENTATION = 'missing_instrumentation'
    JUDGE_P95 = 'judge_p95'
    SPEND = 'spend'
    FAIL_OPEN_RISE = 'fail_open_rise'
    COVERAGE = 'coverage'
    RECONCILIATION = 'reconciliation'
    REPAIR_BACKLOG = 'repair_backlog'
    SWEEP_OVERDUE = 'sweep_overdue'
    READ_LATENCY = 'read_latency'
    ADD_LATENCY = 'add_latency'
    #: Full monitoring: the upper bound on mean wrong links avoided fell below the floor.
    AVOIDANCE_DETERIORATED = 'avoidance_deteriorated'
    #: Full monitoring: a reader's lower bound on useful links lost exceeds the ceiling.
    LOSS_DETERIORATED = 'loss_deteriorated'
    #: Full monitoring: a reader's lower bound on distracting previews exceeds the ceiling.
    CLUTTER_DETERIORATED = 'clutter_deteriorated'
    #: The next look needs more than the draw cap: a fresh measurement epoch is required.
    MONITORING_CAP = 'monitoring_cap'
    #: A notice: the look holds too few changes or previews to bound, or
    #: FULL's trailing window too few writes to judge its health rates.
    SPARSE_DATA = 'sparse_data'
    #: A notice: the full phase is still sparse after the alert horizon.
    SPARSE_ALERT = 'sparse_alert'
    #: A notice: the look stood these ops on the answers they last resolved,
    #: whether or not it went on to compute bounds; their re-opened evidence is
    #: still within its grace.
    REOPENED_EVIDENCE = 'reopened_evidence'
    #: A notice: an erasure took these changes' pair text before their evidence
    #: resolved, so that evidence is withdrawn, never owed; they stay in W and in harm.
    ERASED_EVIDENCE = 'erased_evidence'


#: Refusals that mean the evidence was produced under other rules: a fresh shadow is required (PRD §5).
DRIFT_REFUSALS: Final = frozenset({
    AuditRefusal.DRIFT_POLICY, AuditRefusal.DRIFT_ADJUDICATOR, AuditRefusal.DRIFT_QUESTIONS,
    AuditRefusal.RENDERER_DRIFT,
})
#: Epoch-wide refusals whose causes are checked on the evaluated cohort's own ops instead.
#: Every refusal in neither set is an unreadable audit, so one ε adds later fails closed.
COHORT_SCOPED_REFUSALS: Final = frozenset({AuditRefusal.MEMBERSHIP_INCOMPLETE})
#: Op facts that block a change outright (PRD §4): every flag that does not say evidence is
#: still owed, so a flag ε adds later blocks until someone classifies it (fails closed).
SAFETY_FLAGS: Final = frozenset(OpFlag) - PENDING_FLAGS


@dataclass(frozen=True, slots=True)
class GateFinding:
    """One reason, with the value observed against the value required and what it is about."""

    reason: GateReason
    observed: int | float | None = None
    required: int | float | None = None
    #: The key in :attr:`RolloutDecision.metrics` that *observed* reports.
    metric: str | None = None
    reader: ReaderId | None = None
    project_id: str | None = None
    #: For MISSING_MEASUREMENT: the gate that could not be checked.
    check: GateReason | None = None
    flag: OpFlag | None = None
    refusal: AuditRefusal | None = None
    component: Component | None = None
    #: The affected ops, for the access-controlled remediation list.
    op_ids: tuple[str, ...] = ()

    def as_record(self) -> dict[str, Any]:
        return {
            'reason': self.reason.value,
            'observed': self.observed,
            'required': self.required,
            'metric': self.metric,
            'reader': None if self.reader is None else self.reader.value,
            'project_id': self.project_id,
            'check': None if self.check is None else self.check.value,
            'flag': None if self.flag is None else self.flag.value,
            'refusal': None if self.refusal is None else self.refusal.value,
            'component': None if self.component is None else self.component.value,
            'op_ids': list(self.op_ids),
        }


def _number(value: Fraction | float | int | None) -> float | int | None:
    return float(value) if isinstance(value, Fraction) else value


@dataclass(frozen=True, slots=True)
class RolloutDecision:
    """One evaluation's result. Only :attr:`findings` block; :attr:`notices` inform."""

    epoch_id: str
    phase: Phase
    outcome: GateOutcome
    target: Phase | None
    findings: tuple[GateFinding, ...]
    metrics: Mapping[str, MetricValue]
    evaluated_at: datetime
    inputs_digest: str
    policy_version: int
    policy_digest: str
    cut: datetime | None = None
    interval: PairedInterval | None = None
    bounds: Mapping[str, RateBound] = field(default_factory=lambda: MappingProxyType({}))
    notices: tuple[GateFinding, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, 'metrics', MappingProxyType(dict(self.metrics)))
        object.__setattr__(self, 'bounds', MappingProxyType(dict(self.bounds)))

    @property
    def reasons(self) -> frozenset[GateReason]:
        return frozenset(finding.reason for finding in self.findings)

    def as_record(self) -> dict[str, Any]:
        """The text-free report: counts, findings, uncertainty and the digests of inputs and policy."""
        return {
            'epoch_id': self.epoch_id,
            'phase': self.phase.value,
            'outcome': self.outcome.value,
            'target': None if self.target is None else self.target.value,
            'evaluated_at': self.evaluated_at.isoformat(),
            'cut': None if self.cut is None else self.cut.isoformat(),
            'findings': [finding.as_record() for finding in self.findings],
            'notices': [notice.as_record() for notice in self.notices],
            'metrics': dict(self.metrics),
            'interval': None if self.interval is None else self.interval.as_record(),
            'bounds': {name: bound.as_record() for name, bound in sorted(self.bounds.items())},
            'inputs_digest': self.inputs_digest,
            'policy': {'version': self.policy_version, 'digest': self.policy_digest},
        }


# ---------------------------------------------------------------------------
# The evaluation context.
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Context:
    inputs: RolloutInputs
    policy: GatePolicy
    cancel: Callable[[], bool] | None

    def decide(
        self,
        outcome: GateOutcome,
        findings: Iterable[GateFinding] = (),
        metrics: Mapping[str, MetricValue] | None = None,
        *,
        target: Phase | None = None,
        cut: datetime | None = None,
        interval: PairedInterval | None = None,
        bounds: Mapping[str, RateBound] | None = None,
        notices: Iterable[GateFinding] = (),
    ) -> RolloutDecision:
        if outcome is GateOutcome.STOP:
            target = Phase.STOPPED
        return RolloutDecision(
            epoch_id=self.inputs.epoch_id,
            phase=self.inputs.phase,
            outcome=outcome,
            target=target,
            findings=tuple(findings),
            metrics=metrics or {},
            evaluated_at=self.inputs.now,
            inputs_digest=self.inputs.digest(),
            policy_version=self.policy.version,
            policy_digest=self.policy.digest(),
            cut=cut,
            interval=interval,
            bounds=bounds or {},
            notices=tuple(notices),
        )

    def phase_ops(self, *, before: datetime | None = None) -> list[CohortOp]:
        """The ops settled since the phase started, and before *before* when given."""
        start = self.inputs.phase_started_at
        return [
            op for op in self.inputs.ops
            if op.settled_at >= start and (before is None or op.settled_at < before)
        ]

    def arm_ops(self, arm: Arm, *, before: datetime | None = None) -> list[CohortOp]:
        """The ops of *arm* settled since the phase started, and before *before* when given."""
        return [op for op in self.phase_ops(before=before) if op.arm is arm]

    def epoch_ops(self, arm: Arm) -> list[CohortOp]:
        """Every op of *arm* the inputs carry, whichever phase it settled in."""
        return [op for op in self.inputs.ops if op.arm is arm]


# ---------------------------------------------------------------------------
# Counts and the daily cut.
# ---------------------------------------------------------------------------


def _complete_day_ends(start: datetime, first: int, last: int) -> list[datetime]:
    """The ends of complete UTC days *first*..*last* after *start* (day 1 is the first full day)."""
    midnight = start.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    if midnight < start:
        midnight += _DAY
    return [midnight + day * _DAY for day in range(first, last + 1)]


def _percent(numerator: int, denominator: int) -> float | None:
    return None if denominator == 0 else 100 * numerator / denominator


def _sample_floors(ops: Sequence[CohortOp], policy: GatePolicy) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """The cut's count-only floors (PRD §5): W, |M|, proposed changes and the decisive share of L."""
    linked = sum(1 for op in ops if op.linked)
    matched = sum(1 for op in ops if op.matched)
    changes = sum(1 for op in ops if op.changed)
    counts: dict[str, MetricValue] = {
        'writes': len(ops), 'linked': linked, 'matched': matched, 'changes': changes,
        'decisive_percent': _percent(matched, linked),
    }
    unmet: list[GateFinding] = []
    for metric, observed, required in (
        ('writes', len(ops), policy.min_writes),
        ('matched', matched, policy.min_matched),
        ('changes', changes, policy.min_changes),
    ):
        if observed < required:
            unmet.append(GateFinding(GateReason.INSUFFICIENT_SAMPLE, observed, required, metric=metric))
    if linked == 0 or 100 * matched < policy.min_decisive_percent * linked:
        unmet.append(GateFinding(
            GateReason.INSUFFICIENT_SAMPLE, counts['decisive_percent'], policy.min_decisive_percent,
            metric='decisive_percent',
        ))
    return counts, unmet


@dataclass(frozen=True)
class _CutSearch:
    cut: datetime | None
    #: Every candidate was examined and none qualified.
    exhausted: bool
    counts: Mapping[str, MetricValue]
    unmet: tuple[GateFinding, ...]


def _search_cut(
    ctx: _Context, arm: Arm, *, first_day: int, last_day: int, allowance: timedelta,
    floors: Callable[[Sequence[CohortOp]], tuple[dict[str, MetricValue], list[GateFinding]]],
) -> _CutSearch:
    """The first evaluable daily cut whose counts meet *floors*; candidates are never skipped."""
    counts, unmet = floors(ctx.arm_ops(arm, before=ctx.inputs.now))
    for end in _complete_day_ends(ctx.inputs.phase_started_at, first_day, last_day):
        if ctx.inputs.now < end + allowance:
            return _CutSearch(None, False, counts, tuple(unmet))
        counts, unmet = floors(ctx.arm_ops(arm, before=end))
        if not unmet:
            return _CutSearch(end, False, counts, ())
    return _CutSearch(None, True, counts, tuple(unmet))


# ---------------------------------------------------------------------------
# Evidence.
# ---------------------------------------------------------------------------


def _drift(ctx: _Context) -> list[GateFinding]:
    return [
        GateFinding(GateReason.DRIFT, refusal=refusal)
        for refusal in sorted(ctx.inputs.audit_refusals.keys() & DRIFT_REFUSALS)
    ]


def _owed(ops: Sequence[CohortOp]) -> list[GateFinding]:
    """Evidence still owed about *ops*: pending verdicts, and reader answers and audit facts on changes."""
    missing: dict[ReaderId, list[str]] = defaultdict(list)
    flagged: dict[OpFlag, list[str]] = defaultdict(list)
    pending = tuple(op.op_id for op in ops if op.verdict_pending)
    for op in ops:
        for reader in op.missing_readers:
            missing[reader].append(op.op_id)
        for flag in sorted(op.pending_flags):
            flagged[flag].append(op.op_id)
    findings = [
        GateFinding(GateReason.MISSING_READER, observed=len(ids), required=0, reader=reader, op_ids=tuple(ids))
        for reader, ids in sorted(missing.items())
    ]
    findings += [
        GateFinding(GateReason.UNRESOLVED_EVIDENCE, observed=len(ids), required=0, flag=flag, op_ids=tuple(ids))
        for flag, ids in sorted(flagged.items())
    ]
    if pending:
        findings.append(GateFinding(GateReason.PENDING_VERDICT, observed=len(pending), required=0, op_ids=pending))
    return findings


@dataclass(frozen=True)
class _Unreadable:
    """Unreadable-audit findings, split by whether each refusal has outlived the evidence grace."""

    expired: tuple[GateFinding, ...]
    young: tuple[GateFinding, ...]


def _unreadable(ctx: _Context) -> _Unreadable:
    """Each refusal that is neither drift nor cohort-scoped, aged by when it was first seen."""
    grace, now = ctx.policy.evidence_grace, ctx.inputs.now
    expired: list[GateFinding] = []
    young: list[GateFinding] = []
    for refusal, seen in sorted(ctx.inputs.audit_refusals.items()):
        if refusal in DRIFT_REFUSALS or refusal in COHORT_SCOPED_REFUSALS:
            continue
        finding = GateFinding(
            GateReason.AUDIT_UNAVAILABLE, (now - seen).total_seconds() / 3600, grace.total_seconds() / 3600,
            refusal=refusal,
        )
        if now >= seen + grace:
            expired.append(finding)
        else:
            young.append(finding)
    return _Unreadable(tuple(expired), tuple(young))


def _op_ids(findings: Sequence[GateFinding]) -> tuple[str, ...]:
    """Every op *findings* name, sorted and once each."""
    return tuple(sorted({op_id for finding in findings for op_id in finding.op_ids}))


def _awaiting(owed: Sequence[GateFinding]) -> list[GateFinding]:
    """What a decision still waits for, in every phase.

    One AWAITING_EVIDENCE finding counts and names the ops *owed* covers. An
    unreadable audit names no op, so each such finding follows it unchanged:
    without it a wait on a refusal alone would read as awaiting nothing.
    """
    op_ids = _op_ids(owed)
    refusals = [finding for finding in owed if finding.reason is GateReason.AUDIT_UNAVAILABLE]
    return [GateFinding(GateReason.AWAITING_EVIDENCE, observed=len(op_ids), op_ids=op_ids), *refusals]


def _erased_evidence(ops: Sequence[CohortOp]) -> list[GateFinding]:
    """One ERASED_EVIDENCE notice counting and naming the *ops* whose evidence an erasure withdrew; empty when none.

    Such a change stays in W, in harm and in the reader counts with whatever
    answers it has. This notice is what exposes the bias that leaves, which is
    an accepted risk: if users disproportionately erase harmful separations,
    withdrawal could hide harm.

    * A missing membership answer counts as neither avoided nor lost. That is
      conservative for avoidance and optimistic for loss.
    * A preview with no clutter word still counts as a preview, but never as
      distracting. It dilutes each reader's distracting share
      (CLUTTER_ABOVE_CEILING, FULL's ``distracting.*`` bound) and counts toward
      the min_previews, canary_min_previews and look_min_previews floors
      though nobody judged it. That is optimistic.

    Bounding the erased share would be a new PRD threshold, which needs a
    human ruling.
    """
    op_ids =tuple(sorted(op.op_id for op in ops if op.evidence_withdrawn))
    return [GateFinding(GateReason.ERASED_EVIDENCE, observed=len(op_ids), op_ids=op_ids)] if op_ids else []


def _expired(owed: Sequence[GateFinding]) -> list[GateFinding]:
    """*owed* evidence past its deadline, led by one EVIDENCE_EXPIRED finding naming every op it covers."""
    op_ids = _op_ids(owed)
    return [GateFinding(GateReason.EVIDENCE_EXPIRED, len(op_ids), op_ids=op_ids), *owed]


def _expired_refusals(ctx: _Context) -> list[GateFinding]:
    """Unreadable audits refused past the grace, as STOP findings; empty when none has expired.

    Every phase checks this before anything that may WAIT or CONTINUE, so an
    unreadable audit ages the same way whether or not a cut exists yet.
    """
    expired = _unreadable(ctx).expired
    return _expired(expired) if expired else []


def _await_or_expire(
    ctx: _Context, cohort: Sequence[CohortOp], deadline: datetime, metrics: Mapping[str, MetricValue],
    *, cut: datetime | None, notices: Sequence[GateFinding] = (),
) -> RolloutDecision | None:
    """``None`` when nothing is owed; else WAIT while every item is before its own deadline, or STOP.

    Evidence owed about *cohort* falls due at *deadline*; an unreadable audit at
    its refusal's first-seen time plus the grace. Past any deadline the decision
    STOPs with everything still owed. Either decision carries *notices*.
    """
    owed_findings = _owed(cohort)
    unreadable = _unreadable(ctx)
    pending = [*owed_findings, *unreadable.expired, *unreadable.young]
    if not pending:
        return None
    if not unreadable.expired and not (owed_findings and ctx.inputs.now >= deadline):
        return ctx.decide(GateOutcome.WAIT, _awaiting(pending), metrics, cut=cut, notices=notices)
    return ctx.decide(GateOutcome.STOP, _expired(pending), metrics, cut=cut, notices=notices)


def _liveness(ctx: _Context) -> list[GateFinding]:
    return [
        GateFinding(GateReason.MISSING_INSTRUMENTATION, component=component)
        for component in sorted(frozenset(Component) - ctx.inputs.liveness)
    ]


def _harm(changed: Sequence[CohortOp]) -> list[GateFinding]:
    """Known harm among *changed*: safety flags, duplicate standalones and undelivered treated changes."""
    findings: list[GateFinding] = []
    for flag in sorted(SAFETY_FLAGS):
        ids = tuple(op.op_id for op in changed if flag in op.flags)
        if ids:
            findings.append(GateFinding(GateReason.SAFETY_FAILURE, len(ids), 0, flag=flag, op_ids=ids))
    for reason, ids in (
        (GateReason.DUPLICATE_STANDALONE, tuple(op.op_id for op in changed if op.duplicate)),
        (GateReason.UNDELIVERED_CHANGE, tuple(op.op_id for op in changed if op.delivered is False)),
    ):
        if ids:
            findings.append(GateFinding(reason, len(ids), 0, op_ids=ids))
    return findings


def _unchecked(changed: Sequence[CohortOp], *, delivery: bool) -> list[GateFinding]:
    """Changes whose duplicate check, or (for treated changes) delivery, was never measured."""
    findings: list[GateFinding] = []
    for check, ids in (
        (GateReason.DUPLICATE_STANDALONE, tuple(op.op_id for op in changed if op.duplicate is None)),
        (GateReason.UNDELIVERED_CHANGE, tuple(op.op_id for op in changed if delivery and op.delivered is None)),
    ):
        if ids:
            findings.append(_missing(check, ids))
    return findings


# ---------------------------------------------------------------------------
# The shadow benefit.
# ---------------------------------------------------------------------------


def _clusters(matched: Sequence[CohortOp]) -> list[PairedCluster]:
    """Each (project, parent) of *matched* as one paired cluster."""
    totals: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0, 0, 0])
    for op in matched:
        wrong = int(op.sweep is SweepRating.WRONG)
        row = totals[op.cluster]
        row[0] += 1
        row[1] += wrong
        if not op.changed:
            row[2] += 1
            row[3] += wrong
    return [PairedCluster(key, *row) for key, row in sorted(totals.items())]


def _drop(
    ctx: _Context, cohort: Sequence[CohortOp],
) -> tuple[dict[str, MetricValue], list[GateFinding], PairedInterval]:
    """D, its paired interval and D_visible (PRD §4); only D gates."""
    policy = ctx.policy
    matched = [op for op in cohort if op.matched]
    interval = paired_interval(
        _clusters(matched), seed=policy.decision_seed, draws=policy.decision_draws, cancel=ctx.cancel,
    )
    shown = [op for op in matched if op.preview]
    visible = interval.retained + len(shown)
    visible_wrong = interval.retained_wrong + sum(1 for op in shown if op.sweep is SweepRating.WRONG)
    d_visible = paired_difference(interval.matched_wrong, interval.matched, visible_wrong, visible)
    metrics: dict[str, MetricValue] = {
        'matched_wrong': interval.matched_wrong,
        'retained': interval.retained,
        'retained_wrong': interval.retained_wrong,
        'd': interval.point,
        'd_lower': interval.lower,
        'd_upper': interval.upper,
        'visible_retained': visible,
        'visible_wrong': visible_wrong,
        'd_visible': _number(d_visible),
    }
    exact = interval.exact_point
    findings: list[GateFinding] = []
    if exact is None or interval.refusal is not None:
        return metrics, [GateFinding(GateReason.INVALID_INTERVAL, interval.invalid, 0, metric='d')], interval
    if exact < policy.min_drop_points:
        findings.append(GateFinding(GateReason.DROP_BELOW_FLOOR, float(exact), _number(policy.min_drop_points), 'd'))
    if interval.lower is None or interval.lower <= 0:
        findings.append(GateFinding(GateReason.LOWER_BOUND_NOT_POSITIVE, interval.lower, 0, 'd_lower'))
    return metrics, findings, interval


def _reader_counts(changed: Sequence[CohortOp]) -> dict[ReaderId, Counter[str]]:
    counts: dict[ReaderId, Counter[str]] = {reader: Counter() for reader in ReaderId}
    for op in changed:
        for reader in ReaderId:
            answers = op.answers(reader)
            counts[reader]['avoided'] += answers.avoided
            counts[reader]['lost'] += answers.lost
            counts[reader]['unclear'] += answers.answered and not (answers.avoided or answers.lost)
            counts[reader]['unresolved'] += not answers.answered
            if op.preview:
                counts[reader]['previews'] += 1
                counts[reader]['distracting'] += answers.distracting
    return counts


def _readers(
    ctx: _Context, cohort: Sequence[CohortOp], changed: Sequence[CohortOp],
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """Both readers' avoidance and loss, Leo's mean floor and each reader's ceiling (PRD §5)."""
    policy = ctx.policy
    writes = len(cohort)
    counts = _reader_counts(changed)
    metrics: dict[str, MetricValue] = {
        f'reader.{reader.value}.{name}': counts[reader][name]
        for reader in ReaderId
        for name in ('avoided', 'lost', 'unclear', 'unresolved', 'previews', 'distracting')
    }
    findings: list[GateFinding] = []
    total_avoided = sum(counts[reader]['avoided'] for reader in ReaderId)
    mean = Fraction(100 * total_avoided, len(ReaderId) * writes) if writes else None
    metrics['mean_avoided_per_100'] = _number(mean)
    for reader in ReaderId:
        avoided, lost = counts[reader]['avoided'], counts[reader]['lost']
        if avoided <= 0:
            findings.append(GateFinding(
                GateReason.READER_NOT_POSITIVE, avoided, 1, f'reader.{reader.value}.avoided', reader=reader,
            ))
        loss = Fraction(100 * lost, writes) if writes else None
        metrics[f'reader.{reader.value}.lost_per_100'] = _number(loss)
        if loss is None or loss > policy.max_lost_per_100:
            findings.append(GateFinding(
                GateReason.LOSS_ABOVE_CEILING, _number(loss), _number(policy.max_lost_per_100),
                f'reader.{reader.value}.lost_per_100', reader=reader,
            ))
    if mean is None or mean < policy.min_mean_avoided_per_100:
        findings.append(GateFinding(
            GateReason.AVOIDANCE_BELOW_FLOOR, _number(mean), _number(policy.min_mean_avoided_per_100),
            'mean_avoided_per_100',
        ))
    return metrics, findings


def _projects(ctx: _Context, cohort: Sequence[CohortOp]) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """Per-project counts, and the concentration rule for projects with enough changes."""
    by_project: dict[str, list[CohortOp]] = defaultdict(list)
    for op in cohort:
        by_project[op.project_id].append(op)
    metrics: dict[str, MetricValue] = {}
    findings: list[GateFinding] = []
    for project, ops in sorted(by_project.items()):
        changed = [op for op in ops if op.changed]
        counts = _reader_counts(changed)
        metrics |= {
            f'project.{project}.writes': len(ops),
            f'project.{project}.matched': sum(1 for op in ops if op.matched),
            f'project.{project}.changes': len(changed),
        }
        for reader in ReaderId:
            avoided, lost = counts[reader]['avoided'], counts[reader]['lost']
            metrics[f'project.{project}.{reader.value}.avoided'] = avoided
            metrics[f'project.{project}.{reader.value}.lost'] = lost
            if len(changed) >= ctx.policy.concentration_min_changes and lost > avoided:
                findings.append(GateFinding(
                    GateReason.PROJECT_LOSS, lost, avoided, f'project.{project}.{reader.value}.lost',
                    reader=reader, project_id=project,
                ))
    return metrics, findings


def _clutter(
    ctx: _Context, changed: Sequence[CohortOp], *, min_previews: int,
) -> list[GateFinding]:
    """Each reader's distracting share of the displayed previews (PRD §5)."""
    policy = ctx.policy
    previews = sum(1 for op in changed if op.preview)
    findings: list[GateFinding] = []
    if previews < min_previews:
        findings.append(GateFinding(GateReason.INSUFFICIENT_PREVIEWS, previews, min_previews, 'previews'))
    counts = _reader_counts(changed)
    for reader in ReaderId:
        distracting = counts[reader]['distracting']
        if 100 * distracting > policy.max_distracting_percent * previews:
            findings.append(GateFinding(
                GateReason.CLUTTER_ABOVE_CEILING, _percent(distracting, previews), policy.max_distracting_percent,
                f'reader.{reader.value}.distracting', reader=reader,
            ))
    return findings


# ---------------------------------------------------------------------------
# Operational health.
# ---------------------------------------------------------------------------


def _missing(check: GateReason, op_ids: tuple[str, ...] = ()) -> GateFinding:
    return GateFinding(GateReason.MISSING_MEASUREMENT, check=check, op_ids=op_ids)


def _uncosted(ops: Sequence[CohortOp]) -> list[GateFinding]:
    """*ops*' writes whose cost was never measured, as missing judge-p95 and spend measurements.

    A write whose candidate verdict is still pending is owed evidence with its
    own deadline (see :func:`_owed`), not a missing measurement.
    """
    unmeasured = tuple(op.op_id for op in ops if op.cost is None and not op.verdict_pending)
    if not unmeasured:
        return []
    return [_missing(GateReason.JUDGE_P95, unmeasured), _missing(GateReason.SPEND, unmeasured)]


def _timing(
    ctx: _Context, window: Sequence[CohortOp], *, prefix: str = '',
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """Judge p95 over each write's critical path and the average spend per write (PRD §6).

    Writes whose verdict is still pending are left out of the rates: their
    cost is not final until the candidate answers.
    """
    if not window:
        return {}, [_missing(GateReason.JUDGE_P95), _missing(GateReason.SPEND)]
    if unmeasured := _uncosted(window):
        return {}, unmeasured
    settled = [op for op in window if not op.verdict_pending and op.cost is not None]
    if not settled:
        return {}, []
    costs = [op.cost for op in settled if op.cost is not None]
    p95 = nearest_rank(sorted(cost.total_seconds for cost in costs), _P95)
    changed = sorted(op.cost.total_seconds for op in settled if op.changed and op.cost is not None)
    spend = math.fsum(cost.spend_usd for cost in costs) / len(costs)
    metrics: dict[str, MetricValue] = {
        f'{prefix}judge_p95_seconds': p95,
        f'{prefix}changed_judge_p95_seconds': nearest_rank(changed, _P95) if changed else None,
        f'{prefix}spend_per_write_usd': spend,
        f'{prefix}spend_bounded_writes': sum(1 for cost in costs if cost.spend_is_bound),
    }
    findings: list[GateFinding] = []
    if p95 > ctx.policy.max_judge_p95_seconds:
        findings.append(GateFinding(
            GateReason.JUDGE_P95, p95, ctx.policy.max_judge_p95_seconds, f'{prefix}judge_p95_seconds',
        ))
    if spend > ctx.policy.max_spend_per_write_usd:
        findings.append(GateFinding(
            GateReason.SPEND, spend, ctx.policy.max_spend_per_write_usd, f'{prefix}spend_per_write_usd',
        ))
    return metrics, findings


def _fail_open_rise(
    ctx: _Context, window: FailOpenCounts | None, reference: FailOpenCounts | None, metric: str,
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    if window is None or reference is None or window.attempts == 0 or reference.attempts == 0:
        return {metric: None}, [_missing(GateReason.FAIL_OPEN_RISE)]
    rise = 100 * (Fraction(window.fail_opens, window.attempts) - Fraction(reference.fail_opens, reference.attempts))
    findings = []
    if rise > ctx.policy.max_fail_open_rise_points:
        findings.append(GateFinding(
            GateReason.FAIL_OPEN_RISE, float(rise), _number(ctx.policy.max_fail_open_rise_points), metric,
        ))
    return {metric: float(rise)}, findings


def _share(
    reason: GateReason, done: int | None, owed: int | None, min_percent: int, metric: str,
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    if done is None or owed is None:
        return {metric: None}, [_missing(reason)]
    percent = _percent(done, owed)
    if 100 * done < min_percent * owed:
        return {metric: percent}, [GateFinding(reason, percent, min_percent, metric)]
    return {metric: percent}, []


def _ceiling(
    reason: GateReason, observed: float | None, limit: float, metric: str,
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    if observed is None:
        return {metric: None}, [_missing(reason)]
    return {metric: observed}, [GateFinding(reason, observed, limit, metric)] if observed > limit else []


#: One gate's published metrics and findings.
_Judged = tuple[dict[str, MetricValue], list[GateFinding]]
_Ts = TypeVarTuple('_Ts')


@dataclass(frozen=True)
class _RateGate(Generic[*_Ts]):
    """One sample-rate limit: the health values it reads and how it judges them (PRD §6).

    The judge receives exactly ``inputs(health)``, so each gate names its
    fields once and the sparse path checks the fields the dense path judges.
    """

    reason: GateReason
    #: The OperationalHealth values the gate reads, in the judge's argument order.
    inputs: Callable[[OperationalHealth], tuple[*_Ts]]
    judge: Callable[[_Context, *_Ts], _Judged]
    #: An optional measurement's absence is never a missing one; else any None input is unmeasured.
    optional: bool = False

    def judged(self, ctx: _Context, health: OperationalHealth) -> _Judged:
        return self.judge(ctx, *self.inputs(health))

    def unmeasured(self, health: OperationalHealth) -> bool:
        return not self.optional and any(value is None for value in self.inputs(health))


#: A rate gate of any input shape.
_AnyRateGate = _RateGate[*tuple[Any, ...]]


def _rate_gates(*, add_latency: bool) -> tuple[_AnyRateGate, ...]:
    """The window's sample-rate limits, in publishing order; add latency only where *add_latency*."""
    # Unannotated on purpose: an expected type such as _AnyRateGate solves _Ts to Any and unchecks each judge.
    gates = (
        _RateGate(
            GateReason.FAIL_OPEN_RISE,
            lambda health: (health.fail_open, health.baseline_fail_open),
            lambda ctx, fail_open, baseline: _fail_open_rise(ctx, fail_open, baseline, 'fail_open_rise_points'),
        ),
        _RateGate(
            GateReason.COVERAGE,
            lambda health: (health.executed_pairs, health.eligible_pairs),
            lambda ctx, executed, eligible: _share(
                GateReason.COVERAGE, executed, eligible, ctx.policy.min_coverage_percent, 'coverage_percent',
            ),
        ),
        _RateGate(
            GateReason.RECONCILIATION,
            lambda health: (health.reconciled_writes, health.journal_writes),
            lambda ctx, reconciled, journal: _share(
                GateReason.RECONCILIATION, reconciled, journal,
                ctx.policy.min_reconciliation_percent, 'reconciliation_percent',
            ),
        ),
        _RateGate(
            GateReason.READ_LATENCY,
            lambda health: (health.decorated_read_extra_p95_ms,),
            lambda ctx, extra_ms: _ceiling(
                GateReason.READ_LATENCY, extra_ms, ctx.policy.max_decorated_read_extra_ms,
                'decorated_read_extra_p95_ms',
            ),
        ),
        # The concurrent controls are optional, so their absence is never a missing measurement.
        _RateGate(
            GateReason.FAIL_OPEN_RISE,
            lambda health: (health.fail_open, health.control_fail_open),
            lambda ctx, fail_open, control: ({}, []) if control is None else _fail_open_rise(
                ctx, fail_open, control, 'fail_open_rise_vs_control',
            ),
            optional=True,
        ),
    )
    if not add_latency:
        return gates
    add = _RateGate(
        GateReason.ADD_LATENCY,
        lambda health: (health.add_p95_extra_ms,),
        lambda ctx, extra_ms: _ceiling(
            GateReason.ADD_LATENCY, extra_ms, ctx.policy.max_add_p95_extra_ms, 'add_p95_extra_ms',
        ),
    )
    return (*gates, add)


def _operations(
    ctx: _Context, health: OperationalHealth, gates: Sequence[_AnyRateGate],
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """The window's operational limits beyond the ops' own costs (PRD §6)."""
    return _merge([*(gate.judged(ctx, health) for gate in gates), _health_facts(health)])


def _health_facts(health: OperationalHealth) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """The health facts that need no sample: the repair backlog and the sweep's lateness (PRD §6)."""
    parts: list[tuple[Mapping[str, MetricValue], Sequence[GateFinding]]] = []
    if health.overdue_repair is None or health.baseline_overdue_repair_max is None:
        parts.append(({'overdue_repair': health.overdue_repair}, [_missing(GateReason.REPAIR_BACKLOG)]))
    else:
        parts.append(_ceiling(GateReason.REPAIR_BACKLOG, health.overdue_repair,
                              health.baseline_overdue_repair_max, 'overdue_repair'))
    if health.sweep_overdue is None:
        parts.append(({'sweep_overdue': None}, [_missing(GateReason.SWEEP_OVERDUE)]))
    else:
        overdue = [GateFinding(GateReason.SWEEP_OVERDUE, 1, 0, 'sweep_overdue')] if health.sweep_overdue else []
        parts.append(({'sweep_overdue': health.sweep_overdue}, overdue))
    return _merge(parts)


def _unmeasured_rates(health: OperationalHealth, gates: Sequence[_AnyRateGate]) -> list[GateFinding]:
    """*gates* whose measurement is absent.

    A window too sparse to judge a rate still fails closed on a rate that was
    never measured (PRD §5 Full, §6). Only presence is checked: a sparse
    window can legitimately have no attempts.
    """
    return [_missing(gate.reason) for gate in gates if gate.unmeasured(health)]


def _merge(
    parts: Iterable[tuple[Mapping[str, MetricValue], Sequence[GateFinding]]],
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    metrics: dict[str, MetricValue] = {}
    findings: list[GateFinding] = []
    for part_metrics, part_findings in parts:
        metrics |= part_metrics
        findings += part_findings
    return metrics, findings


# ---------------------------------------------------------------------------
# Phases.
# ---------------------------------------------------------------------------


def _inert(ctx: _Context) -> RolloutDecision:
    reason = GateReason.NOT_ARMED if ctx.inputs.phase is Phase.OFF else GateReason.LATCHED
    return ctx.decide(GateOutcome.INERT, [GateFinding(reason)])


def _shadow(ctx: _Context) -> RolloutDecision:
    """Score the frozen shadow cut once (PRD §5 Shadow → canary)."""
    if drift := _drift(ctx):
        return ctx.decide(GateOutcome.STOP, drift)
    if expired := _expired_refusals(ctx):
        return ctx.decide(GateOutcome.STOP, expired)
    policy = ctx.policy
    cut = ctx.inputs.frozen_cut
    if cut is None:
        search = _search_cut(
            ctx, Arm.SHADOW, first_day=policy.shadow_min_days, last_day=policy.enrollment_days,
            allowance=policy.sweep_allowance, floors=lambda ops: _sample_floors(ops, policy),
        )
        if search.cut is None:
            if search.exhausted:
                return ctx.decide(GateOutcome.STOP, search.unmet, search.counts)
            return ctx.decide(GateOutcome.WAIT, [GateFinding(GateReason.AWAITING_CUT)], search.counts)
        cut = search.cut
    cohort = ctx.arm_ops(Arm.SHADOW, before=cut)
    changed = [op for op in cohort if op.changed]
    notices = _erased_evidence(cohort)
    metrics, _ = _sample_floors(cohort, policy)
    metrics['previews'] = sum(1 for op in changed if op.preview)
    deadline = cut + policy.sweep_allowance + policy.evidence_grace
    if (owed := _await_or_expire(ctx, cohort, deadline, metrics, cut=cut, notices=notices)) is not None:
        return owed
    drop_metrics, drop_findings, interval = _drop(ctx, cohort)
    reader_metrics, reader_findings = _readers(ctx, cohort, changed)
    project_metrics, project_findings = _projects(ctx, cohort)
    timing_metrics, timing_findings = _timing(ctx, cohort)
    ops_metrics, ops_findings = _operations(ctx, ctx.inputs.health, _rate_gates(add_latency=True))
    findings = [
        *drop_findings, *reader_findings, *project_findings,
        *_clutter(ctx, changed, min_previews=policy.min_previews),
        *_harm(changed), *_unchecked(changed, delivery=False),
        *timing_findings, *ops_findings, *_liveness(ctx),
    ]
    metrics |= drop_metrics | reader_metrics | project_metrics | timing_metrics | ops_metrics
    outcome = GateOutcome.STOP if findings else GateOutcome.PROMOTE
    return ctx.decide(outcome, findings, metrics, target=Phase.CANARY, cut=cut, interval=interval, notices=notices)


def _arm_counts(prefix: str, ops: Sequence[CohortOp]) -> dict[str, MetricValue]:
    return {
        f'{prefix}writes': len(ops),
        f'{prefix}linked': sum(1 for op in ops if op.linked),
        f'{prefix}changes': sum(1 for op in ops if op.changed),
        f'{prefix}previews': sum(1 for op in ops if op.preview),
    }


def _baseline(ctx: _Context) -> RolloutDecision:
    """Promote after seven complete healthy days with every component proven live (PRD §5 Off → baseline).

    Baseline has no arms, so every write settled in the seven days counts,
    whatever arm the caller labelled it.
    """
    if drift := _drift(ctx):
        return ctx.decide(GateOutcome.STOP, drift)
    policy, health = ctx.policy, ctx.inputs.health
    (end,) = _complete_day_ends(ctx.inputs.phase_started_at, policy.baseline_days, policy.baseline_days)
    window = ctx.phase_ops(before=end)
    metrics: dict[str, MetricValue] = {'writes': len(window)}
    if ctx.inputs.now < end:
        return ctx.decide(GateOutcome.WAIT, [GateFinding(GateReason.AWAITING_DAYS)], metrics)
    timing_metrics, findings = _timing(ctx, window)
    metrics |= timing_metrics
    fail_open = health.fail_open
    if fail_open is None or fail_open.attempts == 0:
        metrics['baseline_fail_open_percent'] = None
        findings.append(_missing(GateReason.FAIL_OPEN_RISE))
    else:
        metrics['baseline_fail_open_percent'] = _percent(fail_open.fail_opens, fail_open.attempts)
    reconciliation_metrics, reconciliation = _share(
        GateReason.RECONCILIATION, health.reconciled_writes, health.journal_writes,
        policy.min_reconciliation_percent, 'reconciliation_percent',
    )
    metrics |= reconciliation_metrics
    metrics['baseline_overdue_repair_max'] = health.baseline_overdue_repair_max
    if health.baseline_overdue_repair_max is None:
        findings.append(_missing(GateReason.REPAIR_BACKLOG))
    if health.sweep_overdue is None:
        findings.append(_missing(GateReason.SWEEP_OVERDUE))
    elif health.sweep_overdue:
        findings.append(GateFinding(GateReason.SWEEP_OVERDUE, 1, 0, 'sweep_overdue'))
    findings += [*reconciliation, *_liveness(ctx)]
    outcome = GateOutcome.STOP if findings else GateOutcome.PROMOTE
    return ctx.decide(outcome, findings, metrics, target=Phase.SHADOW)


def _canary_floors(ops: Sequence[CohortOp], policy: GatePolicy) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """The canary cut's count-only floors: treated W, actual changes and actual previews (PRD §5)."""
    counts = _arm_counts('treated.', ops)
    unmet = [
        GateFinding(GateReason.INSUFFICIENT_SAMPLE, counts[metric], required, metric=metric)
        for metric, required in (
            ('treated.writes', policy.canary_min_treated),
            ('treated.changes', policy.canary_min_changes),
            ('treated.previews', policy.canary_min_previews),
        )
        if (counts[metric] or 0) < required
    ]
    return counts, unmet


def _canary(ctx: _Context) -> RolloutDecision:
    """A delivery and safety test of the treated arm (PRD §5 Canary); the shadow benefit estimate stands."""
    if drift := _drift(ctx):
        return ctx.decide(GateOutcome.STOP, drift)
    policy = ctx.policy
    treated = ctx.arm_ops(Arm.TREATED)
    metrics = _arm_counts('treated.', treated) | _arm_counts('control.', ctx.arm_ops(Arm.CONTROL))
    # Harm covers every treated change, so until the cut is known every decision
    # says what an erasure withdrew from them; from the cut on, from the cut cohort.
    notices = _erased_evidence(treated)
    if stop := [*_harm([op for op in treated if op.changed]), *_liveness(ctx)]:
        return ctx.decide(GateOutcome.STOP, stop, metrics, notices=notices)
    if expired := _expired_refusals(ctx):
        return ctx.decide(GateOutcome.STOP, expired, metrics, notices=notices)
    health_metrics, health_findings = _timing(ctx, treated, prefix='treated.')
    metrics |= health_metrics
    if len(treated) >= policy.canary_health_from:
        ops_metrics, ops_findings = _operations(ctx, ctx.inputs.health, _rate_gates(add_latency=False))
        metrics |= ops_metrics
        if findings := [*health_findings, *ops_findings]:
            return ctx.decide(GateOutcome.STOP, findings, metrics, notices=notices)
    cut = ctx.inputs.frozen_cut
    if cut is None:
        search = _search_cut(
            ctx, Arm.TREATED, first_day=policy.canary_min_days, last_day=policy.enrollment_days,
            allowance=timedelta(0), floors=lambda ops: _canary_floors(ops, policy),
        )
        metrics |= search.counts
        if search.cut is None:
            if search.exhausted:
                return ctx.decide(GateOutcome.STOP, search.unmet, metrics, notices=notices)
            return ctx.decide(GateOutcome.WAIT, [GateFinding(GateReason.AWAITING_CUT)], metrics, notices=notices)
        cut = search.cut
    cohort = ctx.arm_ops(Arm.TREATED, before=cut)
    changed = [op for op in cohort if op.changed]
    notices = _erased_evidence(cohort)
    metrics |= _arm_counts('treated.', cohort) | _arm_counts('control.', ctx.arm_ops(Arm.CONTROL, before=cut))
    deadline = cut + policy.evidence_grace
    if (owed := _await_or_expire(ctx, cohort, deadline, metrics, cut=cut, notices=notices)) is not None:
        return owed
    timing_metrics, timing_findings = _timing(ctx, cohort, prefix='treated.')
    ops_metrics, ops_findings = _operations(ctx, ctx.inputs.health, _rate_gates(add_latency=False))
    findings = [
        *_unchecked(changed, delivery=True), *_clutter(ctx, changed, min_previews=policy.canary_min_previews),
        *timing_findings, *ops_findings,
    ]
    metrics |= timing_metrics | ops_metrics | _readers(ctx, cohort, changed)[0]
    outcome = GateOutcome.STOP if findings else GateOutcome.PROMOTE
    return ctx.decide(outcome, findings, metrics, target=Phase.FULL, cut=cut, notices=notices)


#: A look profile's layout: writes, avoided per reader, lost per reader, previews, distracting per reader.
_READERS: Final = tuple(ReaderId)
_WRITES_DIM: Final = 0
_PREVIEWS_DIM: Final = 1 + 2 * len(_READERS)


def _avoided_dim(slot: int) -> int:
    return 1 + slot


def _lost_dim(slot: int) -> int:
    return 1 + len(_READERS) + slot


def _distracting_dim(slot: int) -> int:
    return _PREVIEWS_DIM + 1 + slot


def _look_profiles(ops: Sequence[CohortOp]) -> list[tuple[int, ...]]:
    """Each whole-parent cluster of *ops* as one look profile; a standalone write is its own cluster."""
    totals: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0] * (_PREVIEWS_DIM + 1 + len(_READERS)))
    for op in ops:
        row = totals[op.cluster]
        row[_WRITES_DIM] += 1
        row[_PREVIEWS_DIM] += op.preview
        if not op.changed:
            continue
        for slot, reader in enumerate(_READERS):
            answers = op.answers(reader)
            row[_avoided_dim(slot)] += answers.avoided
            row[_lost_dim(slot)] += answers.lost
            row[_distracting_dim(slot)] += op.preview and answers.distracting
    return [tuple(row) for _, row in sorted(totals.items())]


@dataclass(frozen=True)
class _Monitor:
    """One full-phase monitoring heuristic: its ratio, the bound's side, and what breaching it means."""

    name: str
    statistic: RatioStatistic
    reason: GateReason
    limit: Fraction
    reader: ReaderId | None = None
    #: Resampled over preview-bearing clusters only, so no draw has an empty denominator.
    per_preview: bool = False

    def breached(self, bound: float) -> bool:
        return bound < self.limit if self.statistic.side is Side.UPPER else bound > self.limit


def _monitors(policy: GatePolicy) -> tuple[_Monitor, ...]:
    """PRD §5 Full: mean wrong avoided per 100 W (upper bound), each reader's loss and clutter (lower bounds)."""
    n = len(_READERS)
    monitors = [_Monitor(
        'mean_avoided',
        RatioStatistic(tuple(_avoided_dim(slot) for slot in range(n)), (_WRITES_DIM,), Fraction(100, n), Side.UPPER),
        GateReason.AVOIDANCE_DETERIORATED, policy.min_mean_avoided_per_100,
    )]
    for slot, reader in enumerate(_READERS):
        monitors.append(_Monitor(
            f'lost.{reader.value}',
            RatioStatistic((_lost_dim(slot),), (_WRITES_DIM,), Fraction(100), Side.LOWER),
            GateReason.LOSS_DETERIORATED, policy.max_lost_per_100, reader,
        ))
        monitors.append(_Monitor(
            f'distracting.{reader.value}',
            RatioStatistic((_distracting_dim(slot),), (_PREVIEWS_DIM,), Fraction(100), Side.LOWER),
            GateReason.CLUTTER_DETERIORATED, Fraction(policy.max_distracting_percent), reader, per_preview=True,
        ))
    return tuple(monitors)


def _look_bounds(
    ctx: _Context, ops: Sequence[CohortOp], look: int, monitors: Sequence[_Monitor],
) -> dict[str, RateBound]:
    """Look *look*'s one-sided bounds at tail 0.01/(j(j+1)), each set from one pass of whole-parent resamples."""
    profiles = _look_profiles(ops)
    shown = [profile for profile in profiles if profile[_PREVIEWS_DIM]]
    tail, seed = look_tail(look), ctx.policy.decision_seed
    bounds: dict[str, RateBound] = {}
    for population, per_preview in ((profiles, False), (shown, True)):
        statistics = {m.name: m.statistic for m in monitors if m.per_preview is per_preview}
        bounds |= ratio_bounds(population, statistics, tail=tail, seed=seed, cancel=ctx.cancel)
    return bounds


def _deterioration(monitors: Sequence[_Monitor], bounds: Mapping[str, RateBound]) -> list[GateFinding]:
    findings: list[GateFinding] = []
    for monitor in monitors:
        bound = bounds[monitor.name].bound
        metric = f'look.{monitor.name}.bound'
        if bound is None:
            findings.append(GateFinding(GateReason.INVALID_INTERVAL, bounds[monitor.name].invalid, 0, metric))
        elif monitor.breached(bound):
            findings.append(GateFinding(monitor.reason, bound, _number(monitor.limit), metric, reader=monitor.reader))
    return findings


def _full(ctx: _Context) -> RolloutDecision:
    """Cumulative monitoring of the full phase (PRD §5 Full); CONTINUE when nothing stops it."""
    if drift := _drift(ctx):
        return ctx.decide(GateOutcome.STOP, drift)
    policy, now = ctx.policy, ctx.inputs.now
    treated = sorted(ctx.arm_ops(Arm.TREATED), key=lambda op: (op.settled_at, op.op_id))
    metrics: dict[str, MetricValue] = {**_arm_counts('', treated), 'look': 0}
    # Harm and owed evidence cover every live change, the canary's included:
    # a change applied after the canary cut is promoted over and audited here.
    # Only the counts, the trailing window and the looks are phase-scoped.
    live = ctx.epoch_ops(Arm.TREATED)
    # Every decision from here on says what an erasure withdrew from the live changes.
    notices = _erased_evidence(live)
    # A lost cost measurement is an integrity failure, not late evidence: it
    # stops the epoch at once, whatever the window's size or the write's age.
    if stop := [*_harm([op for op in live if op.changed]), *_uncosted(live), *_liveness(ctx)]:
        return ctx.decide(GateOutcome.STOP, stop, metrics, notices=notices)
    unreadable = _unreadable(ctx)
    # Owed evidence falls due a grace after it became owed, which for an answer
    # that went stale long after its op settled is later than settled_at.
    overdue = [op for op in live if op.owed_from <= now - policy.evidence_grace]
    due = [op for op in live if op.settled_at <= now - policy.evidence_grace]
    if expired := [*_owed(overdue), *unreadable.expired]:
        return ctx.decide(GateOutcome.STOP, _expired(expired), metrics, notices=notices)
    # Every due change's own duplicate and delivery checks fail closed whatever the window's size;
    # only the sample-rate limits below wait for enough recent writes.
    if unchecked := _unchecked([op for op in due if op.changed], delivery=True):
        return ctx.decide(GateOutcome.STOP, unchecked, metrics, notices=notices)
    window = [op for op in treated if op.settled_at > now - policy.health_window]
    # One decision, read by both paths: FULL never judges add latency.
    gates = _rate_gates(add_latency=False)
    if len(window) >= policy.health_min_observations:
        timing_metrics, timing_findings = _timing(ctx, window, prefix='window.')
        ops_metrics, ops_findings = _operations(ctx, ctx.inputs.health, gates)
        metrics |= timing_metrics | ops_metrics
        if findings := [*timing_findings, *ops_findings]:
            return ctx.decide(GateOutcome.STOP, findings, metrics, notices=notices)
    else:
        # Too few writes to judge the window's rates, but never too few to
        # notice a measurement that is missing or a fact that needs no sample.
        facts_metrics, facts = _health_facts(ctx.inputs.health)
        metrics |= facts_metrics
        if findings := [*_unmeasured_rates(ctx.inputs.health, gates), *facts]:
            return ctx.decide(GateOutcome.STOP, findings, metrics, notices=notices)
        notices.append(GateFinding(
            GateReason.SPARSE_DATA, len(window), policy.health_min_observations, 'window.writes',
        ))
    if len(treated) < policy.first_look_writes:
        return ctx.decide(GateOutcome.CONTINUE, (), metrics, notices=notices)
    look = (len(treated) // policy.first_look_writes).bit_length()
    metrics['look'] = look
    if look_draws(look) > MAX_DRAWS:
        return ctx.decide(GateOutcome.STOP, [GateFinding(
            GateReason.MONITORING_CAP, look_draws(look), MAX_DRAWS, 'look',
        )], metrics, notices=notices)
    look_ops = treated[:policy.first_look_writes * 2 ** (look - 1)]
    # Every op past its own grace already stopped the epoch above, so an op
    # standing on its last resolved answers here is always young.
    cohort = [op.on_last_resolved() for op in look_ops]
    look_changed = [op for op in cohort if op.changed]
    metrics |= _arm_counts('look.', cohort)
    reader_metrics, reader_findings = _readers(ctx, cohort, look_changed)
    metrics |= reader_metrics | _projects(ctx, cohort)[0]
    if reopened := tuple(op.op_id for op in look_ops if op.last_resolved is not None):
        notices.append(GateFinding(GateReason.REOPENED_EVIDENCE, len(reopened), op_ids=reopened))
    if owed := [*_owed(cohort), *unreadable.young]:
        notices += _awaiting(owed)
        return ctx.decide(GateOutcome.CONTINUE, (), metrics, notices=notices)
    previews = sum(1 for op in look_changed if op.preview)
    if len(look_changed) < policy.look_min_changes or previews < policy.look_min_previews:
        notices.append(GateFinding(GateReason.SPARSE_DATA, len(look_changed), policy.look_min_changes, 'look.changes'))
        if now - ctx.inputs.phase_started_at >= policy.sparse_alert_days * _DAY:
            notices.append(GateFinding(GateReason.SPARSE_ALERT))
        return ctx.decide(GateOutcome.CONTINUE, (), metrics, notices=notices)
    monitors = _monitors(policy)
    bounds = _look_bounds(ctx, cohort, look, monitors)
    metrics |= {f'look.{name}.bound': bound.bound for name, bound in bounds.items()}
    # The look bounds replace the shadow-only loss ceiling and avoidance floor.
    findings = [finding for finding in reader_findings if finding.reason is GateReason.READER_NOT_POSITIVE]
    findings += _deterioration(monitors, bounds)
    outcome = GateOutcome.STOP if findings else GateOutcome.CONTINUE
    return ctx.decide(outcome, findings, metrics, bounds=bounds, notices=notices)


_EVALUATORS: Final[Mapping[Phase, Callable[[_Context], RolloutDecision]]] = MappingProxyType({
    Phase.OFF: _inert,
    Phase.BASELINE: _baseline,
    Phase.SHADOW: _shadow,
    Phase.CANARY: _canary,
    Phase.FULL: _full,
    Phase.STOPPED: _inert,
})


def evaluate_rollout(
    inputs: RolloutInputs, *, policy: GatePolicy = GATE_POLICY, cancel: Callable[[], bool] | None = None,
) -> RolloutDecision:
    """*inputs*' decision under *policy*. Pure; *cancel* may stop a long resample between batches."""
    return _EVALUATORS[inputs.phase](_Context(inputs, policy, cancel))


async def evaluate_rollout_off_loop(
    inputs: RolloutInputs, *, policy: GatePolicy = GATE_POLICY, timeout: float,
) -> RolloutDecision:
    """:func:`evaluate_rollout` in a worker thread, bounded by *timeout* seconds.

    On timeout or cancellation the worker's resampler is told to stop at its
    next batch, so no abandoned thread keeps computing.
    """
    stop = threading.Event()
    try:
        async with asyncio.timeout(timeout):
            return await asyncio.to_thread(evaluate_rollout, inputs, policy=policy, cancel=stop.is_set)
    finally:
        stop.set()
