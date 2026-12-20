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
* SHADOW freezes the first complete UTC day d in [14, 28] whose counts alone
  meet the floors, once the 48 h sweep allowance after it has passed. A cut
  the caller persisted is never re-selected. The frozen cohort is scored
  once, after its evidence is complete or the 72 h grace has run out.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from fractions import Fraction
from types import MappingProxyType
from typing import Any, Final

from fused_memory.maintenance.triage_audit import AuditRefusal, OpFlag
from fused_memory.maintenance.triage_cohort import (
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
    PairedCluster,
    PairedInterval,
    RateBound,
    nearest_rank,
    paired_difference,
    paired_interval,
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
]

#: Bump whenever a threshold, a definition or the evaluation's order changes.
GATE_POLICY_VERSION: Final = 1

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
    DRIFT = 'drift'
    MISSING_READER = 'missing_reader'
    UNRESOLVED_EVIDENCE = 'unresolved_evidence'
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


#: Refusals that mean the evidence was produced under other rules: a fresh shadow is required (PRD §5).
DRIFT_REFUSALS: Final = frozenset({
    AuditRefusal.DRIFT_POLICY, AuditRefusal.DRIFT_ADJUDICATOR, AuditRefusal.DRIFT_QUESTIONS,
    AuditRefusal.RENDERER_DRIFT,
})
#: Op facts that block a change outright (PRD §4).
SAFETY_FLAGS: Final = frozenset({
    OpFlag.CORRECTS, OpFlag.CONFLICT, OpFlag.MISSING_SPAN, OpFlag.MISSING_DETAIL, OpFlag.HIDDEN_DISPUTE,
})
#: Op facts that say evidence is still owed.
PENDING_FLAGS: Final = frozenset({OpFlag.UNRESOLVED, OpFlag.OVERDUE})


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

    def arm_ops(self, arm: Arm, *, before: datetime | None = None) -> list[CohortOp]:
        """The ops of *arm* settled since the phase started, and before *before* when given."""
        start = self.inputs.phase_started_at
        return [
            op for op in self.inputs.ops
            if op.arm is arm and op.settled_at >= start and (before is None or op.settled_at < before)
        ]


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
        for refusal in sorted(ctx.inputs.audit_refusals & DRIFT_REFUSALS)
    ]


def _pending_evidence(ctx: _Context, changed: Sequence[CohortOp]) -> list[GateFinding]:
    """What is still owed about *changed*: reader answers, unresolved audits, an unreadable audit."""
    missing: dict[ReaderId, list[str]] = defaultdict(list)
    flagged: dict[OpFlag, list[str]] = defaultdict(list)
    for op in changed:
        for reader in ReaderId:
            answers = op.answers(reader)
            if answers.membership is None or (op.preview and answers.clutter is None):
                missing[reader].append(op.op_id)
        for flag in sorted(op.flags & PENDING_FLAGS):
            flagged[flag].append(op.op_id)
    findings = [
        GateFinding(GateReason.MISSING_READER, observed=len(ids), required=0, reader=reader, op_ids=tuple(ids))
        for reader, ids in sorted(missing.items())
    ]
    findings += [
        GateFinding(GateReason.UNRESOLVED_EVIDENCE, observed=len(ids), required=0, flag=flag, op_ids=tuple(ids))
        for flag, ids in sorted(flagged.items())
    ]
    findings += [
        GateFinding(GateReason.AUDIT_UNAVAILABLE, refusal=refusal)
        for refusal in sorted(ctx.inputs.audit_refusals - DRIFT_REFUSALS)
    ]
    return findings


def _await_or_expire(
    ctx: _Context, pending: Sequence[GateFinding], deadline: datetime, metrics: Mapping[str, MetricValue],
    *, cut: datetime | None,
) -> RolloutDecision:
    """WAIT while *deadline* has not passed, else STOP with what is still owed."""
    owed = tuple(sorted({op_id for finding in pending for op_id in finding.op_ids}))
    if ctx.inputs.now < deadline:
        return ctx.decide(
            GateOutcome.WAIT, [GateFinding(GateReason.AWAITING_EVIDENCE, observed=len(owed), op_ids=owed)],
            metrics, cut=cut,
        )
    expired = GateFinding(GateReason.EVIDENCE_EXPIRED, observed=len(owed), op_ids=owed)
    return ctx.decide(GateOutcome.STOP, [expired, *pending], metrics, cut=cut)


def _liveness(ctx: _Context) -> list[GateFinding]:
    return [
        GateFinding(GateReason.MISSING_INSTRUMENTATION, component=component)
        for component in sorted(frozenset(Component) - ctx.inputs.liveness)
    ]


def _safety(changed: Sequence[CohortOp]) -> list[GateFinding]:
    """Safety flags and duplicate standalones among *changed*; an unchecked duplicate is missing evidence."""
    findings: list[GateFinding] = []
    for flag in sorted(SAFETY_FLAGS):
        ids = tuple(op.op_id for op in changed if flag in op.flags)
        if ids:
            findings.append(GateFinding(GateReason.SAFETY_FAILURE, len(ids), 0, flag=flag, op_ids=ids))
    duplicates = tuple(op.op_id for op in changed if op.duplicate)
    if duplicates:
        findings.append(GateFinding(GateReason.DUPLICATE_STANDALONE, len(duplicates), 0, op_ids=duplicates))
    unchecked = tuple(op.op_id for op in changed if op.duplicate is None)
    if unchecked:
        findings.append(GateFinding(
            GateReason.MISSING_MEASUREMENT, check=GateReason.DUPLICATE_STANDALONE, op_ids=unchecked,
        ))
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


def _timing(
    ctx: _Context, window: Sequence[CohortOp],
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """Judge p95 over each write's critical path and the average spend per write (PRD §6)."""
    unmeasured = tuple(op.op_id for op in window if op.cost is None)
    if unmeasured or not window:
        return {}, [_missing(GateReason.JUDGE_P95, unmeasured), _missing(GateReason.SPEND, unmeasured)]
    costs = [op.cost for op in window if op.cost is not None]
    p95 = nearest_rank(sorted(cost.total_seconds for cost in costs), _P95)
    changed = sorted(op.cost.total_seconds for op in window if op.changed and op.cost is not None)
    spend = math.fsum(cost.spend_usd for cost in costs) / len(costs)
    metrics: dict[str, MetricValue] = {
        'judge_p95_seconds': p95,
        'changed_judge_p95_seconds': nearest_rank(changed, _P95) if changed else None,
        'spend_per_write_usd': spend,
        'spend_bounded_writes': sum(1 for cost in costs if cost.spend_is_bound),
    }
    findings: list[GateFinding] = []
    if p95 > ctx.policy.max_judge_p95_seconds:
        findings.append(GateFinding(GateReason.JUDGE_P95, p95, ctx.policy.max_judge_p95_seconds, 'judge_p95_seconds'))
    if spend > ctx.policy.max_spend_per_write_usd:
        findings.append(GateFinding(
            GateReason.SPEND, spend, ctx.policy.max_spend_per_write_usd, 'spend_per_write_usd',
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


def _operations(
    ctx: _Context, health: OperationalHealth, *, add_latency: bool,
) -> tuple[dict[str, MetricValue], list[GateFinding]]:
    """The window's operational limits beyond the ops' own costs (PRD §6)."""
    policy = ctx.policy
    parts = [
        _fail_open_rise(ctx, health.fail_open, health.baseline_fail_open, 'fail_open_rise_points'),
        _share(GateReason.COVERAGE, health.executed_pairs, health.eligible_pairs,
               policy.min_coverage_percent, 'coverage_percent'),
        _share(GateReason.RECONCILIATION, health.reconciled_writes, health.journal_writes,
               policy.min_reconciliation_percent, 'reconciliation_percent'),
        _ceiling(GateReason.READ_LATENCY, health.decorated_read_extra_p95_ms,
                 policy.max_decorated_read_extra_ms, 'decorated_read_extra_p95_ms'),
    ]
    if health.control_fail_open is not None:
        parts.append(_fail_open_rise(ctx, health.fail_open, health.control_fail_open, 'fail_open_rise_vs_control'))
    if add_latency:
        parts.append(_ceiling(GateReason.ADD_LATENCY, health.add_p95_extra_ms,
                              policy.max_add_p95_extra_ms, 'add_p95_extra_ms'))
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
    metrics, _ = _sample_floors(cohort, policy)
    metrics['previews'] = sum(1 for op in changed if op.preview)
    if pending := _pending_evidence(ctx, changed):
        deadline = cut + policy.sweep_allowance + policy.evidence_grace
        return _await_or_expire(ctx, pending, deadline, metrics, cut=cut)
    drop_metrics, drop_findings, interval = _drop(ctx, cohort)
    reader_metrics, reader_findings = _readers(ctx, cohort, changed)
    project_metrics, project_findings = _projects(ctx, cohort)
    timing_metrics, timing_findings = _timing(ctx, cohort)
    ops_metrics, ops_findings = _operations(ctx, ctx.inputs.health, add_latency=True)
    findings = [
        *drop_findings, *reader_findings, *project_findings,
        *_clutter(ctx, changed, min_previews=policy.min_previews), *_safety(changed),
        *timing_findings, *ops_findings, *_liveness(ctx),
    ]
    metrics |= drop_metrics | reader_metrics | project_metrics | timing_metrics | ops_metrics
    outcome = GateOutcome.STOP if findings else GateOutcome.PROMOTE
    return ctx.decide(outcome, findings, metrics, target=Phase.CANARY, cut=cut, interval=interval)


_EVALUATORS: Final[Mapping[Phase, Callable[[_Context], RolloutDecision]]] = MappingProxyType({
    Phase.OFF: _inert,
    Phase.STOPPED: _inert,
    Phase.SHADOW: _shadow,
})


def evaluate_rollout(
    inputs: RolloutInputs, *, policy: GatePolicy = GATE_POLICY, cancel: Callable[[], bool] | None = None,
) -> RolloutDecision:
    """*inputs*' decision under *policy*. Pure; *cancel* may stop a long resample between batches."""
    return _EVALUATORS[inputs.phase](_Context(inputs, policy, cancel))
