"""One write-triage rollout evaluation: its inputs from durable stores, and the transition authority (PRD write-triage-shadow §§5–6, leaf η).

ζ (``maintenance/triage_gates.py``) is the only home of thresholds and edges.
This module adds only what ζ leaves to its caller:

* :func:`arm_of`, the one arm rule. The rollout controller's override grant
  and the cohort assembly both use it, so the write path and the evaluation
  never disagree on which writes were treated. The canary is the lowest
  :data:`CANARY_BUCKETS` routing buckets (PRD §5's 10%).
* :class:`StoreInputs`, which assembles ``RolloutInputs`` from durable state
  only: ε's survey (``maintenance/triage_audit.py::survey_epoch``), β's settled
  trials and history, ζ's ``cohort_ops`` (run off the loop) with the carry the
  control store persisted (prior ops, refusal first-seen, the phase's frozen
  cut), the beats, and the evidence ``maintenance/triage_health.py`` measures
  the operational health from: the trials that ended without one stored
  record, the latency samples (``services/triage_measurements.py``) and, in
  BASELINE, each day's overdue repairs, which collection itself samples.
* :func:`apply_decision`, the transition authority. It persists a cut once,
  promotes only by β's CAS transition with the decision's frozen report, and
  holds a PROMOTE while the renderer witness is not CURRENT or a stop stands.
  A STOP latches the independent stop flag, keeps the affected op ids behind
  the report in the owner-only control store, enqueues one alert and stops
  the epoch. Every application is recorded as the EVALUATION beat, with the
  health and separation checks the evaluation judged, which status reads.
* :func:`evaluate_once`: collect, then ζ off the loop, inside one wall bound.
  A cut evaluation makes no transition, stop or hold and is counted on the
  beat; the carry its collection already saved stands.

What each liveness component is proven by is stated beside :func:`_liveness`.
Operations: ``OPERATIONS.md`` §"Write-triage rollout
controller (PRD write-triage-shadow η)".
"""

from __future__ import annotations

import asyncio
import collections
import dataclasses
import hashlib
import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any, Final, Protocol

from fused_memory.config.triage_rollout import TriageRolloutConfig
from fused_memory.maintenance.triage_audit import (
    AuditDeps,
    AuditRefusal,
    AuditSnapshot,
    survey_epoch,
)
from fused_memory.maintenance.triage_audit_ledger import (
    AuditLedger,
    AuditLedgerUnavailable,
    RouteState,
)
from fused_memory.maintenance.triage_cohort import (
    Arm,
    CohortOp,
    Component,
    RolloutInputs,
    cohort_ops,
)
from fused_memory.maintenance.triage_gates import (
    GATE_POLICY,
    GateFinding,
    GateOutcome,
    GatePolicy,
    RolloutDecision,
    evaluate_rollout_off_loop,
)
from fused_memory.maintenance.triage_health import (
    HealthEvidence,
    LatencyValues,
    Window,
    baseline_window,
    decision_window,
    operational_health,
    overdue_repairs,
)
from fused_memory.maintenance.triage_readers import ReaderId
from fused_memory.maintenance.triage_rollout_status import (
    PRODUCER_RUNNING,
    blocked_renderers,
)
from fused_memory.maintenance.triage_sweep_evidence import ProjectBacklog, SweepRating
from fused_memory.server.triage_alerts import AlertFacts, stop_alert_key
from fused_memory.services.triage_control_store import TriageControlStore
from fused_memory.services.triage_controls import AlertKind, Beat, Pulse, StopFlag, StopReason
from fused_memory.services.triage_evidence import (
    ROUTING_BUCKETS,
    TRIAL_PHASES,
    EpochState,
    EvaluatedCursor,
    EvaluatedTrial,
    FrozenReport,
    Phase,
    PhaseChange,
    TransitionCause,
    TransitionRefusal,
    TransitionRequest,
    TrialRecord,
    TrialState,
    WatermarkSource,
)
from fused_memory.services.triage_measurements import LatencyKind, TriageMeasurements
from fused_memory.services.triage_store import MAX_PAGE, TriageStore

logger = logging.getLogger(__name__)

__all__ = [
    'CANARY_BUCKETS',
    'READER_PROOF_RECENCY',
    'TRIAL_RECENCY',
    'Applied',
    'AppliedAction',
    'Hold',
    'InputsSource',
    'StoreInputs',
    'apply_decision',
    'arm_of',
    'evaluate_once',
    'report_id_of',
]

#: The canary's treated share of the routing buckets: PRD §5's 10%, and this is its one home.
CANARY_BUCKETS: Final = ROUTING_BUCKETS // 10
#: A trial settled this recently proves the producer live, and its verdict the candidate model.
TRIAL_RECENCY: Final = timedelta(hours=24)
#: A baseline's reader proof this recent still proves the reader live. The gate reads it once, on day
#: seven, and an unproven reader ends the epoch, so it spans several scheduled audit runs.
READER_PROOF_RECENCY: Final = timedelta(hours=24)

#: The states of a triaged write that no one stored record settled.
_UNLANDED: Final = frozenset({TrialState.FAILED, TrialState.AMBIGUOUS})

#: The EVALUATION beat's detail keys that status and the operator read.
EVALUATION_ACTION: Final = 'action'
EVALUATION_HOLD: Final = 'hold'
EVALUATION_TIMEOUTS: Final = 'timeouts'
#: What the evaluation judged; ``None`` when it was cut or had no live phase to measure.
EVALUATION_HEALTH: Final = 'health'
EVALUATION_SEPARATIONS: Final = 'separations'


def arm_of(phase: Phase, bucket: int) -> Arm:
    """The arm of a write routed to *bucket* in *phase*: the one arm rule.

    BASELINE and SHADOW keep every write baseline (SHADOW). CANARY treats the
    lowest :data:`CANARY_BUCKETS` buckets and keeps the rest as CONTROL. FULL
    treats every write. A phase with no authority (OFF, STOPPED) treats none.
    """
    if phase is Phase.FULL:
        return Arm.TREATED
    if phase is Phase.CANARY:
        return Arm.TREATED if bucket < CANARY_BUCKETS else Arm.CONTROL
    return Arm.SHADOW


def trial_arms(phases: Mapping[int, Phase]) -> Callable[[TrialRecord], Arm]:
    """Each trial's arm by the phase its *phase_version* names in the epoch's history; SHADOW when unknown."""

    def arm(record: TrialRecord) -> Arm:
        phase = phases.get(record.phase_version)
        return Arm.SHADOW if phase is None else arm_of(phase, record.bucket)

    return arm


# ---------------------------------------------------------------------------
# Inputs from durable state.
# ---------------------------------------------------------------------------


class InputsSource(Protocol):
    """What an evaluation reads its inputs from; :class:`StoreInputs` in production."""

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs: ...


async def _trials(
    store: TriageStore, epoch_id: str, page: int, states: frozenset[TrialState],
) -> list[EvaluatedTrial]:
    trials: list[EvaluatedTrial] = []
    after: EvaluatedCursor | None = None
    while rows := await store.evaluated_trials(epoch_id, after=after, limit=page, states=states):
        trials.extend(rows)
        after = rows[-1].cursor
    return trials


async def _latencies(
    measurements: TriageMeasurements, phase: Phase, history: Sequence[PhaseChange], now: datetime,
) -> LatencyValues:
    """The recorded durations over the windows ``maintenance/triage_health.py`` names."""

    async def within(kind: LatencyKind, window: Window | None) -> tuple[float, ...]:
        if window is None:
            return ()
        return await measurements.latencies(kind, since=window.start, before=window.end)

    judged = decision_window(phase, history, now, health_window=GATE_POLICY.health_window)
    return LatencyValues(
        adds=await within(LatencyKind.ADD, judged),
        baseline_adds=await within(LatencyKind.ADD, baseline_window(history, now)),
        plain_reads=await within(LatencyKind.READ, judged),
        noted_reads=await within(LatencyKind.READ_NOTED, judged),
    )


def _prior_ops(records: Iterable[Mapping[str, Any]]) -> dict[str, CohortOp]:
    """The carried ops by id; an unreadable record is dropped, so its op owes from settling again (fails closed)."""
    prior: dict[str, CohortOp] = {}
    for record in records:
        try:
            op = CohortOp.from_record(record)
        except ValueError as exc:
            logger.warning('triage evaluation: dropped an unreadable carried op (%s)', type(exc).__name__)
            continue
        prior[op.op_id] = op
    return prior


def _answered(ledger: AuditLedger, epoch: EpochState, now: datetime) -> frozenset[ReaderId]:
    """The readers *epoch*'s audit has had answers from; in BASELINE, those with a proof still recent at *now*."""
    if epoch.phase is Phase.BASELINE:
        proofs = ledger.reader_proofs(epoch.epoch_id)
        return frozenset(reader for reader, at in proofs.items() if now - at <= READER_PROOF_RECENCY)
    return frozenset(reading.key.reader for reading in ledger.readings(epoch.epoch_id))


def _readers_live(audit: AuditDeps, epoch: EpochState, now: datetime) -> bool:
    """Every reader is routed, its route is not latched, and *epoch*'s audit has had its answers (:func:`_answered`)."""
    ledger = audit.audit_ledger
    try:
        answered = _answered(ledger, epoch, now)
        return all(
            reader in audit.routes and reader in answered
            and ledger.route_health(reader, at=now).state is not RouteState.LATCHED
            for reader in ReaderId
        )
    except AuditLedgerUnavailable:
        return False


def _backlog(snapshot: AuditSnapshot) -> Mapping[str, ProjectBacklog] | None:
    """The sweep's per-project backlog, or ``None`` when ``link_heal.db`` was unreadable or no project was read."""
    if AuditRefusal.LEDGER_UNAVAILABLE in snapshot.refusals or not snapshot.repair_backlog:
        return None
    return snapshot.repair_backlog


def _producer_running(beat: Beat | None, now: datetime, expiry_seconds: float) -> bool:
    if beat is None or now - beat.at > timedelta(seconds=expiry_seconds):
        return False
    return bool(beat.detail.get(PRODUCER_RUNNING))


def _liveness(
    *,
    producer: Beat | None,
    journal_position: int,
    readers: bool,
    snapshot: AuditSnapshot,
    backlog: Mapping[str, ProjectBacklog] | None,
    trials: Sequence[EvaluatedTrial],
    now: datetime,
    expiry_seconds: float,
) -> frozenset[Component]:
    """The components whose actual liveness durable evidence proves (PRD §5).

    * PRODUCER: a fresh PRODUCER beat that says running, and a trial settled within :data:`TRIAL_RECENCY`.
      The beat's own counters restart with the process, so they prove nothing.
    * JOURNAL: a journal audit applied in this epoch (its watermark moved).
    * READERS: every reader routed, not latched, and answering in this epoch's audit; in BASELINE, which
      audits no separation, each reader's proof on the synthetic pair within :data:`READER_PROOF_RECENCY`.
    * SWEEP: ``link_heal.db`` readable, no project's sweep overdue, and an exact examination of a trial link.
    * MODEL: a verdict on a trial settled within :data:`TRIAL_RECENCY`.
    """
    live: set[Component] = set()
    recent = [trial for trial in trials if trial.cursor.settled_at >= now - TRIAL_RECENCY]
    if recent and _producer_running(producer, now, expiry_seconds):
        live.add(Component.PRODUCER)
    if journal_position > 0:
        live.add(Component.JOURNAL)
    if readers:
        live.add(Component.READERS)
    if (
        backlog is not None and not any(project.sweep_overdue for project in backlog.values())
        and any(match.rating is not SweepRating.MISSING for match in snapshot.sweep_matches)
    ):
        live.add(Component.SWEEP)
    if any(trial.evidence.verdict is not None for trial in recent):
        live.add(Component.MODEL)
    return frozenset(live)


@dataclass(frozen=True)
class StoreInputs:
    """The production :class:`InputsSource`: ε's survey through *audit*, β through ``audit.store``, and the control store."""

    audit: AuditDeps
    control: TriageControlStore
    config: TriageRolloutConfig
    page: int = MAX_PAGE

    @property
    def store(self) -> TriageStore:
        return self.audit.store

    async def collect(self, epoch: EpochState, now: datetime) -> RolloutInputs:
        """*epoch*'s inputs at *now*, persisting the ops and refusal first-seen as the next evaluation's carry.

        In BASELINE it also samples the sweep's overdue repairs into the store:
        the ledger shows only today's, and the later phases are judged against
        the baseline's worst day.

        :class:`~fused_memory.services.triage_store.TriageStoreUnavailable` and
        :class:`~fused_memory.services.triage_control_store.TriageControlUnavailable`
        propagate: an evaluation that cannot read its stores decides nothing.
        """
        store, control = self.store, self.control
        snapshot = (await survey_epoch(self.audit, epoch, now=now)).snapshot
        page = min(self.page, MAX_PAGE)
        trials = await _trials(store, epoch.epoch_id, page, frozenset({TrialState.SETTLED}))
        unlanded = await _trials(store, epoch.epoch_id, page, _UNLANDED)
        history = await store.transitions(epoch.epoch_id)
        arms = trial_arms({change.version: change.to_phase for change in history})
        carry = await control.carry(epoch.epoch_id, epoch.version)
        ops = await asyncio.to_thread(
            cohort_ops, snapshot, trials, arm_of=arms, now=now, prior=_prior_ops(carry.ops),
        )
        refusals = {
            refusal: min(carry.refusals.get(refusal.value, now), now) for refusal in snapshot.refusals
        }
        beats = await control.beats()
        marks = await store.watermarks(epoch.epoch_id)
        gaps = await store.gap_counts(epoch.epoch_id)
        backlog = _backlog(snapshot)
        if epoch.phase is Phase.BASELINE and backlog is not None:
            await store.measurements.record_overdue_repair(epoch.epoch_id, overdue_repairs(backlog), at=now)
        async with asyncio.timeout(self.audit.read_timeout):
            readers = await asyncio.to_thread(_readers_live, self.audit, epoch, now)
        inputs = RolloutInputs(
            epoch_id=epoch.epoch_id,
            phase=epoch.phase,
            phase_started_at=epoch.phase_started_at,
            now=now,
            ops=ops,
            health=operational_health(HealthEvidence(
                phase=epoch.phase, now=now, history=history, settled=trials, unlanded=unlanded, gaps=gaps,
                backlog=backlog, arm_of=arms, health_window=GATE_POLICY.health_window,
                overdue_days=await store.measurements.overdue_repair_days(epoch.epoch_id),
                latencies=await _latencies(store.measurements, epoch.phase, history, now),
            )),
            liveness=_liveness(
                producer=beats.get(Pulse.PRODUCER), journal_position=marks.get(WatermarkSource.JOURNAL, 0),
                readers=readers, snapshot=snapshot, backlog=backlog, trials=trials, now=now,
                expiry_seconds=self.config.heartbeat_expiry_seconds,
            ),
            audit_refusals=refusals,
            frozen_cut=carry.cut,
        )
        await control.save_carry(
            epoch.epoch_id,
            refusals={refusal.value: seen for refusal, seen in refusals.items()},
            ops=[op.as_record() for op in inputs.ops],
        )
        return inputs


# ---------------------------------------------------------------------------
# The transition authority.
# ---------------------------------------------------------------------------


class AppliedAction(StrEnum):
    """What applying one evaluation did."""

    #: WAIT, CONTINUE or INERT: recorded, with a WAIT's cut persisted.
    RECORDED = 'recorded'
    PROMOTED = 'promoted'
    #: A PROMOTE that was not applied; :attr:`Applied.hold` says why.
    HELD = 'held'
    STOPPED = 'stopped'
    #: The epoch moved under the decision; :attr:`Applied.refusal` says how.
    REFUSED = 'refused'
    #: The evaluation's wall bound cut it before a decision.
    TIMED_OUT = 'timed_out'


class Hold(StrEnum):
    """Why a PROMOTE decision was held: a prevention, never a stop (PRD §3)."""

    #: Some deployed consumer has not witnessed the current renderer.
    RENDERER_UNWITNESSED = 'renderer_unwitnessed'
    #: A stop stands in the control store.
    STOP_LATCHED = 'stop_latched'
    #: ``triage_rollout.suspend_overrides`` is on: the emergency switch never promotes.
    SUSPENDED = 'suspended'


@dataclass(frozen=True, slots=True)
class Applied:
    action: AppliedAction
    epoch_id: str | None = None
    #: The epoch's version after the application.
    version: int | None = None
    outcome: GateOutcome | None = None
    report_id: str | None = None
    #: The phase's cut as it stands after the application.
    cut: datetime | None = None
    hold: Hold | None = None
    refusal: TransitionRefusal | None = None
    #: How many op ids the control store holds behind the report.
    remediation: int = 0
    alerted: bool = False


def report_id_of(decision: RolloutDecision) -> str:
    """The id *decision*'s frozen report is stored under; the same decision always names the same report."""
    key = '\x00'.join((
        decision.epoch_id, decision.phase.value, decision.outcome.value,
        decision.inputs_digest, decision.evaluated_at.isoformat(),
    ))
    return f'{decision.outcome.value}-{hashlib.sha256(key.encode()).hexdigest()[:24]}'


def _finding_key(finding: GateFinding) -> str:
    """A text-free key naming *finding*: its reason and what it is about."""
    about = (finding.check, finding.component, finding.reader, finding.flag, finding.refusal)
    parts = [finding.reason.value, *(value.value for value in about if value is not None)]
    if finding.project_id is not None:
        parts.append(finding.project_id)
    if finding.metric is not None:
        parts.append(finding.metric)
    return '.'.join(parts)


def stop_facts(decision: RolloutDecision, affected_ops: int) -> AlertFacts:
    """What a stop alert reports: observed against required per finding, and how many ops; never an op id."""
    observed = {_finding_key(finding): finding.observed for finding in decision.findings}
    required = {_finding_key(finding): finding.required for finding in decision.findings}
    reason = decision.findings[0].reason.value if decision.findings else TransitionCause.POLICY_STOP.value
    return AlertFacts(reason=reason, observed=observed, required=required, affected_ops=affected_ops)


def _affected(findings: Sequence[GateFinding]) -> tuple[str, ...]:
    return tuple(sorted({op_id for finding in findings for op_id in finding.op_ids}))


async def _promote(
    decision: RolloutDecision, epoch: EpochState, store: TriageStore, control: TriageControlStore,
    *, renderer_ok: bool, suspended: bool, now: datetime,
) -> Applied:
    if decision.target is None:
        raise ValueError(f'a PROMOTE of epoch {epoch.epoch_id} names no target phase')
    held = Applied(AppliedAction.HELD, epoch.epoch_id, epoch.version, decision.outcome)
    if await control.stop_flag() is not None:
        return dataclasses.replace(held, hold=Hold.STOP_LATCHED)
    if suspended:
        return dataclasses.replace(held, hold=Hold.SUSPENDED)
    if not renderer_ok:
        return dataclasses.replace(held, hold=Hold.RENDERER_UNWITNESSED)
    report_id = report_id_of(decision)
    change = await store.transition(TransitionRequest(
        epoch_id=epoch.epoch_id, expected_version=epoch.version, target=decision.target,
        cause=TransitionCause.PROMOTED, at=now, report=FrozenReport(report_id, decision.metrics),
    ))
    version = None if change.state is None else change.state.version
    if not change.applied:
        return Applied(AppliedAction.REFUSED, epoch.epoch_id, version, decision.outcome, refusal=change.refusal)
    return Applied(AppliedAction.PROMOTED, epoch.epoch_id, version, decision.outcome, report_id=report_id)


async def _stop(
    decision: RolloutDecision, epoch: EpochState, store: TriageStore, control: TriageControlStore,
    *, now: datetime,
) -> Applied:
    """Latch the independent flag, keep the ids, enqueue the alert, then stop the epoch.

    The control store is written first, so a stop stands and is alerted even
    when the evidence store then fails. A decision about a version another
    writer has since moved writes nothing at all: a stale stop must not latch
    a flag that a rearm would then find standing.
    """
    current = await store.current_epoch()
    if current is None or current.epoch_id != epoch.epoch_id:
        return Applied(AppliedAction.REFUSED, epoch.epoch_id, None, decision.outcome,
                       refusal=TransitionRefusal.STALE_EPOCH)
    if current.version != epoch.version:
        return Applied(AppliedAction.REFUSED, epoch.epoch_id, current.version, decision.outcome,
                       refusal=TransitionRefusal.STALE_VERSION)
    report_id = report_id_of(decision)
    await control.latch_stop(StopFlag(
        epoch_id=epoch.epoch_id, cause=TransitionCause.POLICY_STOP, reason=StopReason.GATES, at=now,
        report_id=report_id,
    ))
    affected = _affected(decision.findings)
    held = await control.record_remediation(report_id, affected, at=now)
    alerted = await control.enqueue_alert(
        stop_alert_key(epoch.epoch_id, report_id), AlertKind.STOP, epoch.epoch_id, report_id,
        at=now, facts=stop_facts(decision, len(affected)).as_record(),
    )
    change = await store.stop(
        epoch.epoch_id, cause=TransitionCause.POLICY_STOP, at=now, report=FrozenReport(report_id, decision.metrics),
    )
    return Applied(
        AppliedAction.STOPPED, epoch.epoch_id, None if change.state is None else change.state.version,
        decision.outcome, report_id=report_id, refusal=change.refusal, remediation=held, alerted=alerted,
    )


def _tally(answers: Iterable[bool | None]) -> dict[str, int]:
    counts = collections.Counter(answers)
    return {'yes': counts[True], 'no': counts[False], 'unmeasured': counts[None]}


def _measured(inputs: RolloutInputs) -> dict[str, Any]:
    """The health and the separation checks *inputs* carry, as the beat publishes them: counts, never an op id."""
    changed = [op for op in inputs.ops if op.changed]
    return {
        EVALUATION_HEALTH: inputs.health.as_record(),
        EVALUATION_SEPARATIONS: {
            'changed': len(changed),
            'duplicate': _tally(op.duplicate for op in changed),
            'delivered': _tally(op.delivered for op in changed if op.arm is Arm.TREATED),
        },
    }


async def _record(
    control: TriageControlStore, epoch: EpochState, applied: Applied, now: datetime,
    decision: RolloutDecision | None = None, measured: Mapping[str, Any] | None = None,
) -> None:
    """Write the EVALUATION beat status reads, carrying the epoch's count of cut evaluations."""
    prior = (await control.beats()).get(Pulse.EVALUATION)
    timeouts = 0
    if prior is not None and prior.detail.get('epoch_id') == epoch.epoch_id:
        timeouts = int(prior.detail.get(EVALUATION_TIMEOUTS) or 0)
    if applied.action is AppliedAction.TIMED_OUT:
        timeouts += 1
    await control.beat(Pulse.EVALUATION, at=now, detail={
        'epoch_id': epoch.epoch_id,
        'phase': epoch.phase,
        'version': epoch.version,
        EVALUATION_ACTION: applied.action,
        'outcome': applied.outcome,
        EVALUATION_HOLD: applied.hold,
        'refusal': applied.refusal,
        'report_id': applied.report_id,
        'cut': None if applied.cut is None else applied.cut.isoformat(),
        'reasons': [] if decision is None else sorted(reason.value for reason in decision.reasons),
        'inputs_digest': None if decision is None else decision.inputs_digest,
        'evaluated_at': now.isoformat(),
        EVALUATION_TIMEOUTS: timeouts,
        **({EVALUATION_HEALTH: None, EVALUATION_SEPARATIONS: None} if measured is None else measured),
    })


async def apply_decision(
    decision: RolloutDecision,
    *,
    epoch: EpochState,
    store: TriageStore,
    control: TriageControlStore,
    renderer_ok: bool,
    now: datetime,
    suspended: bool = False,
    measured: Mapping[str, Any] | None = None,
) -> Applied:
    """Apply *decision*, made on *epoch* as read, through β's CAS methods and the control store.

    A cut is persisted once and never slides. PROMOTE transitions by CAS on
    *epoch*'s version with the decision's frozen report, unless a stop stands,
    *suspended* (``triage_rollout.suspend_overrides``) is on, or *renderer_ok*
    is False (a hold). STOP latches the flag, keeps the
    findings' op ids behind the report, enqueues one alert under
    ``stop:<epoch>:<report>`` and stops the epoch. WAIT, CONTINUE and INERT
    are recorded only. *measured* (:func:`_measured`) goes on the EVALUATION
    beat with the application. A decision about another epoch or phase raises
    ValueError before anything is written.
    """
    if decision.epoch_id != epoch.epoch_id or decision.phase is not epoch.phase:
        raise ValueError(
            f'a decision on {decision.epoch_id} in {decision.phase.value} cannot apply to '
            f'{epoch.epoch_id} in {epoch.phase.value}',
        )
    cut = None
    if decision.cut is not None:
        cut = await control.save_cut(epoch.epoch_id, epoch.version, decision.cut)
    if decision.outcome is GateOutcome.PROMOTE:
        applied = await _promote(
            decision, epoch, store, control, renderer_ok=renderer_ok, suspended=suspended, now=now,
        )
    elif decision.outcome is GateOutcome.STOP:
        applied = await _stop(decision, epoch, store, control, now=now)
    else:
        applied = Applied(AppliedAction.RECORDED, epoch.epoch_id, epoch.version, decision.outcome)
    applied = dataclasses.replace(applied, cut=cut)
    await _record(control, epoch, applied, now, decision, measured)
    if applied.action is not AppliedAction.RECORDED:
        logger.info(
            'triage evaluation: epoch %s %s -> %s (%s)', epoch.epoch_id, decision.outcome.value,
            applied.action.value, applied.hold or applied.refusal or applied.report_id,
        )
    return applied


async def _collect(source: InputsSource, epoch: EpochState, now: datetime) -> RolloutInputs:
    """*epoch*'s inputs; an epoch with no live phase has nothing to read and is evaluated inert."""
    if epoch.phase not in TRIAL_PHASES:
        return RolloutInputs(epoch_id=epoch.epoch_id, phase=epoch.phase, phase_started_at=epoch.phase_started_at, now=now)
    return await source.collect(epoch, now)


async def evaluate_once(
    source: InputsSource,
    *,
    store: TriageStore,
    control: TriageControlStore,
    config: TriageRolloutConfig,
    now: datetime,
    policy: GatePolicy = GATE_POLICY,
    suspended: bool = False,
) -> Applied:
    """Collect, decide with ζ off the loop, then apply: one evaluation of the current epoch at *now*.

    Collection and the decision share one ``evaluation_timeout_seconds`` wall
    bound. An evaluation the bound cuts makes no transition, stop or hold and is
    counted on the EVALUATION beat. Its collected carry stands:
    :meth:`StoreInputs.collect` saves the prior ops and refusal first-seen
    before ζ decides, both derived from durable state at *now*. The renderer
    witness is read from the RENDERERS beat by
    ``maintenance/triage_rollout_status.py::blocked_renderers``, the rule
    status uses. *suspended* holds a PROMOTE, never a STOP. With no epoch
    there is nothing to evaluate or record.
    """
    epoch = await store.current_epoch()
    if epoch is None:
        return Applied(AppliedAction.RECORDED)
    timeout = config.evaluation_timeout_seconds
    try:
        async with asyncio.timeout(timeout):
            inputs = await _collect(source, epoch, now)
            decision = await evaluate_rollout_off_loop(inputs, policy=policy, timeout=timeout)
    except TimeoutError:
        applied = Applied(AppliedAction.TIMED_OUT, epoch.epoch_id, epoch.version)
        await _record(control, epoch, applied, now)
        logger.warning('triage evaluation: epoch %s cut by its %.0f s bound', epoch.epoch_id, timeout)
        return applied
    renderers = (await control.beats()).get(Pulse.RENDERERS)
    renderer_ok = not blocked_renderers(renderers, now=now, expiry_seconds=config.renderer_witness_expiry_seconds)
    return await apply_decision(
        decision, epoch=epoch, store=store, control=control, renderer_ok=renderer_ok, now=now,
        suspended=suspended, measured=_measured(inputs) if epoch.phase in TRIAL_PHASES else None,
    )
