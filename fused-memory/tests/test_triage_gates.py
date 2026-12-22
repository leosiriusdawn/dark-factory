"""The rollout gates: one pure versioned evaluation per phase (PRD plans/write-triage-shadow-prd.md §§4–6, leaf ζ).

Every test drives ``maintenance/triage_gates.py::evaluate_rollout`` with
synthetic cohorts from ``tests/_triage_gate_fixtures.py``, including the PRD's
December and November replays, and reads back the decision's outcome, typed
reasons and published values.
"""

from __future__ import annotations

import dataclasses
import math
import sys
from collections.abc import Mapping
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from _triage_gate_fixtures import (
    AVOIDANCE,
    CUT_14,
    DAY,
    DECEMBER_GUARDED,
    DECEMBER_ORIGINAL,
    EXPIRED_14,
    HEALTHY,
    LIVE,
    NOVEMBER_GUARDED,
    NOVEMBER_ORIGINAL,
    READY_14,
    START,
    SYNTHETIC,
    CohortSpec,
    build_ops,
    inputs,
    live_ops,
    with_live_evidence,
)
from df_pytest_child_env import workspace_child_env
from shared.testing_own_time import OwnTimeExceeded, WallLimitExceeded, run_on_own_time

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit import AuditRefusal, OpFlag
from fused_memory.maintenance.triage_cohort import (
    PENDING_FLAGS,
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    ReaderAnswers,
    ResolvedEvidence,
)
from fused_memory.maintenance.triage_gates import (
    GATE_POLICY,
    GateFinding,
    GateOutcome,
    GatePolicy,
    GateReason,
    RolloutDecision,
    evaluate_rollout,
    evaluate_rollout_off_loop,
)
from fused_memory.maintenance.triage_readers import Clutter, ReaderId
from fused_memory.maintenance.triage_statistics import ResamplingCancelled, look_tail
from fused_memory.services.triage_evidence import FrozenReport, Phase
from fused_memory.services.triage_observation import ObservedAction

#: Reasons that say live operational evidence is absent, never that the benefit failed.
EVIDENCE_REASONS = frozenset({GateReason.MISSING_MEASUREMENT, GateReason.MISSING_INSTRUMENTATION})
BENEFIT_REASONS = frozenset({
    GateReason.DROP_BELOW_FLOOR, GateReason.LOWER_BOUND_NOT_POSITIVE, GateReason.INVALID_INTERVAL,
    GateReason.AVOIDANCE_BELOW_FLOOR, GateReason.READER_NOT_POSITIVE, GateReason.LOSS_ABOVE_CEILING,
    GateReason.PROJECT_LOSS, GateReason.CLUTTER_ABOVE_CEILING, GateReason.INSUFFICIENT_PREVIEWS,
    GateReason.SAFETY_FAILURE, GateReason.INSUFFICIENT_SAMPLE, GateReason.MISSING_READER,
})


def _changed(ops: list[CohortOp]) -> list[CohortOp]:
    return [op for op in ops if op.changed]


def _replace_first_change(ops: list[CohortOp], **fields: object) -> list[CohortOp]:
    first = _changed(ops)[0]
    return [dataclasses.replace(op, **fields) if op is first else op for op in ops]


def _metric(decision: RolloutDecision, key: str) -> float:
    value = decision.metrics[key]
    assert isinstance(value, int | float), (key, value)
    return float(value)


def _promoted(decision: RolloutDecision) -> None:
    assert decision.outcome is GateOutcome.PROMOTE, decision.findings
    assert decision.reasons == frozenset()


# ---------------------------------------------------------------------------
# The Fable replays and the synthetic pass.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('spec', 'drop', 'visible', 'mean'), [
    (DECEMBER_GUARDED, 3.49, 2.19, 2.109),
    (NOVEMBER_GUARDED, 3.53, 1.97, 2.179),
], ids=['december', 'november'])
def test_guarded_replay(spec: CohortSpec, drop: float, visible: float, mean: float) -> None:
    historical = evaluate_rollout(inputs(build_ops(spec), health=OperationalHealth(), liveness=frozenset()))
    metrics = historical.metrics
    assert round(_metric(historical, 'd'), 2) == drop
    assert round(_metric(historical, 'd_visible'), 2) == visible
    assert round(_metric(historical, 'mean_avoided_per_100'), 3) == mean
    assert _metric(historical, 'd_lower') > 0
    assert (metrics['writes'], metrics['linked']) == (spec.writes, spec.linked)
    assert metrics['reader.opus.avoided'] == spec.avoided[0] and metrics['reader.astra.lost'] == spec.lost[1]
    # Every computable gate passes; only the live evidence a replay cannot carry is missing.
    assert historical.outcome is GateOutcome.STOP
    assert historical.reasons and historical.reasons <= EVIDENCE_REASONS
    assert not historical.reasons & BENEFIT_REASONS
    assert historical.cut == CUT_14

    _promoted(evaluate_rollout(inputs(live_ops(spec))))


@pytest.mark.parametrize(('spec', 'drop'), [(DECEMBER_ORIGINAL, 3.58), (NOVEMBER_ORIGINAL, 3.91)],
                         ids=['december', 'november'])
def test_the_original_replays_reproduce_their_published_drops(spec: CohortSpec, drop: float) -> None:
    assert round(_metric(evaluate_rollout(inputs(build_ops(spec))), 'd'), 2) == drop


def test_a_synthetic_distinct_parent_pass_promotes_to_canary_and_publishes_its_inputs() -> None:
    rollout_inputs = inputs(live_ops(SYNTHETIC))
    decision = evaluate_rollout(rollout_inputs)
    _promoted(decision)
    assert decision.target is Phase.CANARY
    assert decision.metrics['d'] == pytest.approx(3.4043, abs=1e-4)
    assert decision.interval is not None and decision.interval.lower is not None
    assert 1.6 < decision.interval.lower < 2.4
    assert (decision.metrics['matched'], decision.metrics['retained'], decision.metrics['retained_wrong']) == (
        500, 470, 125,
    )
    record = decision.as_record()
    assert record['inputs_digest'] == rollout_inputs.digest()
    assert record['policy']['version'] == GATE_POLICY.version
    assert record['policy']['digest'] == GATE_POLICY.digest()
    assert record['interval']['seed'] == 1580701 and record['interval']['draws'] == 10_000
    assert record['cut'] == CUT_14.isoformat()
    FrozenReport(report_id='synthetic', metrics=decision.metrics)
    assert evaluate_rollout(rollout_inputs) == decision


@pytest.mark.defect('review:14600:90e6c694d871')
def test_a_shed_pair_is_left_to_the_coverage_gate_and_does_not_stop_the_epoch() -> None:
    ops = live_ops(SYNTHETIC)
    kept = _first_kept_link(ops)
    assert kept.cost is not None
    shed = dataclasses.replace(
        kept, action=None, verdict_pending=False, cost=dataclasses.replace(kept.cost, extra_seconds=0.0),
    )
    ops = [shed if op is kept else op for op in ops]
    covered = dataclasses.replace(HEALTHY, executed_pairs=990)
    _promoted(evaluate_rollout(inputs(ops, health=covered)))
    short = evaluate_rollout(inputs(ops, health=dataclasses.replace(HEALTHY, executed_pairs=989)))
    assert short.outcome is GateOutcome.STOP and GateReason.COVERAGE in short.reasons
    assert GateReason.MISSING_MEASUREMENT not in short.reasons


# ---------------------------------------------------------------------------
# Leo's avoidance floor and the per-reader ceilings.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('avoided', 'lost', 'reasons'), [
    ((21, 19), (5, 5), frozenset()),
    ((21, 18), (5, 5), frozenset({GateReason.AVOIDANCE_BELOW_FLOOR})),
    ((40, 0), (5, 0), frozenset({GateReason.READER_NOT_POSITIVE})),
    ((21, 19), (10, 10), frozenset()),
    ((21, 19), (5, 11), frozenset({GateReason.LOSS_ABOVE_CEILING})),
])
def test_avoidance_floor_at_a_thousand_writes(
    avoided: tuple[int, int], lost: tuple[int, int], reasons: frozenset[GateReason],
) -> None:
    decision = evaluate_rollout(inputs(live_ops(dataclasses.replace(AVOIDANCE, avoided=avoided, lost=lost))))
    assert decision.reasons == reasons
    # D passes while the preview-inclusive drop is only two points: D_visible never gates.
    assert _metric(decision, 'd') >= 3 and round(_metric(decision, 'd_visible')) == 2
    if reasons:
        assert decision.outcome is GateOutcome.STOP
        finding = next(f for f in decision.findings if f.reason in reasons)
        if finding.reason is not GateReason.AVOIDANCE_BELOW_FLOOR:
            assert finding.reader is ReaderId.ASTRA
    else:
        _promoted(decision)


def test_the_drop_is_compared_unrounded() -> None:
    exact = CohortSpec(
        writes=1000, linked=1000, matched_wrong=300, matched_useful=700,
        vetoed_wrong=57, vetoed_useful=43, preview_wrong=10, preview_useful=0,
        avoided=(30, 30), lost=(10, 10),
    )
    at_three = evaluate_rollout(inputs(live_ops(exact)))
    assert at_three.metrics['d'] == pytest.approx(3.0)
    _promoted(at_three)
    just_below = dataclasses.replace(exact, vetoed_useful=44)
    decision = evaluate_rollout(inputs(live_ops(just_below)))
    assert round(_metric(decision, 'd'), 1) == 3.0 and _metric(decision, 'd') < 3
    assert decision.reasons == {GateReason.DROP_BELOW_FLOOR}


@pytest.mark.parametrize(('previews', 'distracting', 'reasons'), [
    (10, 2, frozenset()),
    (10, 3, frozenset({GateReason.CLUTTER_ABOVE_CEILING})),
    (9, 0, frozenset({GateReason.INSUFFICIENT_PREVIEWS})),
])
def test_clutter_ceiling_and_preview_floor(previews: int, distracting: int, reasons: frozenset[GateReason]) -> None:
    spec = dataclasses.replace(SYNTHETIC, preview_wrong=previews, preview_useful=0, distracting=(0, distracting))
    assert evaluate_rollout(inputs(live_ops(spec))).reasons == reasons


def test_an_unclear_clutter_word_counts_as_distracting() -> None:
    spec = dataclasses.replace(SYNTHETIC, preview_wrong=10, preview_useful=0, distracting=(0, 2))
    ops = live_ops(spec)
    useful_preview = next(op for op in ops if op.preview and op.answers(ReaderId.ASTRA).clutter is Clutter.USEFUL)
    unclear = {**useful_preview.readers, ReaderId.ASTRA: ReaderAnswers(Verdict.UNCLEAR, Clutter.UNCLEAR)}
    ops = [dataclasses.replace(op, readers=unclear) if op is useful_preview else op for op in ops]
    decision = evaluate_rollout(inputs(ops))
    assert decision.reasons == {GateReason.CLUTTER_ABOVE_CEILING}
    assert decision.metrics['reader.astra.distracting'] == 3


def test_a_project_with_five_changes_may_not_lose_more_than_it_avoids() -> None:
    other = CohortSpec(
        writes=20, linked=20, matched_wrong=10, matched_useful=10, vetoed_wrong=2, vetoed_useful=4,
        avoided=(2, 4), lost=(4, 1), project='project-b',
    )
    ops = live_ops(SYNTHETIC) + with_live_evidence(build_ops(other))
    decision = evaluate_rollout(inputs(ops))
    assert decision.reasons == {GateReason.PROJECT_LOSS}
    (finding,) = decision.findings
    assert (finding.project_id, finding.reader, finding.observed, finding.required) == (
        'project-b', ReaderId.OPUS, 4, 2,
    )
    assert decision.metrics['project.project-b.changes'] == 6


def test_vetoes_concentrated_on_one_parent_leave_the_lower_bound_at_zero() -> None:
    ops = [
        dataclasses.replace(op, parent_id='parent-shared') if op.changed else op for op in live_ops(SYNTHETIC)
    ]
    decision = evaluate_rollout(inputs(ops))
    assert decision.metrics['d'] == pytest.approx(3.4043, abs=1e-4)
    assert decision.reasons == {GateReason.LOWER_BOUND_NOT_POSITIVE}
    assert _metric(decision, 'd_lower') <= 0


# ---------------------------------------------------------------------------
# Safety, duplicates and missing evidence.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('flag', [
    OpFlag.CORRECTS, OpFlag.CONFLICT, OpFlag.MISSING_SPAN, OpFlag.MISSING_DETAIL, OpFlag.HIDDEN_DISPUTE,
])
def test_any_safety_flag_on_a_change_blocks(flag: OpFlag) -> None:
    ops = _replace_first_change(live_ops(SYNTHETIC), flags=frozenset({flag}))
    decision = evaluate_rollout(inputs(ops))
    assert decision.outcome is GateOutcome.STOP
    assert decision.reasons == {GateReason.SAFETY_FAILURE}
    (finding,) = decision.findings
    assert finding.flag is flag and finding.op_ids == (_changed(ops)[0].op_id,)


def test_a_duplicate_standalone_blocks_and_an_unchecked_one_is_missing_evidence() -> None:
    duplicate = evaluate_rollout(inputs(_replace_first_change(live_ops(SYNTHETIC), duplicate=True)))
    assert duplicate.reasons == {GateReason.DUPLICATE_STANDALONE}
    unchecked = evaluate_rollout(inputs(_replace_first_change(live_ops(SYNTHETIC), duplicate=None)))
    assert unchecked.reasons == {GateReason.MISSING_MEASUREMENT}
    assert unchecked.findings[0].check is GateReason.DUPLICATE_STANDALONE


@pytest.mark.parametrize('pending', ['missing-reader', 'unresolved', 'overdue'])
def test_pending_evidence_waits_within_the_grace_and_blocks_after_it(pending: str) -> None:
    ops = live_ops(SYNTHETIC)
    first = _changed(ops)[0]
    if pending == 'missing-reader':
        ops = _replace_first_change(ops, readers={ReaderId.OPUS: first.answers(ReaderId.OPUS)})
    else:
        flag = OpFlag.UNRESOLVED if pending == 'unresolved' else OpFlag.OVERDUE
        ops = _replace_first_change(ops, flags=frozenset({flag}))
    waiting = evaluate_rollout(inputs(ops))
    assert waiting.outcome is GateOutcome.WAIT and waiting.target is None
    assert waiting.reasons == {GateReason.AWAITING_EVIDENCE}
    assert waiting.cut == CUT_14
    expired = evaluate_rollout(inputs(ops, now=EXPIRED_14, frozen_cut=CUT_14))
    assert expired.outcome is GateOutcome.STOP and expired.target is Phase.STOPPED
    assert GateReason.EVIDENCE_EXPIRED in expired.reasons
    if pending == 'missing-reader':
        (missing,) = [f for f in expired.findings if f.reason is GateReason.MISSING_READER]
        assert missing.reader is ReaderId.ASTRA and missing.op_ids == (first.op_id,)
    else:
        (unresolved,) = [f for f in expired.findings if f.reason is GateReason.UNRESOLVED_EVIDENCE]
        assert unresolved.op_ids == (first.op_id,)


def test_a_late_rating_inside_the_grace_is_scored_and_writes_after_the_cut_are_not() -> None:
    ops = live_ops(SYNTHETIC)
    late = build_ops(
        dataclasses.replace(SYNTHETIC, writes=300, linked=100, matched_wrong=50, matched_useful=50,
                            vetoed_wrong=0, vetoed_useful=30, preview_wrong=0, preview_useful=0,
                            avoided=(0, 0), lost=(30, 30)),
        start=CUT_14, span=DAY, prefix='late',
    )
    late = [dataclasses.replace(op, flags=frozenset({OpFlag.CORRECTS})) if op.changed else op for op in late]
    # Astra has not rated the first change yet at the cut's first evaluation.
    first = _changed(ops)[0]
    # Its rating is an avoided one, so the avoided count below witnesses that it was scored.
    assert first.answers(ReaderId.ASTRA).avoided
    unrated = _replace_first_change(ops, readers={ReaderId.OPUS: first.answers(ReaderId.OPUS)})
    waiting = evaluate_rollout(inputs([*unrated, *late]))
    assert waiting.outcome is GateOutcome.WAIT and waiting.reasons == {GateReason.AWAITING_EVIDENCE}
    assert waiting.cut == CUT_14
    # Its rating arrives inside the grace and is scored; the writes after the cut are not.
    rated = evaluate_rollout(inputs([*ops, *late], now=EXPIRED_14 - timedelta(hours=2), frozen_cut=CUT_14))
    _promoted(rated)
    assert rated.metrics['writes'] == 1000
    assert rated.metrics['reader.astra.avoided'] == SYNTHETIC.avoided[1]


@pytest.mark.parametrize('refusal', [AuditRefusal.DRIFT_POLICY, AuditRefusal.RENDERER_DRIFT,
                                     AuditRefusal.DRIFT_ADJUDICATOR, AuditRefusal.DRIFT_QUESTIONS])
def test_drift_stops_at_once(refusal: AuditRefusal) -> None:
    for now in (START + 3 * DAY, READY_14):
        decision = evaluate_rollout(inputs(live_ops(SYNTHETIC), now=now, audit_refusals={refusal: now}))
        assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.DRIFT}


def test_an_unreadable_audit_waits_then_blocks() -> None:
    refused = {AuditRefusal.STORE_UNAVAILABLE: READY_14 - timedelta(hours=1)}
    waiting = evaluate_rollout(inputs(live_ops(SYNTHETIC), audit_refusals=refused))
    assert waiting.outcome is GateOutcome.WAIT
    assert waiting.reasons == {GateReason.AWAITING_EVIDENCE, GateReason.AUDIT_UNAVAILABLE}
    (unavailable,) = [f for f in waiting.findings if f.reason is GateReason.AUDIT_UNAVAILABLE]
    assert unavailable.refusal is AuditRefusal.STORE_UNAVAILABLE
    expired = evaluate_rollout(inputs(live_ops(SYNTHETIC), audit_refusals=refused, now=EXPIRED_14))
    assert expired.outcome is GateOutcome.STOP
    assert {GateReason.AUDIT_UNAVAILABLE, GateReason.EVIDENCE_EXPIRED} <= expired.reasons


# ---------------------------------------------------------------------------
# The frozen count-based cut.
# ---------------------------------------------------------------------------


def test_no_traffic_waits_for_the_cut_and_stops_at_the_enrollment_cap() -> None:
    early = evaluate_rollout(inputs([], now=READY_14))
    assert early.outcome is GateOutcome.WAIT and early.reasons == {GateReason.AWAITING_CUT}
    assert early.metrics['writes'] == 0
    closed = START + 28 * DAY + timedelta(hours=48)
    assert evaluate_rollout(inputs([], now=closed - timedelta(minutes=1))).outcome is GateOutcome.WAIT
    stopped = evaluate_rollout(inputs([], now=closed))
    assert stopped.outcome is GateOutcome.STOP and stopped.reasons == {GateReason.INSUFFICIENT_SAMPLE}
    writes = next(f for f in stopped.findings if f.metric == 'writes')
    assert (writes.observed, writes.required) == (0, GATE_POLICY.min_writes)
    assert {f.metric for f in stopped.findings} == {'writes', 'matched', 'changes', 'decisive_percent'}


def test_before_fourteen_days_or_the_sweep_allowance_there_is_no_cut() -> None:
    ops = live_ops(SYNTHETIC)
    for now in (START + 13 * DAY, CUT_14 + timedelta(hours=47)):
        decision = evaluate_rollout(inputs(ops, now=now))
        assert decision.outcome is GateOutcome.WAIT and decision.reasons == {GateReason.AWAITING_CUT}
        assert decision.cut is None


def test_the_cut_is_the_first_day_whose_counts_qualify() -> None:
    short = dataclasses.replace(SYNTHETIC, writes=900, linked=500)
    ops = live_ops(short)
    extra = with_live_evidence(build_ops(
        CohortSpec(writes=150, linked=0, matched_wrong=0, matched_useful=0, vetoed_wrong=0, vetoed_useful=0),
        start=CUT_14, span=DAY, prefix='day15',
    ))
    decision = evaluate_rollout(inputs([*ops, *extra], now=CUT_14 + DAY + timedelta(hours=49)))
    assert decision.cut == CUT_14 + DAY
    assert decision.metrics['writes'] == 1050
    _promoted(decision)


def test_no_second_look_after_a_failed_cut() -> None:
    failing = dataclasses.replace(SYNTHETIC, vetoed_wrong=0, vetoed_useful=30, preview_wrong=0, avoided=(0, 0),
                                  lost=(0, 0))
    rescue = with_live_evidence(build_ops(
        CohortSpec(writes=2000, linked=2000, matched_wrong=1000, matched_useful=1000, vetoed_wrong=400,
                   vetoed_useful=0, preview_wrong=20, avoided=(400, 400), project='rescue'),
        start=CUT_14, span=DAY, prefix='rescue',
    ))
    later = CUT_14 + DAY + timedelta(hours=49)
    for frozen in (None, CUT_14):
        decision = evaluate_rollout(inputs([*live_ops(failing), *rescue], now=later, frozen_cut=frozen))
        assert decision.outcome is GateOutcome.STOP and decision.cut == CUT_14
        assert GateReason.DROP_BELOW_FLOOR in decision.reasons


# ---------------------------------------------------------------------------
# Operational health over the decision window.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('health', 'reason'), [
    ({'fail_open': FailOpenCounts(1000, 15)}, None),
    ({'fail_open': FailOpenCounts(1000, 16)}, GateReason.FAIL_OPEN_RISE),
    ({'executed_pairs': 990}, None),
    ({'executed_pairs': 989}, GateReason.COVERAGE),
    ({'reconciled_writes': 990}, None),
    ({'reconciled_writes': 989}, GateReason.RECONCILIATION),
    ({'overdue_repair': 3, 'baseline_overdue_repair_max': 3}, None),
    ({'overdue_repair': 4, 'baseline_overdue_repair_max': 3}, GateReason.REPAIR_BACKLOG),
    ({'sweep_overdue': True}, GateReason.SWEEP_OVERDUE),
    ({'decorated_read_extra_p95_ms': 50.0}, None),
    ({'decorated_read_extra_p95_ms': 50.5}, GateReason.READ_LATENCY),
    ({'add_p95_extra_ms': 100.0}, None),
    ({'add_p95_extra_ms': 100.5}, GateReason.ADD_LATENCY),
])
def test_each_operational_limit_holds_at_its_bound_and_fails_past_it(
    health: dict[str, object], reason: GateReason | None,
) -> None:
    decision = evaluate_rollout(inputs(live_ops(SYNTHETIC), health=dataclasses.replace(HEALTHY, **health)))
    assert decision.reasons == (frozenset() if reason is None else {reason})


@pytest.mark.parametrize(('seconds', 'spend', 'reason'), [
    (10.0, 0.01, None),
    (10.01, 0.005, GateReason.JUDGE_P95),
    (1.0, 0.0101, GateReason.SPEND),
])
def test_judge_p95_and_average_spend_per_write(seconds: float, spend: float, reason: GateReason | None) -> None:
    ops = with_live_evidence(build_ops(SYNTHETIC), seconds=seconds, spend=spend)
    decision = evaluate_rollout(inputs(ops))
    assert decision.reasons == (frozenset() if reason is None else {reason})
    assert decision.metrics['judge_p95_seconds'] == pytest.approx(seconds)


@pytest.mark.parametrize('field', [
    'fail_open', 'baseline_fail_open', 'eligible_pairs', 'journal_writes', 'overdue_repair',
    'baseline_overdue_repair_max', 'sweep_overdue', 'decorated_read_extra_p95_ms', 'add_p95_extra_ms',
])
def test_a_missing_measurement_fails_closed(field: str) -> None:
    decision = evaluate_rollout(inputs(live_ops(SYNTHETIC), health=dataclasses.replace(HEALTHY, **{field: None})))
    assert decision.outcome is GateOutcome.STOP
    assert decision.reasons == {GateReason.MISSING_MEASUREMENT}


def test_an_unmeasured_write_fails_closed_and_unproven_liveness_is_missing_instrumentation() -> None:
    ops = live_ops(SYNTHETIC)
    ops[-1] = dataclasses.replace(ops[-1], cost=None)
    unmeasured = evaluate_rollout(inputs(ops))
    assert unmeasured.reasons == {GateReason.MISSING_MEASUREMENT}
    assert {f.check for f in unmeasured.findings} == {GateReason.JUDGE_P95, GateReason.SPEND}
    blind = evaluate_rollout(inputs(live_ops(SYNTHETIC), liveness=frozenset()))
    assert blind.reasons == {GateReason.MISSING_INSTRUMENTATION}


# ---------------------------------------------------------------------------
# Inert phases.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(('phase', 'reason'), [(Phase.OFF, GateReason.NOT_ARMED), (Phase.STOPPED, GateReason.LATCHED)])
def test_off_and_stopped_epochs_decide_nothing(phase: Phase, reason: GateReason) -> None:
    decision = evaluate_rollout(inputs(live_ops(SYNTHETIC), phase=phase))
    assert decision.outcome is GateOutcome.INERT and decision.target is None
    assert decision.reasons == {reason}


# ---------------------------------------------------------------------------
# Baseline: seven healthy complete days with proven liveness.
# ---------------------------------------------------------------------------

BASELINE_WRITES = CohortSpec(
    writes=500, linked=0, matched_wrong=0, matched_useful=0, vetoed_wrong=0, vetoed_useful=0,
)
DAY_7 = START + 7 * DAY


def _baseline(
    now: datetime, *, liveness: frozenset[Component] = LIVE, health: OperationalHealth = HEALTHY,
    arm: Arm = Arm.SHADOW,
) -> RolloutDecision:
    ops = with_live_evidence(build_ops(dataclasses.replace(BASELINE_WRITES, arm=arm), span=7 * DAY))
    return evaluate_rollout(inputs(ops, phase=Phase.BASELINE, now=now, liveness=liveness, health=health))


def test_baseline_waits_seven_complete_days_then_promotes_to_shadow() -> None:
    early = _baseline(DAY_7 - timedelta(minutes=1))
    assert early.outcome is GateOutcome.WAIT and early.reasons == {GateReason.AWAITING_DAYS}
    decision = _baseline(DAY_7)
    _promoted(decision)
    assert decision.target is Phase.SHADOW
    assert decision.metrics['writes'] == 500
    assert decision.metrics['baseline_fail_open_percent'] == pytest.approx(1.0)



@pytest.mark.parametrize('arm', [Arm.SHADOW, Arm.CONTROL, Arm.TREATED])
def test_the_baseline_window_holds_every_write_whatever_its_arm(arm: Arm) -> None:
    # Baseline has no arms, so the caller's label on a write never hides it.
    decision = _baseline(DAY_7, arm=arm)
    _promoted(decision)
    assert decision.target is Phase.SHADOW
    assert decision.metrics['writes'] == 500

@pytest.mark.parametrize(('liveness', 'health', 'reason'), [
    (LIVE - {Component.SWEEP}, HEALTHY, GateReason.MISSING_INSTRUMENTATION),
    (LIVE, dataclasses.replace(HEALTHY, fail_open=None), GateReason.MISSING_MEASUREMENT),
    (LIVE, dataclasses.replace(HEALTHY, sweep_overdue=True), GateReason.SWEEP_OVERDUE),
])
def test_missing_preflight_evidence_at_seven_days_stops_the_epoch(
    liveness: frozenset[Component], health: OperationalHealth, reason: GateReason,
) -> None:
    decision = _baseline(DAY_7, liveness=liveness, health=health)
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {reason}
    if reason is GateReason.MISSING_INSTRUMENTATION:
        assert decision.findings[0].component is Component.SWEEP


# ---------------------------------------------------------------------------
# Canary: a delivery and safety test of the treated tenth; controls reported apart.
# ---------------------------------------------------------------------------

TREATED = CohortSpec(
    writes=120, linked=60, matched_wrong=20, matched_useful=40, vetoed_wrong=5, vetoed_useful=1,
    preview_wrong=2, preview_useful=1, avoided=(5, 4), lost=(1, 1), distracting=(0, 0), arm=Arm.TREATED,
)
CONTROLS = CohortSpec(
    writes=1000, linked=500, matched_wrong=150, matched_useful=350, vetoed_wrong=0, vetoed_useful=0,
    arm=Arm.CONTROL,
)
CANARY_CUT = START + 7 * DAY


def _canary_ops(treated: CohortSpec = TREATED, *, seconds: float = 1.0, span: timedelta = 7 * DAY) -> list[CohortOp]:
    return [
        *with_live_evidence(build_ops(treated, span=span, prefix='treated'), seconds=seconds),
        *with_live_evidence(build_ops(CONTROLS, span=span, prefix='control')),
    ]


def _canary(ops: list[CohortOp], now: datetime = CANARY_CUT + timedelta(hours=1)) -> RolloutDecision:
    return evaluate_rollout(inputs(ops, phase=Phase.CANARY, now=now))


def test_a_clean_canary_cut_promotes_to_full_and_reports_controls_apart() -> None:
    decision = _canary(_canary_ops())
    _promoted(decision)
    assert decision.target is Phase.FULL and decision.cut == CANARY_CUT
    assert (decision.metrics['treated.writes'], decision.metrics['treated.changes']) == (120, 6)
    assert decision.metrics['treated.previews'] == 3
    assert decision.metrics['control.writes'] == 1000 and decision.metrics['control.changes'] == 0



def test_after_the_canary_cut_controls_are_counted_over_the_same_window_as_treated() -> None:
    late = with_live_evidence(build_ops(
        dataclasses.replace(CONTROLS, writes=50, linked=10, matched_wrong=5, matched_useful=5),
        start=CANARY_CUT, span=timedelta(minutes=30), prefix='late-control',
    ))
    decision = _canary([*_canary_ops(), *late])
    _promoted(decision)
    assert decision.cut == CANARY_CUT and decision.metrics['treated.writes'] == 120
    assert decision.metrics['control.writes'] == 1000 and decision.metrics['control.linked'] == 500


def test_lost_liveness_stops_the_canary_at_once_even_before_its_cut() -> None:
    blind = LIVE - {Component.READERS}
    few = _canary_ops(dataclasses.replace(TREATED, writes=99))
    cases = [
        *((few, now) for now in (START + 10 * DAY, START + 27 * DAY)),
        (_canary_ops(), CANARY_CUT + timedelta(hours=1)),
    ]
    for ops, now in cases:
        decision = evaluate_rollout(inputs(ops, phase=Phase.CANARY, now=now, liveness=blind))
        assert decision.outcome is GateOutcome.STOP
        assert decision.reasons == {GateReason.MISSING_INSTRUMENTATION}
        assert decision.findings[0].component is Component.READERS
        if ops is few:
            assert decision.cut is None


def test_the_canary_waits_for_its_floors_and_stops_at_the_cap() -> None:
    ops = _canary_ops()
    early = _canary(ops, now=CANARY_CUT - timedelta(minutes=1))
    assert early.outcome is GateOutcome.WAIT and early.reasons == {GateReason.AWAITING_CUT}
    few = _canary_ops(dataclasses.replace(TREATED, writes=99))
    assert _canary(few).reasons == {GateReason.AWAITING_CUT}
    closed = _canary(few, now=START + 28 * DAY)
    assert closed.outcome is GateOutcome.STOP and closed.reasons == {GateReason.INSUFFICIENT_SAMPLE}
    assert {f.metric for f in closed.findings} == {'treated.writes'}


def test_cumulative_treated_health_is_enforced_from_twenty_writes() -> None:
    def slow(writes: int) -> list[CohortOp]:
        spec = CohortSpec(writes=writes, linked=0, matched_wrong=0, matched_useful=0, vetoed_wrong=0,
                          vetoed_useful=0, arm=Arm.TREATED)
        return with_live_evidence(build_ops(spec, span=DAY, prefix='treated'), seconds=11.0)

    partial = _canary(slow(19), now=START + 2 * DAY)
    assert partial.outcome is GateOutcome.WAIT and partial.reasons == {GateReason.AWAITING_CUT}
    assert partial.metrics['treated.judge_p95_seconds'] == pytest.approx(11.0)
    enforced = _canary(slow(20), now=START + 2 * DAY)
    assert enforced.outcome is GateOutcome.STOP and enforced.reasons == {GateReason.JUDGE_P95}


@pytest.mark.parametrize(('change', 'reason'), [
    ({'flags': frozenset({OpFlag.CORRECTS})}, GateReason.SAFETY_FAILURE),
    ({'delivered': False}, GateReason.UNDELIVERED_CHANGE),
    ({'duplicate': True}, GateReason.DUPLICATE_STANDALONE),
])
def test_a_treated_safety_delivery_or_duplicate_failure_stops_at_once(
    change: dict[str, object], reason: GateReason,
) -> None:
    ops = _canary_ops()
    first = next(op for op in ops if op.changed and op.arm is Arm.TREATED)
    ops = [dataclasses.replace(op, **change) if op is first else op for op in ops]
    for now in (START + DAY, CANARY_CUT + timedelta(hours=1)):
        decision = _canary(ops, now=now)
        assert decision.outcome is GateOutcome.STOP and decision.reasons == {reason}
        assert decision.findings[0].op_ids == (first.op_id,)


@pytest.mark.parametrize('flag', sorted(frozenset(OpFlag) - PENDING_FLAGS))
def test_every_flag_that_owes_no_evidence_is_a_safety_failure(flag: OpFlag) -> None:
    """Flags are classified fail-closed: one that is not pending blocks, so an added one cannot pass silently."""
    ops = _canary_ops()
    first = next(op for op in ops if op.changed and op.arm is Arm.TREATED)
    ops = [dataclasses.replace(op, flags=frozenset({flag})) if op is first else op for op in ops]
    decision = _canary(ops, now=START + DAY)
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.SAFETY_FAILURE}
    assert decision.findings[0].flag is flag and decision.findings[0].op_ids == (first.op_id,)


def test_canary_clutter_is_judged_per_reader_over_actual_previews() -> None:
    decision = _canary(_canary_ops(dataclasses.replace(TREATED, distracting=(0, 1))))
    assert decision.reasons == {GateReason.CLUTTER_ABOVE_CEILING}
    assert decision.findings[0].reader is ReaderId.ASTRA


def test_an_unaudited_treated_change_waits_then_expires() -> None:
    ops = _canary_ops()
    first = next(op for op in ops if op.changed and op.arm is Arm.TREATED)
    ops = [dataclasses.replace(op, readers={}) if op is first else op for op in ops]
    assert _canary(ops).reasons == {GateReason.AWAITING_EVIDENCE}
    expired = _canary(ops, now=CANARY_CUT + timedelta(hours=73))
    assert expired.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in expired.reasons


@pytest.mark.defect('review:14600:69e8c97efc5d')
def test_a_change_applied_after_the_canary_cut_stays_monitored_in_full() -> None:
    tail_spec = CohortSpec(writes=10, linked=1, matched_wrong=1, matched_useful=0, vetoed_wrong=1,
                           vetoed_useful=0, arm=Arm.TREATED)
    tail = with_live_evidence(build_ops(
        tail_spec, start=CANARY_CUT + timedelta(hours=1), span=timedelta(minutes=10), prefix='tail',
    ))
    late = _changed(tail)[0]
    unaudited = dataclasses.replace(late, readers={}, flags=frozenset({OpFlag.UNRESOLVED}))
    ops = [*_canary_ops(), *(unaudited if op is late else op for op in tail)]
    full_start = CANARY_CUT + timedelta(hours=3)
    # The canary promotes on its cut cohort alone; the later change is FULL's to audit.
    assert _canary(ops, now=full_start).target is Phase.FULL

    def full(full_ops: list[CohortOp], now: datetime) -> RolloutDecision:
        return evaluate_rollout(inputs(full_ops, phase=Phase.FULL, start=full_start, now=now))

    assert full(ops, full_start + DAY).outcome is GateOutcome.CONTINUE
    corrected = [dataclasses.replace(op, flags=frozenset({OpFlag.CORRECTS})) if op is unaudited else op
                 for op in ops]
    harmed = full(corrected, full_start + 5 * DAY)
    assert harmed.outcome is GateOutcome.STOP and harmed.reasons == {GateReason.SAFETY_FAILURE}
    assert harmed.findings[0].op_ids == (late.op_id,)
    expired = full(ops, late.settled_at + GATE_POLICY.evidence_grace + timedelta(hours=1))
    assert expired.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in expired.reasons
    assert expired.findings[0].op_ids == (late.op_id,)


# ---------------------------------------------------------------------------
# Full: cumulative monitoring at each doubling of W, stops on strong deterioration.
# ---------------------------------------------------------------------------

FULL_HEALTHY = CohortSpec(
    writes=1000, linked=400, matched_wrong=100, matched_useful=300, vetoed_wrong=40, vetoed_useful=2,
    preview_wrong=12, preview_useful=0, avoided=(40, 36), lost=(1, 2), distracting=(0, 1), arm=Arm.TREATED,
)
FULL_NOW = START + 15 * DAY


def _full(
    spec: CohortSpec = FULL_HEALTHY, *, ops: list[CohortOp] | None = None, now: datetime = FULL_NOW,
    liveness: frozenset[Component] = LIVE, policy: GatePolicy = GATE_POLICY,
    audit_refusals: Mapping[AuditRefusal, datetime] | None = None,
) -> RolloutDecision:
    full_ops = live_ops(spec) if ops is None else ops
    return evaluate_rollout(
        inputs(full_ops, phase=Phase.FULL, now=now, liveness=liveness, audit_refusals=audit_refusals),
        policy=policy,
    )


def test_healthy_full_monitoring_continues_with_its_first_look() -> None:
    decision = _full()
    assert decision.outcome is GateOutcome.CONTINUE and decision.target is None
    assert decision.reasons == frozenset()
    # Its trailing 24 h are empty: health rates are not judged, and the report says so.
    assert [(n.reason, n.metric) for n in decision.notices] == [(GateReason.SPARSE_DATA, 'window.writes')]
    assert decision.metrics['look'] == 1 and decision.metrics['look.writes'] == 1000
    mean = decision.bounds['mean_avoided']
    assert mean.tail == look_tail(1) and mean.draws == 20_000
    assert mean.bound is not None and mean.bound >= 2
    assert set(decision.bounds) == {
        'mean_avoided', 'lost.opus', 'lost.astra', 'distracting.opus', 'distracting.astra',
    }


@pytest.mark.parametrize(('avoided', 'lost', 'distracting', 'reason', 'reader'), [
    ((10, 9), (1, 2), (0, 1), GateReason.AVOIDANCE_DETERIORATED, None),
    ((40, 15), (1, 25), (0, 1), GateReason.LOSS_DETERIORATED, ReaderId.ASTRA),
    ((40, 36), (1, 2), (0, 9), GateReason.CLUTTER_DETERIORATED, ReaderId.ASTRA),
    ((40, 0), (1, 2), (0, 1), GateReason.READER_NOT_POSITIVE, ReaderId.ASTRA),
])
def test_strong_deterioration_at_a_look_stops(
    avoided: tuple[int, int], lost: tuple[int, int], distracting: tuple[int, int],
    reason: GateReason, reader: ReaderId | None,
) -> None:
    decision = _full(dataclasses.replace(FULL_HEALTHY, avoided=avoided, lost=lost, distracting=distracting))
    assert decision.outcome is GateOutcome.STOP and reason in decision.reasons
    assert next(f for f in decision.findings if f.reason is reason).reader is reader


def test_each_look_covers_exactly_the_first_doubling_of_writes() -> None:
    early = live_ops(dataclasses.replace(FULL_HEALTHY, project='first'))
    late = with_live_evidence(build_ops(
        dataclasses.replace(FULL_HEALTHY, writes=1500, linked=0, matched_wrong=0, matched_useful=0,
                            vetoed_wrong=0, vetoed_useful=0, preview_wrong=0, avoided=(0, 0), lost=(0, 0),
                            distracting=(0, 0), project='later'),
        start=START + 14 * DAY, span=DAY,
    ))
    decision = _full(ops=[*early, *late], now=START + 16 * DAY)
    assert decision.metrics['look'] == 2 and decision.metrics['look.writes'] == 2000
    assert decision.bounds['mean_avoided'].tail == look_tail(2)
    assert decision.metrics['writes'] == 2500


def test_before_a_thousand_writes_there_is_no_look() -> None:
    decision = _full(dataclasses.replace(FULL_HEALTHY, writes=999))
    assert decision.outcome is GateOutcome.CONTINUE and decision.bounds == {}
    assert decision.metrics['look'] == 0


def test_sparse_changes_never_stop_and_alert_at_twenty_eight_days() -> None:
    sparse = dataclasses.replace(FULL_HEALTHY, vetoed_wrong=20, vetoed_useful=0, preview_wrong=5,
                                 avoided=(15, 15), lost=(0, 0), distracting=(0, 0))
    decision = _full(sparse)
    assert decision.outcome is GateOutcome.CONTINUE and decision.reasons == frozenset()
    assert {n.reason for n in decision.notices} == {GateReason.SPARSE_DATA}
    alert = _full(sparse, now=START + 28 * DAY)
    assert {n.reason for n in alert.notices} == {GateReason.SPARSE_DATA, GateReason.SPARSE_ALERT}


def test_a_look_past_the_draw_cap_requires_a_fresh_epoch() -> None:
    policy = dataclasses.replace(GATE_POLICY, first_look_writes=2)
    spec = CohortSpec(writes=1024, linked=0, matched_wrong=0, matched_useful=0, vetoed_wrong=0,
                      vetoed_useful=0, arm=Arm.TREATED)
    decision = _full(spec, policy=policy)
    assert decision.metrics['look'] == 10
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.MONITORING_CAP}


def test_full_stops_at_once_on_safety_and_on_missing_instrumentation() -> None:
    ops = live_ops(dataclasses.replace(FULL_HEALTHY, writes=500, linked=400))
    flagged = [dataclasses.replace(op, flags=frozenset({OpFlag.MISSING_SPAN})) if op is _changed(ops)[0] else op
               for op in ops]
    assert _full(ops=flagged).reasons == {GateReason.SAFETY_FAILURE}
    blind = _full(ops=ops, liveness=LIVE - {Component.PRODUCER})
    assert blind.outcome is GateOutcome.STOP and blind.reasons == {GateReason.MISSING_INSTRUMENTATION}


def test_unresolved_full_evidence_stops_only_after_seventy_two_hours() -> None:
    ops = live_ops(FULL_HEALTHY)
    first = _changed(ops)[0]
    pending = [dataclasses.replace(op, flags=frozenset({OpFlag.UNRESOLVED})) if op is first else op for op in ops]
    young = _full(ops=pending, now=first.settled_at + timedelta(hours=71))
    assert young.outcome is GateOutcome.CONTINUE
    assert GateReason.AWAITING_EVIDENCE in {n.reason for n in young.notices}
    old = _full(ops=pending, now=first.settled_at + timedelta(hours=73))
    assert old.outcome is GateOutcome.STOP
    assert {GateReason.EVIDENCE_EXPIRED, GateReason.UNRESOLVED_EVIDENCE} <= old.reasons


@pytest.mark.defect('review:14600:cabf77c52b40')
def test_full_evidence_reopened_long_after_settling_waits_its_own_grace_then_stops() -> None:
    # An old preview change whose RENDERED answer just went stale (a later
    # sibling changed its worst rendering) owes evidence from that moment on.
    # While young, the look stands it on the answers it last resolved.
    ops = live_ops(FULL_HEALTHY)
    first = next(op for op in _changed(ops) if op.preview)
    stale_at = first.settled_at + 36 * DAY
    reopened = [_reowed(op, stale_at) if op is first else op for op in ops]
    young = _full(ops=reopened, now=stale_at + timedelta(hours=71))
    assert young.outcome is GateOutcome.CONTINUE and young.bounds
    (notice,) = [n for n in young.notices if n.reason is GateReason.REOPENED_EVIDENCE]
    assert notice.op_ids == (first.op_id,)
    assert GateReason.AWAITING_EVIDENCE not in {n.reason for n in young.notices}
    old = _full(ops=reopened, now=stale_at + timedelta(hours=73))
    assert old.outcome is GateOutcome.STOP
    assert {GateReason.EVIDENCE_EXPIRED, GateReason.UNRESOLVED_EVIDENCE} <= old.reasons
    assert all(f.op_ids == (first.op_id,) for f in old.findings)


@pytest.mark.defect('review:14600:eb732ff200ef')
@pytest.mark.parametrize(('field', 'check'), [
    ('delivered', GateReason.UNDELIVERED_CHANGE),
    ('duplicate', GateReason.DUPLICATE_STANDALONE),
])
def test_a_missing_full_measurement_fails_closed_once_its_change_is_due(field: str, check: GateReason) -> None:
    ops = live_ops(FULL_HEALTHY)
    first = _changed(ops)[0]
    unmeasured = [dataclasses.replace(op, **{field: None}) if op.changed else op for op in ops]
    decision = _full(ops=unmeasured)
    assert decision.outcome is GateOutcome.STOP
    assert decision.reasons == {GateReason.MISSING_MEASUREMENT}
    assert {f.check for f in decision.findings} == {check}
    assert all(first.op_id in f.op_ids for f in decision.findings)
    # A change younger than the evidence grace is not scored yet.
    young = [dataclasses.replace(op, **{field: None}) if op is first else op for op in ops]
    not_due = _full(ops=young, now=first.settled_at + timedelta(hours=71))
    assert GateReason.MISSING_MEASUREMENT not in not_due.reasons


def test_trailing_health_is_enforced_only_on_a_hundred_recent_writes() -> None:
    def recent(writes: int) -> list[CohortOp]:
        spec = CohortSpec(writes=writes, linked=0, matched_wrong=0, matched_useful=0, vetoed_wrong=0,
                          vetoed_useful=0, arm=Arm.TREATED)
        return with_live_evidence(build_ops(spec, start=FULL_NOW - DAY + timedelta(minutes=1),
                                            span=DAY - timedelta(minutes=2)), seconds=12.0)

    assert _full(ops=recent(99)).outcome is GateOutcome.CONTINUE
    slow = _full(ops=recent(100))
    assert slow.outcome is GateOutcome.STOP and slow.reasons == {GateReason.JUDGE_P95}


def _recent_full_ops(writes: int) -> list[CohortOp]:
    """*writes* healthy treated standalones, all settled in FULL_NOW's trailing 24 h."""
    spec = CohortSpec(writes=writes, linked=0, matched_wrong=0, matched_useful=0, vetoed_wrong=0,
                      vetoed_useful=0, arm=Arm.TREATED)
    return with_live_evidence(build_ops(spec, start=FULL_NOW - DAY + timedelta(minutes=1),
                                        span=DAY - timedelta(minutes=2)))


@pytest.mark.defect('review:14600:bc67fdc86bec')
def test_a_young_pending_verdict_in_a_dense_full_window_is_owed_not_unmeasured() -> None:
    ops = _recent_full_ops(150)
    first = ops[0]
    pending = _pending_verdict(dataclasses.replace(first, parent_id='parent-pending'))
    ops = [pending if op is first else op for op in ops]
    young = _full(ops=ops)
    assert young.outcome is GateOutcome.CONTINUE and young.reasons == frozenset()
    assert young.metrics['window.judge_p95_seconds'] is not None
    expired = _full(ops=ops, now=pending.settled_at + GATE_POLICY.evidence_grace + timedelta(hours=1))
    assert expired.outcome is GateOutcome.STOP
    assert GateReason.MISSING_MEASUREMENT not in expired.reasons
    (owed,) = [f for f in expired.findings if f.reason is GateReason.PENDING_VERDICT]
    assert owed.op_ids == (pending.op_id,)


@pytest.mark.defect('review:14600:bc67fdc86bec')
def test_a_pending_canary_verdict_before_the_cut_is_not_a_missing_measurement() -> None:
    ops = _canary_ops()
    early = START + 2 * DAY
    kept = next(op for op in ops if op.arm is Arm.TREATED and op.linked and not op.changed and op.settled_at < early)
    ops = [_pending_verdict(op) if op is kept else op for op in ops]
    assert sum(1 for op in ops if op.arm is Arm.TREATED and op.settled_at < early) >= GATE_POLICY.canary_health_from
    decision = _canary(ops, now=early)
    assert decision.outcome is GateOutcome.WAIT and decision.reasons == {GateReason.AWAITING_CUT}


@pytest.mark.defect('review:14600:2b98aae539ac')
@pytest.mark.defect('review:14600:593d81da1c62')
@pytest.mark.defect('review:14760:7b2edad0afad')
@pytest.mark.parametrize(('dense', 'due'), [
    pytest.param(False, True, id='sparse-due'),
    pytest.param(False, False, id='sparse-young'),
    pytest.param(True, False, id='dense-young'),
])
def test_an_unmeasured_write_stops_full_at_once_whatever_its_age_or_window(dense: bool, due: bool) -> None:
    # A lost cost measurement is an integrity failure, not late evidence: it
    # stops the epoch at once, before the write falls due and before the
    # trailing window is judged, however many writes that window holds.
    ops = _recent_full_ops(150) if dense else live_ops(FULL_HEALTHY)
    lost = ops[0] if due else ops[-1]
    ops = [dataclasses.replace(op, cost=None) if op is lost else op for op in ops]
    window = [op for op in ops if op.settled_at > FULL_NOW - GATE_POLICY.health_window]
    assert (len(window) >= GATE_POLICY.health_min_observations) is dense
    assert (lost.settled_at <= FULL_NOW - GATE_POLICY.evidence_grace) is due
    decision = _full(ops=ops)
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.MISSING_MEASUREMENT}
    assert {f.check for f in decision.findings} == {GateReason.JUDGE_P95, GateReason.SPEND}
    assert all(f.op_ids == (lost.op_id,) for f in decision.findings)
    # Both health paths, dense and sparse, report the repair backlog and the
    # sweep's lateness; the stop comes before either runs.
    assert not {'overdue_repair', 'sweep_overdue'} & decision.metrics.keys()
    # Version 4 let the sparse window's young write CONTINUE, so the decision
    # that now stops it must be published under newer rules.
    assert decision.as_record()['policy']['version'] > 4


def _sparse_full(health: OperationalHealth) -> RolloutDecision:
    """FULL_HEALTHY at FULL_NOW, whose trailing 24 h hold no writes, under *health*."""
    return evaluate_rollout(inputs(live_ops(FULL_HEALTHY), phase=Phase.FULL, now=FULL_NOW, health=health))


@pytest.mark.defect('review:14600:2b98aae539ac')
@pytest.mark.parametrize(('field', 'check'), [
    ('fail_open', GateReason.FAIL_OPEN_RISE),
    ('baseline_fail_open', GateReason.FAIL_OPEN_RISE),
    ('eligible_pairs', GateReason.COVERAGE),
    ('executed_pairs', GateReason.COVERAGE),
    ('journal_writes', GateReason.RECONCILIATION),
    ('reconciled_writes', GateReason.RECONCILIATION),
    ('decorated_read_extra_p95_ms', GateReason.READ_LATENCY),
    ('overdue_repair', GateReason.REPAIR_BACKLOG),
    ('baseline_overdue_repair_max', GateReason.REPAIR_BACKLOG),
    ('sweep_overdue', GateReason.SWEEP_OVERDUE),
])
def test_a_missing_health_measurement_stops_full_even_on_a_sparse_window(field: str, check: GateReason) -> None:
    decision = _sparse_full(dataclasses.replace(HEALTHY, **{field: None}))
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.MISSING_MEASUREMENT}
    assert {f.check for f in decision.findings} == {check}


def test_an_unmeasured_full_health_stops_on_a_sparse_window() -> None:
    decision = _sparse_full(OperationalHealth())
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.MISSING_MEASUREMENT}
    assert {f.check for f in decision.findings} == {
        GateReason.FAIL_OPEN_RISE, GateReason.COVERAGE, GateReason.RECONCILIATION,
        GateReason.READ_LATENCY, GateReason.REPAIR_BACKLOG, GateReason.SWEEP_OVERDUE,
    }


@pytest.mark.defect('review:14600:2b98aae539ac')
@pytest.mark.parametrize(('health', 'reason'), [
    ({'sweep_overdue': True}, GateReason.SWEEP_OVERDUE),
    ({'overdue_repair': 50}, GateReason.REPAIR_BACKLOG),
])
def test_a_sampleless_health_fact_stops_full_even_on_a_sparse_window(
    health: dict[str, object], reason: GateReason,
) -> None:
    decision = _sparse_full(dataclasses.replace(HEALTHY, **health))
    assert decision.outcome is GateOutcome.STOP and decision.reasons == {reason}


def test_a_sparse_full_window_skips_only_the_rate_limits_and_says_so() -> None:
    # Rates far past their limits are not judged on a window this small.
    poor = dataclasses.replace(HEALTHY, executed_pairs=500, decorated_read_extra_p95_ms=10_000.0)
    decision = _sparse_full(poor)
    assert decision.outcome is GateOutcome.CONTINUE and decision.reasons == frozenset()
    (sparse,) = [n for n in decision.notices if n.metric == 'window.writes']
    assert sparse.reason is GateReason.SPARSE_DATA
    assert sparse.observed == 0 and sparse.required == GATE_POLICY.health_min_observations


# ---------------------------------------------------------------------------
# Refusals age by their first-seen time; membership is checked on the cohort's own ops.
# ---------------------------------------------------------------------------

DETERIORATED = dataclasses.replace(FULL_HEALTHY, avoided=(10, 9))


def _pending_verdict(op: CohortOp) -> CohortOp:
    """*op* as a linked write whose candidate verdict is still being computed, priced as cohort_ops prices it."""
    return dataclasses.replace(op, action=None, verdict_pending=True, cost=None)


def _first_kept_link(ops: list[CohortOp]) -> CohortOp:
    return next(op for op in ops if op.linked and not op.changed)


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_an_epoch_wide_membership_refusal_never_blinds_full_monitoring() -> None:
    decision = _full(
        DETERIORATED, audit_refusals={AuditRefusal.MEMBERSHIP_INCOMPLETE: FULL_NOW - 400 * DAY},
    )
    assert decision.outcome is GateOutcome.STOP
    assert GateReason.AVOIDANCE_DETERIORATED in decision.reasons
    assert GateReason.AUDIT_UNAVAILABLE not in decision.reasons


@pytest.mark.defect('review:14600:2b877d1bbba5')
@pytest.mark.parametrize('refusal', [AuditRefusal.STORE_UNAVAILABLE, AuditRefusal.LEDGER_UNAVAILABLE])
def test_an_unreadable_full_audit_stops_once_refused_past_the_grace(refusal: AuditRefusal) -> None:
    grace = GATE_POLICY.evidence_grace
    old = _full(DETERIORATED, audit_refusals={refusal: FULL_NOW - grace - timedelta(hours=1)})
    assert old.outcome is GateOutcome.STOP
    assert old.reasons == {GateReason.AUDIT_UNAVAILABLE, GateReason.EVIDENCE_EXPIRED}
    (unavailable,) = [f for f in old.findings if f.reason is GateReason.AUDIT_UNAVAILABLE]
    assert unavailable.refusal is refusal
    young = _full(DETERIORATED, audit_refusals={refusal: FULL_NOW - grace + timedelta(hours=1)})
    assert young.outcome is GateOutcome.CONTINUE and young.reasons == frozenset()
    assert GateReason.AWAITING_EVIDENCE in {n.reason for n in young.notices}
    assert young.bounds == {}


@pytest.mark.defect('review:14600:2b877d1bbba5')
@pytest.mark.defect('review:14600:89bc389d2e50')
@pytest.mark.parametrize('refusal', [AuditRefusal.STORE_UNAVAILABLE, AuditRefusal.LEDGER_UNAVAILABLE])
def test_an_unreadable_canary_audit_stops_past_the_grace_before_any_cut(refusal: AuditRefusal) -> None:
    # Below its floors the canary has no cut yet; the refusal still ages.
    few = _canary_ops(dataclasses.replace(TREATED, writes=99))
    now = START + 10 * DAY
    grace = GATE_POLICY.evidence_grace
    old = evaluate_rollout(
        inputs(few, phase=Phase.CANARY, now=now, audit_refusals={refusal: now - grace - timedelta(hours=1)}),
    )
    assert old.outcome is GateOutcome.STOP and old.cut is None
    assert old.reasons == {GateReason.AUDIT_UNAVAILABLE, GateReason.EVIDENCE_EXPIRED}
    (unavailable,) = [f for f in old.findings if f.reason is GateReason.AUDIT_UNAVAILABLE]
    assert unavailable.refusal is refusal
    young = evaluate_rollout(
        inputs(few, phase=Phase.CANARY, now=now, audit_refusals={refusal: now - grace + timedelta(hours=1)}),
    )
    assert young.outcome is GateOutcome.WAIT and young.reasons == {GateReason.AWAITING_CUT}


@pytest.mark.defect('review:14600:2b877d1bbba5')
@pytest.mark.defect('review:14600:89bc389d2e50')
def test_an_unreadable_shadow_audit_stops_past_the_grace_before_any_cut() -> None:
    now = START + 10 * DAY
    grace = GATE_POLICY.evidence_grace
    refusal = AuditRefusal.STORE_UNAVAILABLE
    old = evaluate_rollout(inputs(live_ops(SYNTHETIC), now=now,
                                  audit_refusals={refusal: now - grace - timedelta(hours=1)}))
    assert old.outcome is GateOutcome.STOP and old.cut is None
    assert old.reasons == {GateReason.AUDIT_UNAVAILABLE, GateReason.EVIDENCE_EXPIRED}
    young = evaluate_rollout(inputs(live_ops(SYNTHETIC), now=now,
                                    audit_refusals={refusal: now - grace + timedelta(hours=1)}))
    assert young.outcome is GateOutcome.WAIT and young.reasons == {GateReason.AWAITING_CUT}


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_pending_verdicts_after_the_shadow_cut_do_not_hold_its_decision() -> None:
    after = build_ops(
        dataclasses.replace(SYNTHETIC, writes=200, linked=100, matched_wrong=50, matched_useful=50,
                            vetoed_wrong=0, vetoed_useful=0, preview_wrong=0, preview_useful=0,
                            avoided=(0, 0), lost=(0, 0), distracting=(0, 0)),
        start=CUT_14, span=DAY, prefix='after',
    )
    after = [_pending_verdict(op) if op.linked else op for op in after]
    assert sum(op.verdict_pending for op in after) == 100
    refused = {AuditRefusal.MEMBERSHIP_INCOMPLETE: CUT_14 - timedelta(hours=1)}
    decision = evaluate_rollout(inputs([*live_ops(SYNTHETIC), *after], now=EXPIRED_14, audit_refusals=refused))
    _promoted(decision)
    assert decision.target is Phase.CANARY and decision.cut == CUT_14


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_a_pending_verdict_inside_the_shadow_cut_waits_then_expires() -> None:
    ops = live_ops(SYNTHETIC)
    kept = _first_kept_link(ops)
    ops = [_pending_verdict(op) if op is kept else op for op in ops]
    waiting = evaluate_rollout(inputs(ops, now=READY_14))
    assert waiting.outcome is GateOutcome.WAIT and waiting.reasons == {GateReason.AWAITING_EVIDENCE}
    assert waiting.findings[0].op_ids == (kept.op_id,)
    expired = evaluate_rollout(inputs(ops, now=EXPIRED_14, frozen_cut=CUT_14))
    assert expired.outcome is GateOutcome.STOP
    assert GateReason.EVIDENCE_EXPIRED in expired.reasons
    (pending,) = [f for f in expired.findings if f.reason is GateReason.PENDING_VERDICT]
    assert pending.op_ids == (kept.op_id,)


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_a_full_pending_verdict_older_than_the_grace_stops() -> None:
    ops = live_ops(FULL_HEALTHY)
    kept = _first_kept_link(ops)
    assert kept.settled_at <= FULL_NOW - GATE_POLICY.evidence_grace
    decision = _full(ops=[_pending_verdict(op) if op is kept else op for op in ops])
    assert decision.outcome is GateOutcome.STOP
    assert {GateReason.EVIDENCE_EXPIRED, GateReason.PENDING_VERDICT} <= decision.reasons
    (pending,) = [f for f in decision.findings if f.reason is GateReason.PENDING_VERDICT]
    assert pending.op_ids == (kept.op_id,)


# ---------------------------------------------------------------------------
# Full: re-owed evidence never defers a look.
# ---------------------------------------------------------------------------


def _reowed(
    op: CohortOp, since: datetime, *, readers: Mapping[ReaderId, ReaderAnswers] | None = None,
) -> CohortOp:
    """*op* as cohort_ops returns it once ε re-opened its answers at *since*."""
    stale = {reader: ReaderAnswers(membership=answers.membership) for reader, answers in op.readers.items()}
    return dataclasses.replace(
        op,
        readers=stale if readers is None else readers,
        flags=op.flags | {OpFlag.UNRESOLVED},
        owed_since=since,
        last_resolved=ResolvedEvidence(readers=op.readers, flags=op.flags),
    )


@pytest.mark.defect('followup:14600:esc-14600-8-s1-look-starvation')
def test_a_young_reowed_op_never_defers_a_deteriorated_look() -> None:
    ops = live_ops(DETERIORATED)
    first = next(op for op in _changed(ops) if op.preview)
    clean = _full(ops=ops)
    assert GateReason.AVOIDANCE_DETERIORATED in clean.reasons

    def reopened(since: datetime) -> RolloutDecision:
        return _full(ops=[_reowed(op, since) if op is first else op for op in ops])

    young = FULL_NOW - timedelta(hours=1)
    scored = reopened(young)
    assert scored.outcome is GateOutcome.STOP and GateReason.AVOIDANCE_DETERIORATED in scored.reasons
    assert dict(scored.bounds) == dict(clean.bounds)
    (notice,) = [n for n in scored.notices if n.reason is GateReason.REOPENED_EVIDENCE]
    assert notice.op_ids == (first.op_id,) and notice.observed == 1
    assert GateReason.AWAITING_EVIDENCE not in {n.reason for n in scored.notices}

    # Evidence never resolved has no earlier answers to stand on: a change that
    # settled inside the grace and that no reader has answered yet still defers
    # the look. The deferred look still names the op it stood on its last answers.
    late = ops[-1]
    assert not late.changed and FULL_NOW - late.settled_at < GATE_POLICY.evidence_grace
    unanswered = dataclasses.replace(
        late, action=ObservedAction.STANDALONE, parent_id=f'parent-{late.op_id}', readers={},
        delivered=True, duplicate=False,
    )
    assert unanswered.owes_evidence and unanswered.owed_since is None
    never = _full(ops=[_reowed(op, young) if op is first else unanswered if op is late else op for op in ops])
    assert never.outcome is GateOutcome.CONTINUE and never.bounds == {}
    notices = {n.reason: n for n in never.notices}
    assert GateReason.AWAITING_EVIDENCE in notices
    assert notices[GateReason.REOPENED_EVIDENCE].op_ids == (first.op_id,)

    # Standing on last answers never masks the deadline.
    old = reopened(FULL_NOW - GATE_POLICY.evidence_grace - timedelta(hours=1))
    assert old.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in old.reasons
    assert old.findings[0].op_ids == (first.op_id,)



def test_a_deferred_full_look_names_the_ops_it_awaits() -> None:
    ops = live_ops(FULL_HEALTHY)
    late, prev = ops[-1], ops[-2]
    for op in (late, prev):
        assert not op.linked and not op.changed
        assert FULL_NOW - op.settled_at < GATE_POLICY.evidence_grace
    # Both readers are missing, so this one op owes two findings.
    unanswered = dataclasses.replace(
        late, action=ObservedAction.STANDALONE, parent_id=f'parent-{late.op_id}', readers={},
        delivered=True, duplicate=False,
    )
    kept = _pending_verdict(dataclasses.replace(prev, parent_id=f'parent-{prev.op_id}'))
    assert unanswered.last_resolved is None and kept.last_resolved is None
    decision = _full(ops=[unanswered if op is late else kept if op is prev else op for op in ops])
    assert decision.outcome is GateOutcome.CONTINUE
    assert decision.reasons == frozenset() and decision.bounds == {}
    (notice,) = [n for n in decision.notices if n.reason is GateReason.AWAITING_EVIDENCE]
    assert notice.op_ids == tuple(sorted({late.op_id, prev.op_id})) and notice.observed == 2
    assert GateReason.REOPENED_EVIDENCE not in {n.reason for n in decision.notices}


def test_a_full_look_deferred_by_a_young_refusal_names_the_refusal() -> None:
    assert _full().bounds, 'premise: without the refusal the look is taken'
    refusal = AuditRefusal.RENDER_UNAVAILABLE
    decision = _full(audit_refusals={refusal: FULL_NOW - timedelta(hours=1)})
    assert decision.outcome is GateOutcome.CONTINUE
    assert decision.reasons == frozenset() and decision.bounds == {}
    notices = {n.reason: n for n in decision.notices}
    # No op is owed, so only the refusal says why the look waits.
    assert notices[GateReason.AWAITING_EVIDENCE].observed == 0
    assert notices[GateReason.AUDIT_UNAVAILABLE].refusal is refusal


def test_a_look_scores_reowed_ops_on_the_answers_they_last_resolved() -> None:
    ops = live_ops(FULL_HEALTHY)
    clean = _full(ops=ops)
    since = FULL_NOW - timedelta(hours=1)
    changed = {op.op_id for op in _changed(ops)}
    decision = _full(ops=[_reowed(op, since, readers={}) if op.changed else op for op in ops])
    assert decision.outcome is GateOutcome.CONTINUE and decision.reasons == frozenset()
    assert dict(decision.metrics) == dict(clean.metrics)
    assert dict(decision.bounds) == dict(clean.bounds)
    (notice,) = [n for n in decision.notices if n.reason is GateReason.REOPENED_EVIDENCE]
    assert set(notice.op_ids) == changed and notice.observed == len(changed)


# ---------------------------------------------------------------------------
# Evidence an erasure took is withdrawn, never owed, and counted in every phase.
# ---------------------------------------------------------------------------


def _erased(op: CohortOp, *, readers: Mapping[ReaderId, ReaderAnswers] | None = None) -> CohortOp:
    """*op* as cohort_ops returns it once an erasure took its pair before its evidence resolved."""
    return dataclasses.replace(
        op,
        readers=op.readers if readers is None else readers,
        flags=op.flags | {OpFlag.UNRESOLVED},
        pair_erased=True,
    )


def _erased_notice(decision: RolloutDecision) -> GateFinding:
    (notice,) = [n for n in decision.notices if n.reason is GateReason.ERASED_EVIDENCE]
    return notice


@pytest.mark.defect('followup:14799:7c1fc3b4e4abf9b9')
def test_a_change_erased_before_its_readers_answer_never_latches_a_full_stop() -> None:
    ops = live_ops(FULL_HEALTHY)
    first = next(op for op in _changed(ops) if op.preview)
    assert first.settled_at == START and FULL_NOW - first.settled_at > GATE_POLICY.evidence_grace
    clean = _full(ops=ops)
    # Premise: unerased, the change owes its readers' answers and its flag past the grace.
    owing = [
        dataclasses.replace(op, readers={}, flags=op.flags | {OpFlag.UNRESOLVED}) if op is first else op
        for op in ops
    ]
    stopped = _full(ops=owing)
    assert stopped.outcome is GateOutcome.STOP
    assert {GateReason.EVIDENCE_EXPIRED, GateReason.MISSING_READER, GateReason.UNRESOLVED_EVIDENCE} <= stopped.reasons
    erased = [_erased(op, readers={}) if op is first else op for op in ops]
    for now in (FULL_NOW, FULL_NOW + 30 * DAY, FULL_NOW + 400 * DAY):
        decision = _full(ops=erased, now=now)
        assert decision.outcome is GateOutcome.CONTINUE and decision.reasons == frozenset(), now
        notice = _erased_notice(decision)
        assert notice.op_ids == (first.op_id,) and notice.observed == 1
        assert GateReason.AWAITING_EVIDENCE not in {n.reason for n in decision.notices}
    # It stays in W: the look is taken over the same writes.
    taken = _full(ops=erased)
    assert taken.bounds
    assert (taken.metrics['writes'], taken.metrics['look.writes']) == (
        clean.metrics['writes'], clean.metrics['look.writes'],
    )
    # It stays in harm, and the stop still says what was withdrawn.
    harmed = _full(ops=[
        _erased(dataclasses.replace(op, flags=op.flags | {OpFlag.CORRECTS}), readers={}) if op is first else op
        for op in ops
    ])
    assert harmed.outcome is GateOutcome.STOP and harmed.reasons == {GateReason.SAFETY_FAILURE}
    assert harmed.findings[0].op_ids == (first.op_id,)
    assert _erased_notice(harmed).op_ids == (first.op_id,)


@pytest.mark.defect('followup:14799:7c1fc3b4e4abf9b9')
def test_an_erased_change_in_the_shadow_cut_neither_waits_nor_expires() -> None:
    ops = live_ops(SYNTHETIC)
    first = _changed(ops)[0]
    # Premise: unerased, its unresolved flag waits, then expires.
    flagged = _replace_first_change(ops, flags=frozenset({OpFlag.UNRESOLVED}))
    assert evaluate_rollout(inputs(flagged)).outcome is GateOutcome.WAIT
    expired = evaluate_rollout(inputs(flagged, now=EXPIRED_14, frozen_cut=CUT_14))
    assert expired.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in expired.reasons
    erased = [_erased(op) if op is first else op for op in ops]
    for now, cut in ((READY_14, None), (EXPIRED_14, CUT_14)):
        clean = evaluate_rollout(inputs(ops, now=now, frozen_cut=cut))
        decision = evaluate_rollout(inputs(erased, now=now, frozen_cut=cut))
        _promoted(decision)
        assert decision.target is Phase.CANARY and decision.cut == CUT_14
        assert dict(decision.metrics) == dict(clean.metrics)
        notice = _erased_notice(decision)
        assert notice.op_ids == (first.op_id,) and notice.observed == 1


@pytest.mark.defect('followup:14799:7c1fc3b4e4abf9b9')
def test_an_erased_treated_change_in_the_canary_cut_neither_waits_nor_expires() -> None:
    ops = _canary_ops()
    first = next(op for op in ops if op.changed and op.arm is Arm.TREATED)
    # Premise: unerased and unaudited, it waits, then expires.
    unaudited = [dataclasses.replace(op, readers={}) if op is first else op for op in ops]
    assert _canary(unaudited).reasons == {GateReason.AWAITING_EVIDENCE}
    expired = _canary(unaudited, now=CANARY_CUT + timedelta(hours=73))
    assert expired.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in expired.reasons
    erased = [_erased(op, readers={}) if op is first else op for op in ops]
    for now in (CANARY_CUT + timedelta(hours=1), CANARY_CUT + timedelta(hours=73)):
        decision = _canary(erased, now=now)
        _promoted(decision)
        assert decision.target is Phase.FULL and decision.cut == CANARY_CUT
        notice = _erased_notice(decision)
        assert notice.op_ids == (first.op_id,) and notice.observed == 1


def test_a_canary_names_its_erased_treated_change_before_its_cut_is_known() -> None:
    ops = _canary_ops()
    first = next(op for op in ops if op.changed and op.arm is Arm.TREATED)
    erased = [_erased(op, readers={}) if op is first else op for op in ops]
    waiting = _canary(erased, now=CANARY_CUT - timedelta(minutes=1))
    assert waiting.outcome is GateOutcome.WAIT and waiting.reasons == {GateReason.AWAITING_CUT}
    assert _erased_notice(waiting).op_ids == (first.op_id,)
    # Its harm stop, before the cut and after it, covers every treated change and says what was withdrawn.
    harmed = [
        _erased(dataclasses.replace(op, flags=op.flags | {OpFlag.CORRECTS}), readers={}) if op is first else op
        for op in ops
    ]
    for now in (START + DAY, CANARY_CUT + timedelta(hours=1)):
        decision = _canary(harmed, now=now)
        assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.SAFETY_FAILURE}, now
        assert decision.findings[0].op_ids == (first.op_id,)
        notice = _erased_notice(decision)
        assert notice.op_ids == (first.op_id,) and notice.observed == 1


def _names_apart(
    decision: RolloutDecision, lead: GateReason, *, other: CohortOp, erased: CohortOp,
) -> None:
    """*decision*'s *lead* finding names only *other*, and its ERASED_EVIDENCE notice only *erased*."""
    (finding,) = [f for f in decision.findings if f.reason is lead]
    assert finding.op_ids == (other.op_id,), decision.findings
    notice = _erased_notice(decision)
    assert notice.op_ids == (erased.op_id,) and notice.observed == 1


def test_a_shadow_cut_owing_other_evidence_names_its_erased_change_while_it_waits_and_when_it_expires() -> None:
    ops = live_ops(SYNTHETIC)
    first, second = _changed(ops)[:2]
    erased = _erased(first)
    owing = dataclasses.replace(second, flags=frozenset({OpFlag.UNRESOLVED}))
    ops = [erased if op is first else owing if op is second else op for op in ops]
    waiting = evaluate_rollout(inputs(ops, now=READY_14))
    assert waiting.outcome is GateOutcome.WAIT and waiting.reasons == {GateReason.AWAITING_EVIDENCE}
    _names_apart(waiting, GateReason.AWAITING_EVIDENCE, other=owing, erased=erased)
    expired = evaluate_rollout(inputs(ops, now=EXPIRED_14, frozen_cut=CUT_14))
    assert expired.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in expired.reasons
    _names_apart(expired, GateReason.EVIDENCE_EXPIRED, other=owing, erased=erased)


def test_a_canary_cut_owing_other_evidence_names_its_erased_change_while_it_waits_and_when_it_expires() -> None:
    ops = _canary_ops()
    first, second = [op for op in ops if op.changed and op.arm is Arm.TREATED][:2]
    erased = _erased(first, readers={})
    owing = dataclasses.replace(second, readers={})
    ops = [erased if op is first else owing if op is second else op for op in ops]
    waiting = _canary(ops)
    assert waiting.outcome is GateOutcome.WAIT and waiting.reasons == {GateReason.AWAITING_EVIDENCE}
    _names_apart(waiting, GateReason.AWAITING_EVIDENCE, other=owing, erased=erased)
    expired = _canary(ops, now=CANARY_CUT + timedelta(hours=73))
    assert expired.outcome is GateOutcome.STOP and GateReason.EVIDENCE_EXPIRED in expired.reasons
    _names_apart(expired, GateReason.EVIDENCE_EXPIRED, other=owing, erased=erased)


@pytest.mark.parametrize(('change', 'lead'), [
    # Another change's evidence, owed past its grace.
    ({'flags': frozenset({OpFlag.UNRESOLVED})}, GateReason.EVIDENCE_EXPIRED),
    # Another due change whose delivery was never checked.
    ({'delivered': None}, GateReason.MISSING_MEASUREMENT),
])
def test_a_full_stop_on_another_change_still_names_the_erased_one(change: dict[str, object], lead: GateReason) -> None:
    ops = live_ops(FULL_HEALTHY)
    first, second = _changed(ops)[:2]
    assert second.settled_at <= FULL_NOW - GATE_POLICY.evidence_grace  # premise: the other change is due
    erased = _erased(first, readers={})
    other = dataclasses.replace(second, **change)
    decision = _full(ops=[erased if op is first else other if op is second else op for op in ops])
    assert decision.outcome is GateOutcome.STOP and lead in decision.reasons
    _names_apart(decision, lead, other=other, erased=erased)


# ---------------------------------------------------------------------------
# Off the serving loop.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_off_loop_evaluation_returns_the_same_decision() -> None:
    rollout_inputs = inputs(live_ops(SYNTHETIC))
    off_loop = await evaluate_rollout_off_loop(rollout_inputs, timeout=math.inf)
    assert off_loop == evaluate_rollout(rollout_inputs)


@pytest.mark.timing(reason='the off-loop deadline expiring is the behaviour under test')
@pytest.mark.asyncio
async def test_an_expired_off_loop_deadline_raises_instead_of_deciding() -> None:
    with pytest.raises(TimeoutError):
        await evaluate_rollout_off_loop(inputs(live_ops(SYNTHETIC)), timeout=0)



#: Run in a child interpreter: awaits an expired off-loop evaluation of 10**12
#: draws, then the default executor's shutdown, which returns only once every
#: worker has finished. argv[1] is this tests directory.
_ABANDONED_WORKER_SCRIPT = """
import asyncio, dataclasses, sys
sys.path.insert(0, sys.argv[1])
from _triage_gate_fixtures import SYNTHETIC, inputs, live_ops
from fused_memory.maintenance.triage_gates import GATE_POLICY, evaluate_rollout_off_loop

async def main():
    endless = dataclasses.replace(GATE_POLICY, decision_draws=10**12)
    try:
        await evaluate_rollout_off_loop(inputs(live_ops(SYNTHETIC)), policy=endless, timeout=0)
    except TimeoutError:
        pass
    else:
        sys.exit('the expired evaluation decided')
    await asyncio.get_running_loop().shutdown_default_executor()

asyncio.run(main())
"""

#: The child's own-time bound: the green path takes about 5 s, and a worker the
#: cancel never reached keeps the child computing until this bound kills it.
_ABANDONED_WORKER_BUDGET_S = 60.0


@pytest.mark.medium
@pytest.mark.timing(reason='the off-loop deadline expiring and its worker stopping is the behaviour under test')
def test_an_expired_off_loop_deadline_stops_its_worker() -> None:
    # A worker the cancel never reached is a non-daemon thread that the
    # interpreter joins at exit, so the scenario runs in a child process that
    # the bound below kills, leaving a prompt failure rather than a hung run.
    try:
        child = run_on_own_time(
            [sys.executable, '-c', _ABANDONED_WORKER_SCRIPT, str(Path(__file__).parent)],
            budget=_ABANDONED_WORKER_BUDGET_S, env=workspace_child_env(),
        )
    except (OwnTimeExceeded, WallLimitExceeded):
        pytest.fail('the abandoned off-loop worker kept computing after its deadline')
    assert child.returncode == 0, child.stderr


def test_cancellation_reaches_the_resampler() -> None:
    with pytest.raises(ResamplingCancelled):
        evaluate_rollout(inputs(live_ops(SYNTHETIC)), cancel=lambda: True)
