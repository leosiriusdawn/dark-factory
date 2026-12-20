"""The rollout gates: one pure versioned evaluation per phase (PRD plans/write-triage-shadow-prd.md §§4–6, leaf ζ).

Every test drives ``maintenance/triage_gates.py::evaluate_rollout`` with
synthetic cohorts from ``tests/_triage_gate_fixtures.py``, including the PRD's
December and November replays, and reads back the decision's outcome, typed
reasons and published values.
"""

from __future__ import annotations

import dataclasses
from datetime import timedelta

import pytest
from _triage_gate_fixtures import (
    AVOIDANCE,
    CUT_14,
    DAY,
    DECEMBER_GUARDED,
    DECEMBER_ORIGINAL,
    EXPIRED_14,
    HEALTHY,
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

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit import AuditRefusal, OpFlag
from fused_memory.maintenance.triage_cohort import (
    CohortOp,
    FailOpenCounts,
    OperationalHealth,
    ReaderAnswers,
)
from fused_memory.maintenance.triage_gates import (
    GATE_POLICY,
    GateOutcome,
    GateReason,
    RolloutDecision,
    evaluate_rollout,
)
from fused_memory.maintenance.triage_readers import Clutter, ReaderId
from fused_memory.services.triage_evidence import FrozenReport, Phase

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
    decision = evaluate_rollout(inputs([*ops, *late], now=EXPIRED_14 - timedelta(hours=2)))
    _promoted(decision)
    assert decision.metrics['writes'] == 1000


@pytest.mark.parametrize('refusal', [AuditRefusal.DRIFT_POLICY, AuditRefusal.RENDERER_DRIFT,
                                     AuditRefusal.DRIFT_ADJUDICATOR, AuditRefusal.DRIFT_QUESTIONS])
def test_drift_stops_at_once(refusal: AuditRefusal) -> None:
    for now in (START + 3 * DAY, READY_14):
        decision = evaluate_rollout(inputs(live_ops(SYNTHETIC), now=now, audit_refusals=frozenset({refusal})))
        assert decision.outcome is GateOutcome.STOP and decision.reasons == {GateReason.DRIFT}


def test_an_unreadable_audit_waits_then_blocks() -> None:
    refused = frozenset({AuditRefusal.STORE_UNAVAILABLE})
    waiting = evaluate_rollout(inputs(live_ops(SYNTHETIC), audit_refusals=refused))
    assert waiting.outcome is GateOutcome.WAIT and waiting.reasons == {GateReason.AWAITING_EVIDENCE}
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
