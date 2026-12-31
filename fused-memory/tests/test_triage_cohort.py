"""What one rollout evaluation reads, built from ε's audit and β's trials (PRD plans/write-triage-shadow-prd.md §§1, 4, 6; leaf ζ).

Exercises fused_memory/maintenance/triage_cohort.py over real frozen records of
the audit (``maintenance/triage_audit.py::AuditSnapshot``) and the rollout
store (``services/triage_evidence.py::EvaluatedTrial``).
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import tracemalloc
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from _triage_gate_fixtures import START, CohortSpec, build_ops, with_live_evidence
from _triage_gate_fixtures import inputs as gate_inputs

from fused_memory.maintenance.link_heal import Verdict
from fused_memory.maintenance.triage_audit import (
    AuditExpectations,
    AuditRefusal,
    AuditSnapshot,
    ControlSampler,
    MemberRole,
    OpAudit,
    OpFlag,
    reader_lineage,
)
from fused_memory.maintenance.triage_cohort import (
    BASELINE_PRICE,
    MISSING_USAGE_INPUT_TOKENS,
    MISSING_USAGE_OUTPUT_TOKENS,
    Arm,
    CohortOp,
    Component,
    FailOpenCounts,
    OperationalHealth,
    ReaderAnswers,
    ResolvedEvidence,
    RolloutInputs,
    WriteCost,
    cohort_ops,
    reader_answers,
    write_cost,
)
from fused_memory.maintenance.triage_gates import GateReason, evaluate_rollout
from fused_memory.maintenance.triage_readers import Clutter, Question, ReaderId
from fused_memory.maintenance.triage_sweep_evidence import (
    AdjudicatorFingerprint,
    BaselineLink,
    SweepMatch,
    SweepRating,
)
from fused_memory.services.triage_evidence import (
    EvaluatedTrial,
    Phase,
    SeparationCheck,
    TrialEvidence,
    TrialKey,
    TrialPair,
    TrialRecord,
    TrialState,
    WorkPriority,
    WorkState,
)
from fused_memory.services.triage_observation import (
    JudgeAttempt,
    JudgeMeasurement,
    ObservedAction,
    ObservedCallerControl,
    ObservedCheck,
    ObservedKeepReason,
    ObservedOutcome,
    ShadowVerdict,
    TargetState,
    TrialMeasures,
)

T0 = datetime(2026, 12, 1, tzinfo=UTC)
#: When the cohort tests' evaluation runs.
NOW = T0 + timedelta(days=1)
PROJECT = 'dark_factory'
POLICY = hashlib.sha256(b'gate test policy').hexdigest()


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _measures(*, attempts: tuple[JudgeAttempt, ...] = (), elapsed: float = 0.9, **overrides: Any) -> TrialMeasures:
    fields: dict[str, Any] = {
        'category': 'procedural_knowledge',
        'caller_controls': frozenset(),
        'outcome': ObservedOutcome.AMENDED,
        'canonical_id': 'mem-parent',
        'source_id': 'mem-parent',
        'hoisted': False,
        'similarity': 0.81,
        't_high': 0.92,
        't_low': 0.70,
        'fail_open_stage': None,
        'attach_refusals': frozenset(),
        'judge': JudgeMeasurement(
            judge_called=bool(attempts), budget_seconds=8.0, elapsed_seconds=elapsed, attempts=attempts,
        ),
        'target_state': TargetState.READ,
        'child_sha256': _sha('child'),
        'settings_digest': 'a' * 64,
        'judge_model': 'gpt-judge-test',
        'agent_id': None,
    }
    fields.update(overrides)
    return TrialMeasures(**fields)


def _verdict(action: ObservedAction, *, seconds: float = 2.5, spend: float = 0.003, bound: bool = False) -> ShadowVerdict:
    keep = action is ObservedAction.KEEP
    return ShadowVerdict(
        action=action,
        keep_reason=ObservedKeepReason.CHECK_KEPT if keep else None,
        keep_check=ObservedCheck.SHARED_CLAIM if keep else None,
        critical_path_seconds=seconds,
        spend_usd=spend,
        spend_is_bound=bound,
        policy_digest=POLICY,
    )


def _pair(write_key: str) -> TrialPair:
    return TrialPair(
        f'parent-{write_key}', _sha(f'parent text {write_key}'), _sha(f'child text {write_key}'), 'parent', 'child',
    )


def _trial(
    write_key: str,
    *,
    minute: int = 0,
    linked: bool = True,
    action: ObservedAction | None = ObservedAction.KEEP,
    measures: TrialMeasures | None = None,
    work: WorkState = WorkState.DONE,
    linked_parent_id: str | None = None,
    related_earlier_id: str | None = None,
    purged: bool = False,
    erased: bool = False,
    check: SeparationCheck | None = None,
) -> EvaluatedTrial:
    settled = T0 + timedelta(minutes=minute)
    record = TrialRecord(
        key=TrialKey(write_key, 1),
        epoch_id='epoch-1',
        phase_version=2,
        write_op_id=f'op-{write_key}',
        project_id=PROJECT,
        bucket=17,
        priority=WorkPriority.LIVE,
        state=TrialState.SETTLED,
        work=work,
        offered_at=settled - timedelta(seconds=1),
        settled_at=settled,
        stored_id=f'mem-{write_key}',
        parent_id=f'parent-{write_key}',
        parent_sha256=_sha(f'parent text {write_key}'),
        child_sha256=_sha(f'child text {write_key}'),
        linked_parent_id=linked_parent_id or (f'parent-{write_key}' if linked else None),
        related_earlier_id=related_earlier_id,
    )
    return EvaluatedTrial(
        evidence=TrialEvidence(
            record=record,
            measures=_measures() if measures is None else measures,
            verdict=None if action is None else _verdict(action),
            check=check,
        ),
        pair=None if purged or erased else _pair(write_key),
        pair_erased=erased,
    )


def _link(trial: EvaluatedTrial) -> BaselineLink:
    record = trial.evidence.record
    assert record.stored_id and record.parent_id and record.child_sha256 and record.parent_sha256
    return BaselineLink(PROJECT, record.stored_id, record.parent_id, record.child_sha256, record.parent_sha256)


def _answer(reading: dict[str, Any] | None, *, stale: bool = False) -> dict[str, Any]:
    return {'reading': reading, 'fault': None if reading else 'malformed', 'stale': stale}


def _op_audit(trial: EvaluatedTrial, readings: dict[ReaderId, dict[Question, Any]], *,
              flags: frozenset[OpFlag] = frozenset()) -> OpAudit:
    record, verdict = trial.evidence.record, trial.evidence.verdict
    return OpAudit(
        key=record.key,
        role=MemberRole.CHANGED,
        project_id=record.project_id,
        child_id=record.stored_id,
        parent_id=record.parent_id,
        action=None if verdict is None else verdict.action,
        items={},
        readings=readings,
        sweep=None,
        rendering=None,
        flags=flags,
    )


def _snapshot(ops: tuple[OpAudit, ...], matches: tuple[SweepMatch, ...]) -> AuditSnapshot:
    return AuditSnapshot(
        epoch_id='epoch-1',
        phase='shadow',
        policy_digest=POLICY,
        taken_at=T0 + timedelta(days=20),
        expected=AuditExpectations(
            policy_digest=POLICY,
            adjudicator=AdjudicatorFingerprint('claude-sweep-test', 'b' * 64),
            renderer_version=1,
            questions_digest='c' * 64,
            sampler=ControlSampler(seed=3),
        ),
        refusals=frozenset(),
        membership=None,
        ops=ops,
        sweep_matches=matches,
        repair_backlog={},
        lineage=reader_lineage(),
        queue={},
    )


# ---------------------------------------------------------------------------
# reader_answers
# ---------------------------------------------------------------------------


def test_each_reader_answer_is_its_membership_verdict_and_its_own_preview_word() -> None:
    trial = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW)
    previews = [
        {'source_id': 'mem-sibling', 'clutter': 'USEFUL'},
        {'source_id': 'mem-w1', 'clutter': 'DISTRACTING'},
    ]
    op = _op_audit(trial, {
        ReaderId.OPUS: {
            Question.MEMBERSHIP: _answer({'verdict': 'RELATED'}),
            Question.RENDERED: _answer({'missing_detail': 'NO', 'previews': previews}),
        },
        ReaderId.ASTRA: {
            Question.MEMBERSHIP: _answer({'verdict': 'EXTENDS'}),
            Question.RENDERED: _answer({'missing_detail': 'NO', 'previews': previews[:1]}),
        },
    })
    answers = reader_answers(op)
    assert answers[ReaderId.OPUS] == ReaderAnswers(membership=Verdict.RELATED, clutter=Clutter.DISTRACTING)
    assert answers[ReaderId.OPUS].avoided and not answers[ReaderId.OPUS].lost
    # Astra's worst rendering did not show this op's own preview: unresolved, never USEFUL.
    assert answers[ReaderId.ASTRA] == ReaderAnswers(membership=Verdict.EXTENDS, clutter=None)
    assert answers[ReaderId.ASTRA].lost and not answers[ReaderId.ASTRA].avoided


@pytest.mark.parametrize('answer', [
    None,
    _answer({'verdict': 'RELATED'}, stale=True),
    _answer(None),
    _answer({'verdict': 'MAYBE'}),
])
def test_an_absent_stale_faulted_or_unreadable_answer_is_unresolved(answer: dict[str, Any] | None) -> None:
    trial = _trial('w1', action=ObservedAction.STANDALONE)
    op = _op_audit(trial, {ReaderId.OPUS: {Question.MEMBERSHIP: answer}})
    answers = reader_answers(op)
    assert answers[ReaderId.OPUS] == ReaderAnswers()
    assert answers[ReaderId.ASTRA] == ReaderAnswers()


def test_an_unclear_membership_is_neither_avoided_nor_lost() -> None:
    unclear = ReaderAnswers(membership=Verdict.UNCLEAR)
    assert not unclear.avoided and not unclear.lost and unclear.answered


# ---------------------------------------------------------------------------
# write_cost
# ---------------------------------------------------------------------------


def test_baseline_attempts_are_priced_at_the_frozen_rates_and_missing_usage_is_bounded() -> None:
    measures = _measures(elapsed=1.4, attempts=(
        JudgeAttempt(0.4, None, None, None, 'InternalServerError'),
        JudgeAttempt(0.9, 1000, 200, 50, None),
    ))
    cost = write_cost(measures, _verdict(ObservedAction.KEEP, seconds=2.5, spend=0.003), candidate_due=True)
    assert cost is not None
    bound = BASELINE_PRICE.usd(MISSING_USAGE_INPUT_TOKENS, MISSING_USAGE_OUTPUT_TOKENS)
    assert cost.spend_usd == pytest.approx(bound + 0.002 + 0.002 + 0.003)
    assert cost.spend_is_bound
    assert (cost.judge_seconds, cost.extra_seconds, cost.total_seconds) == (1.4, 2.5, pytest.approx(3.9))


def test_a_write_the_candidate_never_saw_adds_nothing_and_a_missing_due_verdict_is_unmeasured() -> None:
    measures = _measures(attempts=(JudgeAttempt(0.5, 1000, 100, None, None),), elapsed=0.5)
    free = write_cost(measures, None, candidate_due=False)
    assert free is not None
    assert (free.judge_seconds, free.extra_seconds, free.spend_is_bound) == (0.5, 0.0, False)
    assert free.spend_usd == pytest.approx(0.003)
    assert write_cost(measures, None, candidate_due=True) is None
    assert write_cost(None, _verdict(ObservedAction.KEEP), candidate_due=True) is None


# ---------------------------------------------------------------------------
# cohort_ops
# ---------------------------------------------------------------------------


def test_cohort_ops_count_every_comparable_write_and_attach_link_sweep_and_audit() -> None:
    kept = _trial('kept', minute=1)
    changed = _trial('changed', minute=2, action=ObservedAction.STANDALONE_WITH_PREVIEW)
    unmatched = _trial('unmatched', minute=3)
    standalone = _trial('standalone', minute=4, linked=False, action=None)
    excluded = _trial(
        'excluded', minute=5,
        measures=_measures(caller_controls=frozenset({ObservedCallerControl.OWNS_ATTACH_KEYS})),
    )
    audit = _op_audit(
        changed,
        {ReaderId.OPUS: {Question.MEMBERSHIP: _answer({'verdict': 'UNRELATED'})}},
        flags=frozenset({OpFlag.UNRESOLVED}),
    )
    snapshot = _snapshot((audit,), (
        SweepMatch(_link(kept), SweepRating.WRONG, examination_id=4),
        SweepMatch(_link(changed), SweepRating.USEFUL, examination_id=5),
    ))
    ops = cohort_ops(snapshot, [kept, changed, unmatched, standalone, excluded], arm_of=lambda record: Arm.SHADOW, now=NOW)
    by_id = {op.op_id: op for op in ops}
    assert set(by_id) == {'kept/1', 'changed/1', 'unmatched/1', 'standalone/1'}
    assert by_id['kept/1'].sweep is SweepRating.WRONG and by_id['kept/1'].matched
    assert by_id['kept/1'].parent_id == 'parent-kept' and not by_id['kept/1'].changed
    assert by_id['changed/1'].changed and by_id['changed/1'].preview
    assert by_id['changed/1'].readers[ReaderId.OPUS].membership is Verdict.UNRELATED
    assert by_id['changed/1'].flags == frozenset({OpFlag.UNRESOLVED})
    assert by_id['unmatched/1'].sweep is SweepRating.MISSING and not by_id['unmatched/1'].matched
    alone = by_id['standalone/1']
    assert alone.parent_id is None and alone.sweep is None and not alone.linked
    assert alone.cluster == (PROJECT, 'standalone/1')
    assert alone.cost is not None and alone.cost.extra_seconds == 0.0
    assert by_id['kept/1'].cluster == (PROJECT, 'parent-kept')
    assert all(op.arm is Arm.SHADOW and op.settled_at.tzinfo is not None for op in ops)


@pytest.mark.defect('review:14600:90e6c694d871')
def test_a_link_whose_candidate_never_ran_is_priced_baseline_only_and_only_a_pending_one_is_unmeasured() -> None:
    attempts = (JudgeAttempt(0.5, 1000, 100, None, None),)
    shed = _trial('shed', minute=1, action=None, work=WorkState.SHED, measures=_measures(attempts=attempts, elapsed=0.5))
    erased = _trial('erased', minute=2, action=None, measures=_measures(attempts=attempts, elapsed=0.5))
    pending = _trial('pending', minute=3, action=None, work=WorkState.PENDING)
    snapshot = _snapshot((), tuple(
        SweepMatch(_link(trial), SweepRating.WRONG, examination_id=i) for i, trial in enumerate((shed, erased, pending))
    ))
    by_id = {op.op_id: op for op in cohort_ops(snapshot, [shed, erased, pending], arm_of=lambda _: Arm.SHADOW, now=NOW)}
    for op_id in ('shed/1', 'erased/1'):
        op = by_id[op_id]
        assert op.linked and op.matched and not op.verdict_pending
        assert op.cost is not None
        assert (op.cost.judge_seconds, op.cost.extra_seconds, op.cost.spend_is_bound) == (0.5, 0.0, False)
        assert op.cost.spend_usd == pytest.approx(0.003)
    assert by_id['pending/1'].verdict_pending and by_id['pending/1'].cost is None


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_a_linked_write_whose_verdict_is_still_being_computed_is_pending() -> None:
    pending = _trial('pending', minute=1, action=None, work=WorkState.PENDING)
    done = _trial('done', minute=2, action=None)
    unlinked = _trial('unlinked', minute=3, linked=False, action=None, work=WorkState.PENDING)
    snapshot = _snapshot((), (SweepMatch(_link(pending), SweepRating.WRONG, examination_id=1),))
    by_id = {op.op_id: op for op in cohort_ops(snapshot, [pending, done, unlinked], arm_of=lambda _: Arm.SHADOW, now=NOW)}
    assert by_id['pending/1'].verdict_pending and by_id['pending/1'].linked
    assert not by_id['done/1'].verdict_pending
    assert not by_id['unlinked/1'].verdict_pending
    assert by_id['pending/1'].as_record()['verdict_pending'] is True


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_an_unhashed_link_counts_in_l_but_never_in_m() -> None:
    trial = _trial('unhashed', action=None, linked_parent_id='parent-elsewhere')
    record = trial.evidence.record
    assert record.linked_parent_id != record.parent_id
    snapshot = _snapshot((), (SweepMatch(_link(_trial('unhashed')), SweepRating.WRONG, examination_id=1),))
    (op,) = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.SHADOW, now=NOW)
    assert op.linked and not op.matched and not op.changed
    assert op.parent_id == 'parent-elsewhere'
    assert op.sweep is SweepRating.MISSING
    assert op.cost is not None and op.cost.extra_seconds == 0.0


def test_an_unhashed_link_with_pending_work_owes_no_verdict() -> None:
    # The candidate is due only on a hashed link, so an unhashed one is never owed a verdict.
    trial = _trial('unhashed', action=None, work=WorkState.PENDING, linked_parent_id='parent-elsewhere')
    snapshot = _snapshot((), ())
    (op,) = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.SHADOW, now=NOW)
    assert op.linked and op.parent_id == 'parent-elsewhere' and op.sweep is SweepRating.MISSING
    assert not op.verdict_pending and not op.owes_evidence
    assert op.cost is not None and op.cost.extra_seconds == 0.0


# ---------------------------------------------------------------------------
# CohortOp and RolloutInputs
# ---------------------------------------------------------------------------


@pytest.mark.defect('review:14600:cabf77c52b40')
def test_a_purged_op_keeps_the_answers_it_had_resolved_instead_of_owing_them_forever() -> None:
    # What ε reports once a preview change's pair text is purged: its RENDERED
    # answer is stale for good, and UNRESOLVED is raised on it.
    trial = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW, purged=True)
    assert trial.pair is None
    stale = _answer({'missing_detail': 'NO', 'previews': [{'source_id': 'mem-w1', 'clutter': 'USEFUL'}]}, stale=True)
    readings = {
        reader: {Question.MEMBERSHIP: _answer({'verdict': 'RELATED'}), Question.RENDERED: stale}
        for reader in ReaderId
    }
    audit = _op_audit(trial, readings, flags=frozenset({OpFlag.UNRESOLVED, OpFlag.CORRECTS}))
    snapshot = _snapshot((audit,), (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),))
    reopened, = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    assert OpFlag.UNRESOLVED in reopened.flags
    assert all(reopened.answers(reader).clutter is None for reader in ReaderId)
    resolved = {reader: ReaderAnswers(membership=Verdict.RELATED, clutter=Clutter.USEFUL) for reader in ReaderId}
    kept = dataclasses.replace(reopened, readers=resolved, flags=frozenset())
    op, = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.TREATED, now=NOW, prior={kept.op_id: kept})
    assert dict(op.readers) == resolved
    # Only the flags a purge re-opens are dropped; a fact ε still reads stays.
    assert op.flags == {OpFlag.CORRECTS}


def test_while_the_pair_text_exists_the_current_answers_stand_over_a_prior_ones() -> None:
    trial = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW)
    fresh = {
        reader: {
            Question.MEMBERSHIP: _answer({'verdict': 'SAME'}),
            Question.RENDERED: _answer({'missing_detail': 'NO', 'previews': [{'source_id': 'mem-w1', 'clutter': 'DISTRACTING'}]}),
        }
        for reader in ReaderId
    }
    snapshot = _snapshot((_op_audit(trial, fresh),), (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),))
    current, = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    resolved = {reader: ReaderAnswers(membership=Verdict.RELATED, clutter=Clutter.USEFUL) for reader in ReaderId}
    kept = dataclasses.replace(current, readers=resolved)
    op, = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.TREATED, now=NOW, prior={kept.op_id: kept})
    assert all(op.answers(reader) == ReaderAnswers(Verdict.SAME, Clutter.DISTRACTING) for reader in ReaderId)


def _owing_preview() -> tuple[EvaluatedTrial, AuditSnapshot, AuditSnapshot]:
    """A preview change whose pair text exists, with the snapshot where its readers answered and the one where they still owe."""
    trial = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW)
    answered = {
        reader: {
            Question.MEMBERSHIP: _answer({'verdict': 'RELATED'}),
            Question.RENDERED: _answer({'missing_detail': 'NO', 'previews': [{'source_id': 'mem-w1', 'clutter': 'USEFUL'}]}),
        }
        for reader in ReaderId
    }
    matches = (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),)
    return trial, _snapshot((_op_audit(trial, answered),), matches), _snapshot((), matches)


def test_owed_evidence_has_one_definition_on_the_op() -> None:
    assert not _op('k', parent_id='p1').owes_evidence
    assert _op('k', parent_id='p1', verdict_pending=True).owes_evidence
    change = _op('c', parent_id='p1', action=ObservedAction.STANDALONE_WITH_PREVIEW)
    assert change.missing_readers == tuple(ReaderId) and change.owes_evidence
    full = {reader: ReaderAnswers(membership=Verdict.RELATED, clutter=Clutter.USEFUL) for reader in ReaderId}
    answered = dataclasses.replace(change, readers=full)
    assert answered.missing_readers == () and not answered.owes_evidence
    flagged = dataclasses.replace(answered, flags=frozenset({OpFlag.OVERDUE, OpFlag.CORRECTS}))
    assert flagged.pending_flags == {OpFlag.OVERDUE} and flagged.owes_evidence
    # An erasure withdraws whatever the change still owed, and names it as withdrawn.
    erased = dataclasses.replace(change, pair_erased=True)
    assert erased.missing_readers == () and not erased.owes_evidence and erased.evidence_withdrawn
    erased_flagged = dataclasses.replace(flagged, pair_erased=True)
    assert erased_flagged.pending_flags == frozenset() and not erased_flagged.owes_evidence
    assert erased_flagged.evidence_withdrawn
    assert not dataclasses.replace(answered, pair_erased=True).evidence_withdrawn
    assert not change.evidence_withdrawn
    # Resolved evidence owes nothing and has nothing an erasure withdrew.
    assert answered.evidence_resolved and dataclasses.replace(answered, pair_erased=True).evidence_resolved
    assert not change.evidence_resolved and not flagged.evidence_resolved and not erased.evidence_resolved
    with pytest.raises(ValueError, match="'x'.*erase"):
        _op('x', parent_id='p1', verdict_pending=True, pair_erased=True)


@pytest.mark.defect('review:14600:cabf77c52b40')
def test_owed_since_is_derived_from_the_op_the_previous_evaluation_returned() -> None:
    trial, answered, owing = _owing_preview()
    first, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    assert first.owes_evidence and first.owed_since is None  # never seen: owed since it settled
    clear, = cohort_ops(answered, [trial], arm_of=lambda _: Arm.TREATED, now=NOW, prior={first.op_id: first})
    assert not clear.owes_evidence and clear.owed_since is None
    later = NOW + timedelta(days=36)
    reopened, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=later, prior={clear.op_id: clear})
    assert reopened.owed_since == later and reopened.owed_from == later
    still, = cohort_ops(
        owing, [trial], arm_of=lambda _: Arm.TREATED, now=later + timedelta(days=2), prior={reopened.op_id: reopened},
    )
    assert still.owed_since == later


@pytest.mark.defect('review:14600:cabf77c52b40')
@pytest.mark.defect('review:14600:d5d1d6720a44')
def test_an_op_reopened_and_then_purged_keeps_the_answers_it_last_resolved() -> None:
    # A sibling lands on the parent, so ε marks the preview's RENDERED answer
    # stale; an evaluation sees it owing; then the pair is purged before ε re-asks.
    trial, answered, owing = _owing_preview()
    clear, = cohort_ops(answered, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    assert not clear.owes_evidence and clear.last_resolved is None
    stale_at = NOW + timedelta(days=34)
    reopened, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=stale_at, prior={clear.op_id: clear})
    assert reopened.owes_evidence and reopened.owed_since == stale_at
    assert reopened.last_resolved is not None and dict(reopened.last_resolved.readers) == dict(clear.readers)
    held, = cohort_ops(
        owing, [trial], arm_of=lambda _: Arm.TREATED, now=stale_at + timedelta(hours=1),
        prior={reopened.op_id: reopened},
    )
    assert held.last_resolved == reopened.last_resolved  # carried through every owing evaluation
    purged = dataclasses.replace(trial, pair=None)
    flagged = _snapshot(
        (_op_audit(purged, {}, flags=frozenset({OpFlag.UNRESOLVED, OpFlag.CORRECTS})),),
        (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),),
    )
    for days in (35, 65):
        op, = cohort_ops(
            flagged, [purged], arm_of=lambda _: Arm.TREATED, now=NOW + timedelta(days=days),
            prior={held.op_id: held},
        )
        assert not op.owes_evidence and op.owed_since is None and op.last_resolved is None
        assert dict(op.readers) == dict(clear.readers)
        assert op.flags == {OpFlag.CORRECTS}
        held = op


def test_an_op_on_its_last_resolved_answers_keeps_every_fact_that_owes_nothing() -> None:
    trial, answered, owing = _owing_preview()
    clear, = cohort_ops(answered, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    stale_at = NOW + timedelta(days=34)
    reopened, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=stale_at, prior={clear.op_id: clear})
    assert reopened.owes_evidence and reopened.last_resolved is not None
    restored = reopened.on_last_resolved()
    assert dict(restored.readers) == dict(clear.readers)
    assert not restored.owes_evidence
    assert restored.owed_since is None and restored.last_resolved is None
    assert (restored.op_id, restored.settled_at, restored.action) == (
        reopened.op_id, reopened.settled_at, reopened.action,
    )
    harmed = dataclasses.replace(reopened, flags=frozenset({OpFlag.UNRESOLVED, OpFlag.CORRECTS}))
    assert harmed.on_last_resolved().flags == clear.flags | {OpFlag.CORRECTS}
    first, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    assert first.last_resolved is None and first.on_last_resolved() == first
    assert clear.on_last_resolved() == clear


@pytest.mark.defect('followup:14799:7c1fc3b4e4abf9b9')
def test_a_change_erased_before_its_readers_answer_owes_nothing_and_is_counted() -> None:
    trial = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW)
    matches = (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),)
    first, = cohort_ops(_snapshot((), matches), [trial], arm_of=lambda _: Arm.TREATED, now=T0 + timedelta(minutes=30))
    assert first.owes_evidence  # premise: its readers have not answered yet
    erased = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW, erased=True)
    assert erased.pair is None and erased.pair_erased
    # What ε reports once the pair is gone: only Opus had answered MEMBERSHIP,
    # and UNRESOLVED is raised beside a harm fact.
    audit = _op_audit(
        erased, {ReaderId.OPUS: {Question.MEMBERSHIP: _answer({'verdict': 'RELATED'})}},
        flags=frozenset({OpFlag.UNRESOLVED, OpFlag.CORRECTS}),
    )
    snapshot = _snapshot((audit,), matches)
    held = first
    for at in (T0 + timedelta(hours=1), T0 + timedelta(hours=24), T0 + timedelta(days=30)):
        op, = cohort_ops(snapshot, [erased], arm_of=lambda _: Arm.TREATED, now=at, prior={held.op_id: held})
        assert not op.owes_evidence
        assert op.missing_readers == () and op.pending_flags == frozenset()
        assert op.owed_since is None and op.last_resolved is None
        assert op.pair_erased and op.evidence_withdrawn
        assert op.changed and op.preview  # it stays in W
        assert op.readers[ReaderId.OPUS].membership is Verdict.RELATED  # ε's current answers stand
        assert OpFlag.CORRECTS in op.flags  # harm facts are kept
        held = op
    # A purge is not an erasure: never-resolved evidence stays owed.
    purged = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW, purged=True)
    still, = cohort_ops(
        snapshot, [purged], arm_of=lambda _: Arm.TREATED, now=T0 + timedelta(days=30), prior={first.op_id: first},
    )
    assert still.owes_evidence and not still.evidence_withdrawn


@pytest.mark.defect('review:14801:b33ab57b32ed')
def test_an_erased_change_takes_the_answers_its_readers_give_at_each_evaluation() -> None:
    def evaluate(snapshot: AuditSnapshot, trial: EvaluatedTrial, at: datetime, before: CohortOp | None = None) -> CohortOp:
        prior = {} if before is None else {before.op_id: before}
        op, = cohort_ops(snapshot, [trial], arm_of=lambda _: Arm.TREATED, now=at, prior=prior)
        return op

    unresolved = frozenset({OpFlag.UNRESOLVED})
    # A preview change erased before its readers' answers reached the snapshot:
    # ε first reports it blind (its audit ledger unreadable), then with the
    # membership readings recorded before the erasure.
    trial = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW, erased=True)
    matches = (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),)
    blind = _snapshot((_op_audit(trial, {}, flags=unresolved),), matches)
    extends = {reader: {Question.MEMBERSHIP: _answer({'verdict': 'EXTENDS'})} for reader in ReaderId}
    seen = _snapshot((_op_audit(trial, extends, flags=unresolved),), matches)
    first = evaluate(blind, trial, T0 + timedelta(hours=1))
    assert all(first.answers(reader) == ReaderAnswers() for reader in ReaderId)  # premise: no answers yet
    assert first.evidence_withdrawn and not first.owes_evidence
    second = evaluate(seen, trial, T0 + timedelta(hours=2), first)
    # Withdrawn evidence was never resolved, so it never freezes the answers ε gives now.
    assert all(second.answers(reader).membership is Verdict.EXTENDS for reader in ReaderId)
    assert dict(second.readers) == dict(evaluate(seen, trial, T0 + timedelta(hours=2)).readers)
    assert second.last_resolved is None
    assert second.evidence_withdrawn  # the preview's clutter word is still missing
    assert not second.owes_evidence
    # Positive control: an erased change whose readers once answered in full
    # stands on those answers when ε reports it blind again.
    plain = _trial('w2', action=ObservedAction.STANDALONE, erased=True)
    plain_matches = (SweepMatch(_link(plain), SweepRating.WRONG, examination_id=2),)
    plain_blind = _snapshot((_op_audit(plain, {}, flags=unresolved),), plain_matches)
    related = {reader: {Question.MEMBERSHIP: _answer({'verdict': 'RELATED'})} for reader in ReaderId}
    plain_seen = _snapshot((_op_audit(plain, related),), plain_matches)
    unanswered = evaluate(plain_blind, plain, T0 + timedelta(hours=1))
    assert unanswered.evidence_withdrawn
    answered = evaluate(plain_seen, plain, T0 + timedelta(hours=2), unanswered)
    assert all(answered.answers(reader).membership is Verdict.RELATED for reader in ReaderId)
    assert not answered.evidence_withdrawn and not answered.owes_evidence
    again = evaluate(plain_blind, plain, T0 + timedelta(hours=3), answered)
    assert dict(again.readers) == dict(answered.readers)
    assert not again.evidence_withdrawn
    assert OpFlag.UNRESOLVED not in again.flags


@pytest.mark.defect('review:14801:b33ab57b32ed')
def test_evidence_an_erasure_withdrew_never_restarts_the_owed_clock() -> None:
    # A prior evaluation that found the change's evidence withdrawn never
    # resolved it, so an op that owes evidence after it owes from settling,
    # with no last resolved answers, just as if that evaluation never ran.
    erased = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW, erased=True)
    matches = (SweepMatch(_link(erased), SweepRating.WRONG, examination_id=1),)
    withdrawn, = cohort_ops(_snapshot((), matches), [erased], arm_of=lambda _: Arm.TREATED, now=T0 + timedelta(hours=1))
    assert withdrawn.evidence_withdrawn and not withdrawn.evidence_resolved  # premise
    owing = _trial('w1', action=ObservedAction.STANDALONE_WITH_PREVIEW)
    op, = cohort_ops(
        _snapshot((), matches), [owing], arm_of=lambda _: Arm.TREATED, now=T0 + timedelta(hours=2),
        prior={withdrawn.op_id: withdrawn},
    )
    assert op.owes_evidence and op.owed_since is None and op.last_resolved is None
    assert op.owed_from == op.settled_at


def test_an_erased_change_that_once_resolved_stands_on_those_answers() -> None:
    trial, answered, owing = _owing_preview()
    clear, = cohort_ops(answered, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    stale_at = NOW + timedelta(days=2)
    reopened, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=stale_at, prior={clear.op_id: clear})
    assert reopened.owes_evidence and reopened.last_resolved is not None
    erased = dataclasses.replace(trial, pair=None, pair_erased=True)
    flagged = _snapshot(
        (_op_audit(erased, {}, flags=frozenset({OpFlag.UNRESOLVED})),),
        (SweepMatch(_link(trial), SweepRating.WRONG, examination_id=1),),
    )
    op, = cohort_ops(
        flagged, [erased], arm_of=lambda _: Arm.TREATED, now=stale_at + timedelta(hours=1),
        prior={reopened.op_id: reopened},
    )
    assert not op.owes_evidence and op.pair_erased
    assert dict(op.readers) == dict(clear.readers)
    # Its evidence was resolved in full, so nothing was withdrawn.
    assert not op.evidence_withdrawn


def test_an_op_never_found_owing_nothing_still_owes_once_purged() -> None:
    trial, _answered, owing = _owing_preview()
    first, = cohort_ops(owing, [trial], arm_of=lambda _: Arm.TREATED, now=NOW)
    purged = dataclasses.replace(trial, pair=None)
    op, = cohort_ops(owing, [purged], arm_of=lambda _: Arm.TREATED, now=NOW + timedelta(days=36), prior={first.op_id: first})
    assert op.owes_evidence and op.owed_since is None and op.last_resolved is None


def test_only_an_op_that_owes_evidence_carries_earlier_resolved_evidence() -> None:
    answered = _op('c', parent_id='p1', action=ObservedAction.STANDALONE, readers={
        reader: ReaderAnswers(membership=Verdict.RELATED) for reader in ReaderId
    })
    with pytest.raises(ValueError, match='owes nothing'):
        dataclasses.replace(answered, last_resolved=ResolvedEvidence())
    owing = dataclasses.replace(
        answered, readers={}, owed_since=T0, last_resolved=ResolvedEvidence(readers=answered.readers),
    )
    assert owing.as_record()['last_resolved']['readers']['opus'] == {'membership': 'RELATED', 'clutter': None}


def test_an_op_is_reowed_from_a_later_time_only_with_the_answers_it_last_resolved() -> None:
    reopened = _reopened('c', T0)
    with pytest.raises(ValueError, match='owed_since=.*last_resolved=None'):
        dataclasses.replace(reopened, last_resolved=None)
    with pytest.raises(ValueError, match='owed_since=None with last_resolved='):
        dataclasses.replace(reopened, owed_since=None)
    with pytest.raises(ValueError, match="'o1' carries owed_since"):
        _op('o1', owed_since=T0)


@pytest.mark.defect('review:14600:cabf77c52b40')
def test_owed_evidence_is_owed_from_settling_unless_it_was_reopened_later() -> None:
    settled = _op('o1').settled_at
    assert _op('o1').owed_from == settled
    later = settled + timedelta(days=36)
    assert _reopened('o1', later).owed_from == later
    with pytest.raises(ValueError, match='before it settled'):
        _reopened('o1', settled - timedelta(seconds=1))
    with pytest.raises(ValueError, match='owed_since'):
        _reopened('o1', datetime(2026, 1, 1))


def _op(op_id: str, **fields: Any) -> CohortOp:
    return CohortOp(op_id=op_id, project_id=PROJECT, settled_at=T0, arm=Arm.SHADOW, **fields)


def _reopened(op_id: str, owed_since: datetime) -> CohortOp:
    """A change whose answers re-opened at *owed_since*, carrying the answers it last resolved."""
    answers = {reader: ReaderAnswers(membership=Verdict.RELATED) for reader in ReaderId}
    return _op(
        op_id, parent_id='p1', action=ObservedAction.STANDALONE, owed_since=owed_since,
        last_resolved=ResolvedEvidence(readers=answers),
    )


# ---------------------------------------------------------------------------
# Duplicate and delivery, from the separation's recorded check and its receipt
# ---------------------------------------------------------------------------


def _derived(trial: EvaluatedTrial, arm: Arm = Arm.TREATED) -> CohortOp:
    (op,) = cohort_ops(_snapshot((), ()), [trial], arm_of=lambda _record: arm, now=NOW)
    return op


def _delivered(trial: EvaluatedTrial, arm: Arm = Arm.TREATED) -> bool | None:
    return _derived(trial, arm).delivered


def _check(*, duplicate: bool = False, readable: bool | None = True) -> SeparationCheck:
    return SeparationCheck(duplicate=duplicate, readable=readable, checked_at=NOW)


@pytest.mark.parametrize(('action', 'reference', 'linked_parent', 'delivered'), [
    (ObservedAction.STANDALONE, None, None, True),
    (ObservedAction.STANDALONE_WITH_PREVIEW, 'parent-w', None, True),
    (ObservedAction.STANDALONE_WITH_PREVIEW, None, None, False),
    (ObservedAction.STANDALONE_WITH_PREVIEW, 'parent-other', None, False),
    (ObservedAction.STANDALONE, 'parent-w', None, False),
    # The write fell back to its baseline amendment: the receipt linked the pair's parent.
    (ObservedAction.STANDALONE, None, 'parent-w', False),
    (ObservedAction.STANDALONE_WITH_PREVIEW, 'parent-w', 'parent-w', False),
])
def test_a_treated_separation_a_read_shows_is_delivered_exactly_as_its_receipt_shows(
    action: ObservedAction, reference: str | None, linked_parent: str | None, delivered: bool,
) -> None:
    trial = _trial(
        'w', linked=linked_parent is not None, linked_parent_id=linked_parent,
        action=action, related_earlier_id=reference, check=_check(),
    )
    assert _delivered(trial) is delivered


def test_a_receipt_that_refutes_delivery_needs_no_check() -> None:
    trial = _trial('w', linked=False, action=ObservedAction.STANDALONE_WITH_PREVIEW, related_earlier_id=None)

    assert _delivered(trial) is False


@pytest.mark.parametrize(('check', 'delivered'), [
    (None, None), (_check(readable=True), True), (_check(readable=False), False),
])
def test_a_receipt_that_agrees_waits_for_a_read_to_show_it(check: SeparationCheck | None, delivered: bool | None) -> None:
    trial = _trial('w', linked=False, action=ObservedAction.STANDALONE, check=check)

    assert _delivered(trial) is delivered


@pytest.mark.parametrize('arm', list(Arm))
@pytest.mark.parametrize('duplicate', [False, True])
def test_a_separations_duplicate_is_its_checks_answer_in_any_arm(arm: Arm, duplicate: bool) -> None:
    linked = arm is not Arm.TREATED
    trial = _trial('w', linked=linked, action=ObservedAction.STANDALONE, check=_check(duplicate=duplicate))

    assert _derived(trial, arm).duplicate is duplicate


def test_a_duplicate_is_unknown_without_a_check_and_for_a_kept_write() -> None:
    assert _derived(_trial('w', action=ObservedAction.STANDALONE), Arm.SHADOW).duplicate is None
    assert _derived(_trial('w', action=ObservedAction.KEEP, check=_check()), Arm.SHADOW).duplicate is None


@pytest.mark.parametrize(('arm', 'action'), [
    (Arm.TREATED, ObservedAction.KEEP),
    (Arm.SHADOW, ObservedAction.STANDALONE),
    (Arm.CONTROL, ObservedAction.STANDALONE_WITH_PREVIEW),
])
def test_delivery_stays_unknown_off_a_treated_separation(arm: Arm, action: ObservedAction) -> None:
    linked = action is ObservedAction.KEEP
    assert _delivered(_trial('w', linked=linked, action=action, check=_check()), arm) is None


_CLEAN_CHECK = _check()


def _derived_canary(
    undelivered: str | None = None, *, check: SeparationCheck | None = _CLEAN_CHECK,
) -> tuple[list[CohortOp], str]:
    """A canary cohort whose treated changes carry what cohort_ops derives from standalone receipts and *check*."""
    treated = CohortSpec(
        writes=120, linked=60, matched_wrong=20, matched_useful=40, vetoed_wrong=5, vetoed_useful=1,
        preview_wrong=2, preview_useful=1, avoided=(5, 4), lost=(1, 1), distracting=(0, 0), arm=Arm.TREATED,
    )
    controls = CohortSpec(
        writes=1000, linked=500, matched_wrong=150, matched_useful=350, vetoed_wrong=0, vetoed_useful=0,
        arm=Arm.CONTROL,
    )
    ops = [
        *with_live_evidence(build_ops(treated, span=7 * timedelta(days=1), prefix='treated')),
        *with_live_evidence(build_ops(controls, span=7 * timedelta(days=1), prefix='control')),
    ]
    first = ''
    derived: list[CohortOp] = []
    for op in ops:
        if op.arm is Arm.TREATED and op.changed:
            first = first or op.op_id
            preview = op.action is ObservedAction.STANDALONE_WITH_PREVIEW
            reference = f'parent-{op.op_id}' if preview else None
            if op.op_id == undelivered:
                reference = 'parent-elsewhere' if preview else 'parent-unasked'
            found = _derived(_trial(
                op.op_id, linked=False, action=op.action, related_earlier_id=reference, check=check,
            ))
            op = dataclasses.replace(op, delivered=found.delivered, duplicate=found.duplicate)
        derived.append(op)
    return derived, first


_CHECKED_REASONS = (GateReason.DUPLICATE_STANDALONE, GateReason.UNDELIVERED_CHANGE)


def _check_findings(ops: list[CohortOp]) -> list[Any]:
    """The canary decision's findings about a duplicate or a delivery."""
    decision = evaluate_rollout(gate_inputs(ops, phase=Phase.CANARY, now=START + timedelta(days=7, hours=1)))
    return [
        finding for finding in decision.findings
        if any(reason in (finding.reason, finding.check) for reason in _CHECKED_REASONS)
    ]


def test_a_canary_whose_treated_changes_were_checked_raises_no_finding_about_them() -> None:
    ops, _ = _derived_canary()
    assert all(op.delivered is True for op in ops if op.arm is Arm.TREATED and op.changed)
    assert _check_findings(ops) == []


def test_a_canary_whose_treated_changes_were_never_checked_is_missing_both_measurements() -> None:
    ops, _ = _derived_canary(check=None)

    assert {(finding.reason, finding.check) for finding in _check_findings(ops)} == {
        (GateReason.MISSING_MEASUREMENT, reason) for reason in _CHECKED_REASONS
    }


def test_an_undelivered_treated_change_is_harm_naming_its_op() -> None:
    _, first = _derived_canary()
    ops, _ = _derived_canary(undelivered=first)
    (finding,) = _check_findings(ops)
    assert finding.reason is GateReason.UNDELIVERED_CHANGE
    assert finding.op_ids == (first,)


def test_a_change_without_the_parent_it_separates_from_is_refused() -> None:
    with pytest.raises(ValueError, match='parent'):
        _op('x', action=ObservedAction.STANDALONE)
    with pytest.raises(ValueError, match='sweep'):
        _op('x', sweep=SweepRating.WRONG)
    with pytest.raises(ValueError, match='timezone'):
        CohortOp(op_id='x', project_id=PROJECT, settled_at=datetime(2026, 12, 1), arm=Arm.SHADOW)


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_a_pending_verdict_needs_a_parent_and_no_action() -> None:
    with pytest.raises(ValueError, match='pending'):
        _op('x', parent_id='p1', action=ObservedAction.KEEP, verdict_pending=True)
    with pytest.raises(ValueError, match='pending'):
        _op('x', verdict_pending=True)
    assert _op('x', parent_id='p1', verdict_pending=True).verdict_pending


def _inputs(ops: tuple[CohortOp, ...], **fields: Any) -> RolloutInputs:
    return RolloutInputs(
        epoch_id='epoch-1', phase=Phase.SHADOW, phase_started_at=T0, now=T0 + timedelta(days=20), ops=ops,
        **fields,
    )


def test_the_inputs_digest_is_blind_to_op_order_and_moves_with_any_fact() -> None:
    ops = (
        _op('a', parent_id='p1', sweep=SweepRating.WRONG, action=ObservedAction.STANDALONE,
            readers={ReaderId.OPUS: ReaderAnswers(Verdict.RELATED)}),
        _op('b', parent_id='p2', sweep=SweepRating.USEFUL, action=ObservedAction.KEEP),
    )
    health = OperationalHealth(fail_open=FailOpenCounts(attempts=10, fail_opens=1))
    base = _inputs(ops, health=health, liveness=frozenset({Component.PRODUCER}))
    assert base.digest() == _inputs(ops[::-1], health=health, liveness=frozenset({Component.PRODUCER})).digest()
    changed_reader = dataclasses.replace(ops[0], readers={ReaderId.OPUS: ReaderAnswers(Verdict.SAME)})
    variants = [
        _inputs((changed_reader, ops[1]), health=health, liveness=frozenset({Component.PRODUCER})),
        _inputs(ops, health=OperationalHealth(), liveness=frozenset({Component.PRODUCER})),
        _inputs(ops, health=health),
        dataclasses.replace(base, frozen_cut=T0 + timedelta(days=14)),
    ]
    assert len({base.digest(), *(variant.digest() for variant in variants)}) == 1 + len(variants)
    record = base.as_record()
    assert record['ops'][0]['op_id'] == 'a' and record['phase'] == 'shadow'



def _canonical_digest(inputs: RolloutInputs) -> str:
    """The published definition: sha256 over the canonical JSON of the whole record."""
    canonical = json.dumps(inputs.as_record(), sort_keys=True, ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def test_the_inputs_digest_is_the_sha256_of_the_canonical_record() -> None:
    answered = {reader: ReaderAnswers(Verdict.RELATED, Clutter.USEFUL) for reader in ReaderId}
    accented = dataclasses.replace(_op('é-1', parent_id='p1', readers=answered), project_id='projet-é')
    several = _inputs(
        (
            accented,
            _op('b', parent_id='p2', sweep=SweepRating.WRONG, action=ObservedAction.STANDALONE),
            _op('c', parent_id='p3', verdict_pending=True),
        ),
        audit_refusals={AuditRefusal.STORE_UNAVAILABLE: T0 + timedelta(days=2)},
        frozen_cut=T0 + timedelta(days=14),
        liveness=frozenset({Component.PRODUCER, Component.READERS}),
    )
    for inputs in (_inputs(()), _inputs((_op('a', parent_id='p1'),)), several):
        assert inputs.digest() == _canonical_digest(inputs)


def test_the_inputs_digest_never_holds_the_whole_canonical_record() -> None:
    answered = {reader: ReaderAnswers(Verdict.RELATED, Clutter.USEFUL) for reader in ReaderId}
    cost = WriteCost(judge_seconds=1.25, extra_seconds=2.5, spend_usd=0.0125, spend_is_bound=False)
    inputs = _inputs(tuple(
        _op(f'op-{i:05d}', parent_id=f'parent-{i}', sweep=SweepRating.USEFUL, readers=answered, cost=cost)
        for i in range(5000)
    ))
    size = len(json.dumps(inputs.as_record(), sort_keys=True, ensure_ascii=False, separators=(',', ':')))
    started = not tracemalloc.is_tracing()
    if started:
        tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        # Tracing may already be on, holding everything alive (this inputs
        # included), so bound only what digest() allocates above that.
        baseline, _ = tracemalloc.get_traced_memory()
        inputs.digest()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        if started:
            tracemalloc.stop()
    assert peak - baseline < size // 10


def test_inputs_refuse_duplicate_ops_and_naive_times() -> None:
    op = _op('a')
    with pytest.raises(ValueError, match='duplicate'):
        _inputs((op, op))
    with pytest.raises(ValueError, match='timezone'):
        RolloutInputs(epoch_id='e', phase=Phase.SHADOW, phase_started_at=T0, now=datetime(2026, 12, 20))
    with pytest.raises(ValueError, match='fail_opens'):
        FailOpenCounts(attempts=1, fail_opens=2)


@pytest.mark.defect('review:14600:7883b1140bfd')
def test_an_op_cannot_owe_evidence_since_after_now() -> None:
    now = T0 + timedelta(days=20)
    with pytest.raises(ValueError, match='after now'):
        _inputs((_reopened('a', now + timedelta(seconds=1)),))
    assert _inputs((_reopened('a', now),)).ops[0].owed_since == now


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_refusal_first_seen_times_are_aware_and_not_in_the_future() -> None:
    now = T0 + timedelta(days=20)
    with pytest.raises(ValueError, match='timezone'):
        _inputs((), audit_refusals={AuditRefusal.STORE_UNAVAILABLE: datetime(2026, 12, 10)})
    with pytest.raises(ValueError, match='after now'):
        _inputs((), audit_refusals={AuditRefusal.STORE_UNAVAILABLE: now + timedelta(seconds=1)})
    refused = _inputs((), audit_refusals={AuditRefusal.STORE_UNAVAILABLE: now})
    assert refused.as_record()['audit_refusals'] == {'store_unavailable': now.isoformat()}


@pytest.mark.defect('review:14600:2b877d1bbba5')
def test_the_digest_moves_with_a_first_seen_time_and_a_pending_verdict() -> None:
    seen = T0 + timedelta(days=10)
    op = _op('a', parent_id='p1')
    base = _inputs((op,), audit_refusals={AuditRefusal.STORE_UNAVAILABLE: seen})
    later = _inputs((op,), audit_refusals={AuditRefusal.STORE_UNAVAILABLE: seen + timedelta(hours=1)})
    pending = _inputs(
        (dataclasses.replace(op, verdict_pending=True),), audit_refusals={AuditRefusal.STORE_UNAVAILABLE: seen},
    )
    assert len({base.digest(), later.digest(), pending.digest()}) == 3


# ---------------------------------------------------------------------------
# CohortOp record codec
# ---------------------------------------------------------------------------

#: An owing preview change that sets every field a separation can carry.
OWING = dataclasses.replace(_op(
    'c1', parent_id='p1', sweep=SweepRating.WRONG, action=ObservedAction.STANDALONE_WITH_PREVIEW,
    readers={
        ReaderId.OPUS: ReaderAnswers(Verdict.RELATED, Clutter.DISTRACTING),
        ReaderId.ASTRA: ReaderAnswers(Verdict.EXTENDS),
    },
    flags=frozenset({OpFlag.OVERDUE, OpFlag.CORRECTS}),
    cost=WriteCost(judge_seconds=1.25, extra_seconds=2.5, spend_usd=0.0125, spend_is_bound=True),
    delivered=True, duplicate=False, near_duplicate=True,
    owed_since=T0 + timedelta(days=3, microseconds=7),
    last_resolved=ResolvedEvidence(
        readers={reader: ReaderAnswers(Verdict.RELATED, Clutter.USEFUL) for reader in ReaderId},
        flags=frozenset({OpFlag.CORRECTS}),
    ),
), arm=Arm.TREATED)
#: A linked write whose verdict is still pending, which forbids an action.
PENDING = _op(
    'v1', parent_id='p2', sweep=SweepRating.USEFUL, verdict_pending=True,
    owed_since=T0 + timedelta(hours=5), last_resolved=ResolvedEvidence(flags=frozenset({OpFlag.CONFLICT})),
)
#: A change whose pair text an erasure took while its evidence was still owed.
ERASED = _op(
    'e1', parent_id='p3', action=ObservedAction.STANDALONE, flags=frozenset({OpFlag.UNRESOLVED}), pair_erased=True,
)
CODEC_OPS = (OWING, PENDING, ERASED, _op('k'))


def _default(item: dataclasses.Field[Any]) -> Any:
    if item.default is not dataclasses.MISSING:
        return item.default
    assert item.default_factory is not dataclasses.MISSING
    return item.default_factory()


#: Every record class the CohortOp codec decodes, nested ones included.
CODEC_RECORDS = (CohortOp, ReaderAnswers, ResolvedEvidence, WriteCost)


def _reachable(value: Any) -> list[Any]:
    """*value* and every record instance nested in it, through fields and mapping values."""
    if isinstance(value, Mapping):
        return [found for item in value.values() for found in _reachable(item)]
    if not dataclasses.is_dataclass(value):
        return []
    nested = [found for item in dataclasses.fields(value) for found in _reachable(getattr(value, item.name))]
    return [value, *nested]


def test_every_codec_record_field_survives_a_json_round_trip() -> None:
    instances = [found for op in CODEC_OPS for found in _reachable(op)]
    left_at_default = [
        f'{cls.__name__}.{item.name}'
        for cls in CODEC_RECORDS
        for item in dataclasses.fields(cls)
        if item.default is not dataclasses.MISSING or item.default_factory is not dataclasses.MISSING
        if all(getattr(found, item.name) == _default(item) for found in instances if type(found) is cls)
    ]
    assert left_at_default == [], 'a fixture must set every defaultable record field away from its default'
    assert {type(found) for found in instances} == set(CODEC_RECORDS)
    for op in CODEC_OPS:
        record = op.as_record()
        assert CohortOp.from_record(json.loads(json.dumps(record))) == op
        assert CohortOp.from_record(record).as_record() == record


def _owing_record() -> dict[str, Any]:
    return json.loads(json.dumps(OWING.as_record()))


def _with(**changes: Any) -> Any:
    def mutate(record: dict[str, Any]) -> Any:
        record.update(changes)
        return record
    return mutate


def _without(key: str) -> Any:
    def mutate(record: dict[str, Any]) -> Any:
        del record[key]
        return record
    return mutate


def _with_opus(**changes: Any) -> Any:
    def mutate(record: dict[str, Any]) -> Any:
        record['readers']['opus'].update(changes)
        return record
    return mutate


def _with_last_resolved(**changes: Any) -> Any:
    def mutate(record: dict[str, Any]) -> Any:
        record['last_resolved'].update(changes)
        return record
    return mutate


@pytest.mark.parametrize(('mutate', 'match'), [
    pytest.param(_with(extra=1), 'extra', id='unknown-key'),
    pytest.param(_without('owed_since'), 'owed_since', id='missing-key'),
    pytest.param(lambda record: list(record.items()), 'CohortOp', id='not-a-mapping'),
    pytest.param(_with(arm='bogus'), 'arm', id='arm'),
    pytest.param(_with(sweep='bogus'), 'sweep', id='sweep'),
    pytest.param(_with(action='bogus'), 'action', id='action'),
    pytest.param(_with(flags='overdue'), 'flags', id='flags-bare-string'),
    pytest.param(_with(flags=['bogus']), 'flags', id='flags-unknown'),
    pytest.param(_with(flags=['corrects', 'bogus']), r'^flags\[1\] is a OpFlag', id='flags-item-indexed'),
    pytest.param(
        _with(readers={'gpt': {'membership': None, 'clutter': None}}), r"^readers key is a ReaderId; got 'gpt'",
        id='unknown-reader',
    ),
    pytest.param(_with(readers=[]), r'^readers is a mapping', id='readers-not-a-mapping'),
    pytest.param(_with_opus(membership='MAYBE'), r'^readers\[opus\]\.membership is a Verdict', id='membership'),
    pytest.param(_with_opus(clutter='LOUD'), r'^readers\[opus\]\.clutter', id='clutter'),
    pytest.param(_with_opus(confidence=0.9), r'record at readers\[opus\] .*confidence', id='reader-extra-key'),
    pytest.param(_with(settled_at=5), 'settled_at', id='settled-at-number'),
    pytest.param(_with(settled_at='yesterday'), 'settled_at', id='settled-at-unparseable'),
    pytest.param(_with(settled_at='2026-12-01T00:00:00'), 'settled_at', id='settled-at-naive'),
    pytest.param(_with(owed_since='2026-12-04T00:00:00'), 'owed_since', id='owed-since-naive'),
    pytest.param(_with(verdict_pending=1), 'verdict_pending', id='verdict-pending-int'),
    pytest.param(_with(pair_erased=1), 'pair_erased', id='pair-erased-int'),
    pytest.param(_with(delivered='true'), 'delivered', id='delivered-str'),
    pytest.param(_with(op_id=7), 'op_id', id='op-id-int'),
    pytest.param(_with(parent_id=['p1']), 'parent_id', id='parent-id-list'),
    pytest.param(_with_last_resolved(stale=True), r'record at last_resolved .*stale', id='last-resolved-extra-key'),
    pytest.param(_with_last_resolved(flags=['bogus']), r'^last_resolved\.flags\[0\] is a OpFlag', id='lr-flags'),
    pytest.param(
        lambda record: record['last_resolved']['readers']['astra'].update(membership='MAYBE') or record,
        r'^last_resolved\.readers\[astra\]\.membership is a Verdict', id='lr-reader-membership',
    ),
    pytest.param(_with(last_resolved=None), 'last_resolved', id='broken-invariant'),
])
def test_a_malformed_cohort_op_record_is_refused_naming_the_field(mutate: Any, match: str) -> None:
    with pytest.raises(ValueError, match=match):
        CohortOp.from_record(mutate(_owing_record()))


VALID_COST: dict[str, Any] = {'judge_seconds': 1.0, 'extra_seconds': 0.5, 'spend_usd': 0.01, 'spend_is_bound': False}


@pytest.mark.parametrize(('name', 'bad'), [
    pytest.param('spend_usd', -0.01, id='negative-spend'),
    pytest.param('judge_seconds', float('nan'), id='nan-seconds'),
    pytest.param('extra_seconds', float('inf'), id='infinite-seconds'),
    pytest.param('judge_seconds', True, id='bool-amount'),
    pytest.param('spend_usd', '0.3', id='str-amount'),
    pytest.param('spend_is_bound', 1, id='int-bound'),
])
def test_a_write_cost_refuses_a_malformed_amount_at_construction_and_on_decode(name: str, bad: Any) -> None:
    with pytest.raises(ValueError, match=name):
        WriteCost(**{**VALID_COST, name: bad})
    record = _owing_record()
    record['cost'][name] = bad
    with pytest.raises(ValueError, match=rf'^cost\.{name} is a'):
        CohortOp.from_record(record)


def test_a_write_cost_record_with_an_unknown_key_is_refused() -> None:
    record = _owing_record()
    record['cost']['currency'] = 'usd'
    with pytest.raises(ValueError, match=r'record at cost .*currency'):
        CohortOp.from_record(record)
