"""The one decision behind admission, recovery and cleanup (plans/remote-agent-workers-prd.md §4, task γ)."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest
from _agent_attempt_fakes import (
    APPLIED,
    CLAIMANT,
    CONFLICT,
    EFFECT,
    ESCALATED,
    GIT_STEP,
    GIVE_UP,
    LOST,
    NOW,
    PLAN,
    POLICY,
    RETRY,
    STILL_RUNNING,
    UNANSWERED,
    UNREACHABLE,
    WORKER,
    attempt_spec,
    record_in,
    reserved,
    result_sealed,
    result_stored,
    workspace_ready,
)

from orchestrator.agent_attempt_decision import Decision, RecoveryStep, decide
from orchestrator.agent_attempt_state import (
    BEFORE_START_INTENT,
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    EffectOutcome,
    EffectReported,
    Fenced,
    FenceReason,
    HandedToOperator,
    Held,
    HoldReason,
    LeaseRefused,
    Owner,
    Probed,
    PublicationPlanned,
    Released,
    RemoteCopyReaped,
    ResultStored,
    Settled,
    StartConfirmed,
    StartIntended,
    StepPublished,
)
from orchestrator.agent_execution import ProtocolIdentity
from orchestrator.agent_protocol import ProcessState, protocol_identity

pytestmark = pytest.mark.medium

S, Step = AttemptState, RecoveryStep
_LIVE = (CLAIMANT,)
_BY_WORKFLOW = [S.RESERVED, S.PREPARED, S.STARTING, S.RUNNING, S.SEALED, S.STAGED, S.PUBLISHING]


def _decide(record: AttemptRecord | None, *, secs: float = 1.0, **overrides: Any) -> Decision:
    """The decision about *record*, *secs* after its last change, once its workflow is gone."""
    now: datetime = (NOW if record is None else record.updated_at) + timedelta(seconds=secs)
    return decide(record, **{
        'now': now, 'live_claimants': (), 'protocols': (protocol_identity(),), 'policy': POLICY, **overrides,
    })


def _after(record: AttemptRecord, *events: AttemptEvent, by: Owner | None = None) -> AttemptRecord:
    for event in events:
        record = record.after(
            event, by=by or record.owner, at=record.updated_at + timedelta(seconds=1), policy=POLICY)
    return record


def _to_the_deadline(record: AttemptRecord) -> float:
    assert record.deadline is not None
    return (record.deadline - record.updated_at).total_seconds()


class TestATaskIsFencedExactlyWhileAnAttemptIsActive:
    @pytest.mark.parametrize('state', AttemptState)
    @pytest.mark.parametrize('live', [_LIVE, ()], ids=['driven', 'orphaned'])
    def test_whoever_drives_it(self, state: AttemptState, live: tuple[str, ...]) -> None:
        record = record_in(state)
        for secs in (1, 10_000_000):
            decision = _decide(record, live_claimants=live, secs=secs)
            assert decision.fenced == record.is_active
            assert decision.attempt == record

    def test_a_task_that_never_had_one_is_free(self) -> None:
        decision = _decide(None)
        assert (decision.step, decision.fenced, decision.attempt) == (Step.NOTHING, False, None)

    def test_an_unreadable_journal_fences(self) -> None:
        decision = Decision.unreadable('database disk image is malformed')
        assert (decision.step, decision.fenced) == (Step.REPAIR_JOURNAL, True)
        assert 'malformed' in decision.detail


class TestAWorkflowsAttempt:
    @pytest.mark.parametrize('state', _BY_WORKFLOW)
    def test_is_left_alone_while_its_claimant_lives_and_its_time_lasts(self, state: AttemptState) -> None:
        record = record_in(state)
        decision = _decide(record, live_claimants=_LIVE, secs=_to_the_deadline(record) - 0.1)
        assert (decision.step, decision.due_at) == (Step.WAIT, record.deadline)

    @pytest.mark.parametrize('state', _BY_WORKFLOW)
    @pytest.mark.parametrize('why', ['orphaned', 'overdue'])
    def test_is_taken_over_otherwise(self, state: AttemptState, why: str) -> None:
        record = record_in(state)
        decision = (
            _decide(record) if why == 'orphaned'
            else _decide(record, live_claimants=_LIVE, secs=_to_the_deadline(record))
        )
        assert decision.step is (Step.RELEASE if state in (S.RESERVED, S.PREPARED) else Step.FENCE)
        assert ('gone' if why == 'orphaned' else 'overdue') in decision.detail


class TestWhyAWorkflowLosesItsAttempt:
    _SITUATIONS = [
        ({}, FenceReason.CONTROLLER_RESTARTED),
        ({'live_claimants': _LIVE, 'secs': 1e6}, FenceReason.LEASE_EXPIRED),
        ({'live_claimants': _LIVE, 'revoked_hosts': ('laptop',)}, FenceReason.REVOKED),
    ]

    @pytest.mark.parametrize('state', [state for state in _BY_WORKFLOW if state not in BEFORE_START_INTENT])
    @pytest.mark.parametrize(('situation', 'reason'), _SITUATIONS)
    def test_is_the_fences_reason(self, state: AttemptState, situation: dict[str, Any], reason: FenceReason) -> None:
        decision = _decide(record_in(state), **situation)
        assert (decision.step, decision.fence_reason) == (Step.FENCE, reason)

    @pytest.mark.parametrize('state', sorted(BEFORE_START_INTENT))
    @pytest.mark.parametrize('situation', [situation for situation, _ in _SITUATIONS])
    def test_needs_no_fence_before_the_start_intent(self, state: AttemptState, situation: dict[str, Any]) -> None:
        decision = _decide(record_in(state), **situation)
        assert (decision.step, decision.fence_reason) == (Step.RELEASE, None)

    def test_is_not_another_hosts_revocation(self) -> None:
        decision = _decide(record_in(S.RUNNING), live_claimants=_LIVE, revoked_hosts=('another',))
        assert decision.step is Step.WAIT

    @pytest.mark.parametrize('state', AttemptState)
    def test_is_given_by_no_other_step(self, state: AttemptState) -> None:
        for live in (_LIVE, ()):
            decision = _decide(record_in(state), live_claimants=live, revoked_hosts=('laptop',))
            assert (decision.fence_reason is not None) == (decision.step is Step.FENCE)


class TestRecoverysNextWork:
    def test_follows_the_first_fact_that_is_missing(self) -> None:
        reconciling = _after(record_in(S.RUNNING), EFFECT, LOST)
        sealed = _after(reconciling, result_sealed(reconciling.ref))
        staged = _after(sealed, result_stored(sealed.ref))
        settled = _after(staged, APPLIED)
        steps = [_decide(record).step for record in (reconciling, sealed, staged, settled)]
        assert steps == [Step.PROBE, Step.COLLECT, Step.SETTLE_EFFECTS, Step.PUBLISH]

    def test_is_the_same_while_the_attempt_is_held(self) -> None:
        held = record_in(S.HELD)
        sealed = _after(held, result_sealed(held.ref), UNREACHABLE)
        staged = _after(sealed, result_stored(sealed.ref), UNREACHABLE)
        assert [_decide(record).step for record in (held, sealed, staged)] == [Step.PROBE, Step.COLLECT, Step.PUBLISH]

    def test_a_publication_that_was_interrupted_is_continued(self) -> None:
        assert _decide(_after(record_in(S.PUBLISHING), LOST)).step is Step.PUBLISH

    @pytest.mark.parametrize('held', [False, True])
    def test_an_attempt_that_never_launched_frees_the_task(self, held: bool) -> None:
        starting = _after(record_in(S.STARTING), LOST)
        sealed = _after(starting, result_sealed(starting.ref, never_started=True), *([UNREACHABLE] if held else []))
        decision = _decide(sealed, secs=1_000_000)
        assert decision.step is Step.RELEASE
        assert not _decide(_after(sealed, Released(reason='never launched'))).fenced


class TestRecoveryGivesUp:
    def test_after_two_probes_in_a_row_that_nobody_answered(self) -> None:
        once = _after(record_in(S.RECONCILING), UNANSWERED)
        assert _decide(once).step is Step.PROBE
        twice = _decide(_after(once, UNANSWERED))
        assert (twice.step, twice.hold_reason) == (Step.HOLD, HoldReason.WORKER_UNREACHABLE)
        assert _decide(_after(once, STILL_RUNNING, UNANSWERED)).step is Step.PROBE

    @pytest.mark.defect('review:15638:293e8fe0d452')
    def test_but_not_once_the_silent_worker_has_sealed_after_all(self) -> None:
        held = _after(record_in(S.RUNNING), LOST, UNANSWERED, UNANSWERED, UNREACHABLE)
        sealed = _after(held, result_sealed(held.ref))
        staged = _after(sealed, result_stored(sealed.ref))
        publishing = _after(staged, PLAN)
        steps = [_decide(record).step for record in (held, sealed, staged, publishing)]
        assert steps == [Step.PROBE, Step.COLLECT, Step.PUBLISH, Step.PUBLISH]

    @pytest.mark.defect('review:15638:293e8fe0d452')
    def test_nor_when_a_sealed_worker_falls_silent_before_its_result_is_stored(self) -> None:
        reconciling = _after(record_in(S.RUNNING), LOST)
        held = _after(reconciling, result_sealed(reconciling.ref), UNREACHABLE, UNANSWERED, UNANSWERED)
        assert _decide(_after(held, result_stored(held.ref))).step is Step.PUBLISH

    def test_at_the_deadline_naming_what_is_missing(self) -> None:
        reconciling = _after(record_in(S.RUNNING), EFFECT, LOST)
        exited = STILL_RUNNING.model_copy(update={'process': ProcessState.EXITED})
        rebooted = STILL_RUNNING.model_copy(update={'worker': WORKER.model_copy(update={'boot_id': 'boot-2'})})
        not_started = STILL_RUNNING.model_copy(update={'process': ProcessState.NOT_STARTED})
        sealed = _after(reconciling, result_sealed(reconciling.ref))
        staged = _after(sealed, result_stored(sealed.ref))
        for record, reason in (
            (reconciling, HoldReason.WORKER_UNREACHABLE),
            (_after(reconciling, STILL_RUNNING), HoldReason.TERMINATION_UNPROVEN),
            (_after(reconciling, exited), HoldReason.RESULT_UNAVAILABLE),
            (_after(reconciling, rebooted), HoldReason.TERMINATION_UNPROVEN),
            (_after(record_in(S.STARTING), LOST, not_started), HoldReason.TERMINATION_UNPROVEN),
            (sealed, HoldReason.RESULT_UNAVAILABLE),
            (_after(staged, APPLIED), HoldReason.PUBLICATION_STALLED),
        ):
            assert _decide(record, secs=_to_the_deadline(record) - 0.1).step is not Step.HOLD
            decision = _decide(record, secs=_to_the_deadline(record))
            assert (decision.step, decision.hold_reason) == (Step.HOLD, reason)

    def test_at_once_when_it_cannot_speak_the_attempts_protocol(self) -> None:
        old = ProtocolIdentity(version=1, fingerprint='7' * 64)
        reconciling = _after(record_in(S.RUNNING), LOST)
        sealed = _after(reconciling, result_sealed(reconciling.ref))
        for record in (reconciling, sealed):
            decision = _decide(record, protocols=(old,))
            assert (decision.step, decision.hold_reason) == (Step.HOLD, HoldReason.PROTOCOL_UNSUPPORTED)
            assert protocol_identity().fingerprint[:12] in decision.detail
        stored = _after(sealed, result_stored(sealed.ref))
        assert _decide(stored, protocols=(old,)).step is Step.PUBLISH


class TestAHold:
    def test_is_escalated_once_recoverys_time_is_up(self) -> None:
        held = record_in(S.HELD)
        assert _decide(held, secs=_to_the_deadline(held) - 0.1).step is Step.PROBE
        overdue = _decide(held, secs=_to_the_deadline(held))
        assert overdue.step is Step.ESCALATE
        assert UNREACHABLE.next_action in overdue.detail
        escalated = _decide(_after(held, ESCALATED), secs=1_000_000)
        assert (escalated.step, escalated.due_at) == (Step.AWAIT_OPERATOR, None)
        assert 'esc-15638-1' in escalated.detail

    def test_is_escalated_at_once_when_trying_again_cannot_help(self) -> None:
        assert _decide(_after(record_in(S.PUBLISHING), CONFLICT)).step is Step.ESCALATE
        assert _decide(record_in(S.HELD), protocols=()).step is Step.ESCALATE

    def test_for_an_unknown_protocol_ends_once_a_controller_that_knows_it_runs(self) -> None:
        reconciling = _after(record_in(S.RUNNING), LOST)
        held = _after(reconciling, UNREACHABLE.model_copy(update={'reason': HoldReason.PROTOCOL_UNSUPPORTED}))
        sealed = _after(held, result_sealed(held.ref), UNREACHABLE)
        for record, work in ((held, Step.PROBE), (sealed, Step.COLLECT)):
            assert _decide(record, protocols=()).step is Step.ESCALATE
            assert _decide(record).step is work

    def test_goes_back_to_recovery_when_an_operator_orders_a_retry(self) -> None:
        retried = _after(_after(record_in(S.HELD), ESCALATED), RETRY, by=Owner.OPERATOR)
        assert _decide(retried).step is Step.PROBE

    def test_a_retried_conflict_is_published_again(self) -> None:
        conflicted = _after(record_in(S.PUBLISHING), CONFLICT, ESCALATED)
        assert _decide(_after(conflicted, RETRY, by=Owner.OPERATOR)).step is Step.PUBLISH


_UNKNOWN = EffectReported(call_id=EFFECT.call_id, outcome=EffectOutcome.UNKNOWN)


def _stored(*effects: AttemptEvent) -> AttemptRecord:
    """An attempt of recovery's whose result is stored, and of whose tool calls the journal has *effects*."""
    reconciling = _after(record_in(S.RUNNING), *effects, LOST)
    sealed = _after(reconciling, result_sealed(reconciling.ref))
    return _after(sealed, result_stored(sealed.ref))


class TestAnEffectNobodyCanSettle:
    def test_holds_a_stored_attempt_at_once_and_is_named(self) -> None:
        record = _stored(EFFECT, _UNKNOWN)
        decision = _decide(record)
        assert (decision.step, decision.hold_reason) == (Step.HOLD, HoldReason.EFFECT_UNKNOWN)
        [effect] = record.effects
        for named in (EFFECT.call_id, EFFECT.server, EFFECT.tool, effect.begun_at.isoformat()):
            assert named in decision.detail

    def test_is_every_one_whose_call_may_take_no_longer(self) -> None:
        record = _stored(EFFECT)
        [effect] = record.effects
        to_its_end = POLICY.tool_call_secs - (record.updated_at - effect.begun_at).total_seconds()
        assert _decide(record, secs=to_its_end - 0.1).step is Step.SETTLE_EFFECTS
        decision = _decide(record, secs=to_its_end)
        assert (decision.step, decision.hold_reason) == (Step.HOLD, HoldReason.EFFECT_UNKNOWN)

    def test_goes_from_the_hold_to_a_person_without_another_try(self) -> None:
        held = UNREACHABLE.model_copy(update={'reason': HoldReason.EFFECT_UNKNOWN})
        assert _decide(_after(_stored(EFFECT, _UNKNOWN), held)).step is Step.ESCALATE

    def test_waits_for_the_deadline_again_once_an_operator_ordered_a_retry(self) -> None:
        held = UNREACHABLE.model_copy(update={'reason': HoldReason.EFFECT_UNKNOWN})
        retried = _after(_after(_stored(EFFECT, _UNKNOWN), held, ESCALATED), RETRY, by=Owner.OPERATOR)
        assert _decide(retried).step is Step.SETTLE_EFFECTS
        assert _decide(retried, secs=_to_the_deadline(retried)).step is Step.ESCALATE

    def test_does_not_keep_the_result_from_being_fetched_first(self) -> None:
        reconciling = _after(record_in(S.RUNNING), EFFECT, _UNKNOWN, LOST)
        sealed = _after(reconciling, result_sealed(reconciling.ref))
        assert [_decide(record).step for record in (reconciling, sealed)] == [Step.PROBE, Step.COLLECT]

    def test_is_none_that_was_settled(self) -> None:
        assert _decide(_stored(EFFECT, APPLIED), secs=POLICY.tool_call_secs + 1).step is Step.PUBLISH


class TestCleaningUpTheWorker:
    @pytest.mark.parametrize('state', [S.SETTLED, S.RELEASED])
    def test_what_is_no_longer_needed_there_is_reaped(self, state: AttemptState) -> None:
        ended = record_in(state)
        assert _decide(ended).step is Step.REAP
        assert _decide(_after(ended, RemoteCopyReaped())).step is Step.NOTHING

    def test_what_was_never_stored_is_kept(self) -> None:
        decision = _decide(record_in(S.ABANDONED))
        assert decision.step is Step.NOTHING
        assert 'only copy' in decision.detail

    def test_an_abandoned_attempt_whose_result_is_stored_can_be_reaped(self) -> None:
        conflicted = _after(record_in(S.PUBLISHING), CONFLICT, ESCALATED)
        abandoned = _after(conflicted, GIVE_UP, by=Owner.OPERATOR)
        assert _decide(abandoned).step is Step.REAP


def test_a_reservation_of_an_earlier_run_is_an_orphan_here() -> None:
    record = reserved(attempt_spec(claimant='run-0/15638-ffff0000/pid=3'))
    assert _decide(record, live_claimants=_LIVE).step is Step.RELEASE


_EVENTS_CARRYING_OUT: dict[RecoveryStep, tuple[type[AttemptEvent], ...]] = {
    Step.RELEASE: (Released,),
    Step.FENCE: (Fenced,),
    Step.PROBE: (Probed,),
    Step.COLLECT: (ResultStored,),
    Step.SETTLE_EFFECTS: (EffectReported,),
    Step.PUBLISH: (PublicationPlanned, StepPublished, Settled),
    Step.HOLD: (Held,),
    Step.ESCALATE: (HandedToOperator,),
    Step.REAP: (RemoteCopyReaped,),
}


def _reachable() -> list[tuple[AttemptRecord, frozenset[type[AttemptEvent]]]]:
    """The records one attempt can come to, each with the kinds of event recovery could move it by.

    One kind of hold stands for all, and no retry is ordered: both only repeat
    the held records, and every further event multiplies the search.
    """
    start = reserved()
    events = (
        workspace_ready(start), StartIntended(), StartConfirmed(), EFFECT, APPLIED, LOST, UNANSWERED,
        *(event_of(start.ref, never_started=never) for event_of in (result_sealed, result_stored) for never in (False, True)),
        PublicationPlanned(steps=(GIT_STEP,)), StepPublished(target=GIT_STEP.target), Settled(), UNREACHABLE,
        ESCALATED, GIVE_UP, Released(reason='nothing ran'), RemoteCopyReaped(),
    )
    seen, waiting, found = {start.model_dump_json()}, [start], []
    while waiting:
        record, moved_by_recovery = waiting.pop(), set()
        for by in Owner:
            for event in events:
                try:
                    after = record.after(event, by=by, at=NOW, policy=POLICY)
                except LeaseRefused:
                    continue
                if after is record:
                    continue
                if by is Owner.RECOVERY:
                    moved_by_recovery.add(type(event))
                # Neither more silence than the policy bears nor a reap before the end changes a decision.
                followed = after.unanswered_probes <= POLICY.max_unanswered_probes and (
                    after.reaped_at is None or not after.is_active)
                if followed and (key := after.model_dump_json()) not in seen:
                    seen.add(key)
                    waiting.append(after)
        found.append((record, frozenset(moved_by_recovery)))
    return found


@pytest.mark.defect('review:15638:8019649cc2c0')
def test_recovery_can_carry_out_every_step_it_is_told_to_take() -> None:
    reachable = _reachable()
    assert {record.state for record, _ in reachable} == set(AttemptState)
    impossible = {
        (record.state, record.owner, decision.step)
        for record, moved_by in reachable
        for decision in (_decide(record), _decide(record, secs=1_000_000))
        if decision.step in _EVENTS_CARRYING_OUT and moved_by.isdisjoint(_EVENTS_CARRYING_OUT[decision.step])
    }
    assert impossible == set()
