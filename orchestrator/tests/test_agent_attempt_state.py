"""What may happen to a remote attempt, and what is refused (plans/remote-agent-workers-prd.md §4, task γ)."""

from __future__ import annotations

import dataclasses
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from _agent_attempt_fakes import (
    APPLIED,
    BASE,
    CONFLICT,
    EFFECT,
    ESCALATED,
    GIT_STEP,
    GIVE_UP,
    HEAD,
    LOST,
    NOW,
    PLAN,
    PLAN_STEP,
    POLICY,
    RETRY,
    RUNNING_PROGRESS,
    STILL_RUNNING,
    TIP,
    UNANSWERED,
    UNREACHABLE,
    WORKER,
    WallClock,
    attempt_spec,
    binding,
    journeys,
    record_in,
    reserved,
    result_sealed,
    result_stored,
    walk,
    workspace_ready,
)
from pydantic import ValidationError

from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    EffectBegun,
    EffectOutcome,
    EffectReported,
    Fenced,
    FenceReason,
    LeasePolicy,
    LeaseRefused,
    LeaseRenewed,
    Owner,
    Probed,
    PublicationPlanned,
    PublicationStep,
    Refusal,
    Released,
    RemoteCopy,
    RemoteCopyReaped,
    Settled,
    StartConfirmed,
    StartIntended,
    StepPublished,
    StepStanding,
)
from orchestrator.agent_protocol import ProcessState, TransportPolicy

S = AttemptState
_WORKFLOW, _RECOVERY, _OPERATOR = Owner.WORKFLOW, Owner.RECOVERY, Owner.OPERATOR


def _after(record: AttemptRecord, event: AttemptEvent, *, by: Owner | None = None, secs: float = 1.0) -> AttemptRecord:
    """*record* once its owner, or *by*, applies *event*, *secs* after its last change."""
    return record.after(event, by=by or record.owner, at=record.updated_at + timedelta(seconds=secs), policy=POLICY)


def _refusal(record: AttemptRecord, event: AttemptEvent, **how: Any) -> Refusal:
    with pytest.raises(LeaseRefused) as refused:
        _after(record, event, **how)
    assert str(record.identity.request_id) in str(refused.value)
    return refused.value.code


class TestAJourney:
    @pytest.mark.parametrize('name', journeys(reserved()))
    def test_each_event_leads_to_the_next_state(self, name: str) -> None:
        start = reserved()
        moves = journeys(start)[name]
        assert [record.state for record in walk(start, moves, clock=WallClock())] == [move.leads_to for move in moves]

    def test_together_they_visit_every_state(self) -> None:
        start = reserved()
        visited = {move.leads_to for moves in journeys(start).values() for move in moves} | {start.state}
        assert visited == set(AttemptState)

    def test_a_reservation_holds_what_recovery_needs_to_find_the_worker(self) -> None:
        spec = attempt_spec(generation=3)
        record = AttemptRecord.reserved(spec, binding(), at=NOW, policy=POLICY)
        assert (record.identity, record.pins, record.host) == (spec.identity, spec.pins, binding())
        assert record.spec_digest == spec.content_digest()
        assert record.session_id == 'the-session'
        assert (record.owner, record.deadline) == (_WORKFLOW, NOW + timedelta(seconds=600))

    def test_an_attempt_that_is_not_pinned_cannot_be_leased(self) -> None:
        local = attempt_spec().model_copy(update={'pins': None})
        with pytest.raises(ValueError, match='not pinned'):
            AttemptRecord.reserved(local, binding(), at=NOW, policy=POLICY)


class TestDeadlines:
    def test_preparing_does_not_extend_the_time_to_launch(self) -> None:
        record = reserved()
        assert _after(record, workspace_ready(record), secs=100).deadline == record.deadline

    @pytest.mark.parametrize('state', [S.STARTING, S.RUNNING])
    def test_a_heartbeat_buys_three_heartbeats_and_progress_buys_nothing(self, state: AttemptState) -> None:
        record = record_in(state)
        renewed = _after(record, LeaseRenewed(), secs=10)
        assert renewed.deadline == renewed.updated_at + timedelta(seconds=30)
        if state is S.RUNNING:
            assert _after(renewed, RUNNING_PROGRESS).deadline == renewed.deadline

    @pytest.mark.parametrize('state', [S.STARTING, S.RUNNING])
    def test_a_slower_heartbeat_lengthens_the_lease_with_it(self, state: AttemptState) -> None:
        policy = LeasePolicy(transport=TransportPolicy(heartbeat_secs=60.0, lease_secs=180.0))
        record = record_in(state)
        at = record.updated_at + timedelta(seconds=10)
        renewed = record.after(LeaseRenewed(), by=record.owner, at=at, policy=policy)
        assert renewed.deadline == renewed.updated_at + timedelta(seconds=policy.transport.lease_secs)

    @pytest.mark.parametrize(('state', 'window'), [
        (S.RECONCILING, 120), (S.SEALED, 900), (S.STAGED, 900), (S.PUBLISHING, 900), (S.HELD, 3600),
    ])
    def test_every_later_state_is_bounded_from_its_entry(self, state: AttemptState, window: float) -> None:
        record = record_in(state)
        assert record.deadline == record.updated_at + timedelta(seconds=window)

    def test_an_end_and_an_escalated_hold_have_none(self) -> None:
        assert record_in(S.SETTLED).deadline is None
        assert _after(record_in(S.HELD), ESCALATED).deadline is None

    def test_a_second_hold_does_not_get_a_second_window(self) -> None:
        held = record_in(S.HELD)
        staged = _after(_after(held, result_sealed(held.ref)), result_stored(held.ref))
        again = _after(staged, UNREACHABLE, secs=600)
        assert again.state is S.HELD
        assert again.deadline == held.deadline

    def test_an_operator_can_order_another_window(self) -> None:
        escalated = _after(record_in(S.HELD), ESCALATED)
        assert escalated.hold is not None
        assert escalated.hold.escalation_id == 'esc-15638-1'
        retried = _after(escalated, RETRY, by=_OPERATOR, secs=10_000)
        assert retried.owner is _RECOVERY
        assert retried.deadline == retried.updated_at + timedelta(seconds=3600)
        assert retried.hold is not None
        assert retried.hold.escalation_id is None


class TestTheWorkflowsLeaseExpires:
    @pytest.mark.parametrize(('state', 'event'), [
        (S.PREPARED, StartIntended()), (S.STARTING, StartConfirmed()), (S.RUNNING, LeaseRenewed()), (S.RUNNING, EFFECT),
    ])
    def test_after_its_deadline_it_can_do_nothing_more(self, state: AttemptState, event: AttemptEvent) -> None:
        record = record_in(state)
        assert record.deadline is not None
        left = (record.deadline - record.updated_at).total_seconds()
        assert _refusal(record, event, secs=left) is Refusal.EXPIRED
        assert _after(record, event, secs=left - 0.1) is not record

    def test_it_can_still_give_the_attempt_up_and_report_what_an_effect_did(self) -> None:
        assert _after(record_in(S.RUNNING), LOST, secs=999).state is S.RECONCILING
        assert _after(record_in(S.PREPARED), Released(reason='too slow'), secs=9999).state is S.RELEASED
        running = _after(record_in(S.RUNNING), EFFECT)
        assert not _after(running, APPLIED, secs=999).open_effects


class TestOnlyTheOwnerActs:
    def test_a_workflow_that_lost_its_attempt_to_recovery_cannot_deliver_it(self) -> None:
        for state, event in (
            (S.SEALED, result_stored), (S.STAGED, lambda ref: PLAN), (S.PUBLISHING, lambda ref: StepPublished(target=GIT_STEP.target)),
        ):
            taken = _after(record_in(state), Fenced(reason=FenceReason.CONTROLLER_RESTARTED, detail='new run'), by=_RECOVERY)
            assert (taken.state, taken.owner) == (state, _RECOVERY)
            assert _refusal(taken, event(taken.ref), by=_WORKFLOW) is Refusal.NOT_OWNER
            assert _after(taken, event(taken.ref), by=_RECOVERY).owner is _RECOVERY

    def test_recovery_cannot_act_for_a_workflow_it_has_not_fenced(self) -> None:
        assert _refusal(record_in(S.STAGED), PLAN, by=_RECOVERY) is Refusal.NOT_OWNER

    def test_recovery_cannot_take_an_attempt_from_itself_to_gain_time(self) -> None:
        taken = _after(record_in(S.SEALED), LOST, by=_RECOVERY)
        assert _refusal(taken, LOST, by=_RECOVERY) is Refusal.NOT_OWNER

    def test_only_an_operator_abandons_or_orders_a_retry(self) -> None:
        held = record_in(S.HELD)
        for event in (GIVE_UP, RETRY):
            assert _refusal(held, event, by=_RECOVERY) is Refusal.NOT_OWNER
            _after(held, event, by=_OPERATOR)

    def test_an_escalated_hold_is_out_of_recoverys_hands(self) -> None:
        escalated = _after(record_in(S.HELD), ESCALATED)
        assert _refusal(escalated, result_sealed(escalated.ref), by=_RECOVERY) is Refusal.NOT_OWNER
        assert _refusal(escalated, result_sealed(escalated.ref), by=_OPERATOR) is Refusal.NOT_OWNER

    @pytest.mark.parametrize('by', Owner)
    def test_whoever_forwarded_an_effect_may_report_it(self, by: Owner) -> None:
        fenced = _after(_after(record_in(S.RUNNING), EFFECT), LOST)
        assert not _after(fenced, APPLIED, by=by).open_effects


_ANOTHER_CALL = EffectBegun(**{**dict(EFFECT), 'call_id': 'call-2'})


def _events(record: AttemptRecord) -> dict[str, AttemptEvent]:
    """One event of every kind, each in order for *record*'s own attempt."""
    events = (
        workspace_ready(record), StartIntended(), StartConfirmed(), LeaseRenewed(), RUNNING_PROGRESS,
        _ANOTHER_CALL, EffectReported(call_id='call-2', outcome=EffectOutcome.APPLIED), LOST, UNANSWERED, result_sealed(record.ref), result_stored(record.ref), PLAN,
        StepPublished(target=GIT_STEP.target), Settled(), UNREACHABLE, ESCALATED, RETRY, Released(reason='r'), GIVE_UP,
        RemoteCopyReaped(),
    )
    assert {type(event) for event in events} == set(AttemptEvent.__subclasses__())
    return {type(event).__name__: event for event in events}


_LEGAL: dict[AttemptState, set[str]] = {
    S.RESERVED: {'WorkspaceReady', 'Released'},
    S.PREPARED: {'StartIntended', 'Released'},
    S.STARTING: {'StartConfirmed', 'LeaseRenewed', 'Fenced', 'ResultSealed'},
    S.RUNNING: {'LeaseRenewed', 'ProgressObserved', 'EffectBegun', 'EffectReported', 'Fenced', 'ResultSealed'},
    S.RECONCILING: {'EffectReported', 'Probed', 'ResultSealed', 'Held'},
    S.SEALED: {'EffectReported', 'Fenced', 'ResultStored', 'Held', 'Released'},
    S.STAGED: {'EffectReported', 'Fenced', 'PublicationPlanned', 'Held', 'Released', 'RemoteCopyReaped'},
    S.PUBLISHING: {'EffectReported', 'Fenced', 'StepPublished', 'Settled', 'Held', 'RemoteCopyReaped'},
    S.HELD: {
        'EffectReported', 'Probed', 'ResultSealed', 'ResultStored', 'PublicationPlanned', 'HandedToOperator',
        'RetryOrdered', 'Released', 'Abandoned', 'RemoteCopyReaped',
    },
    S.SETTLED: {'RemoteCopyReaped'},
    S.RELEASED: {'RemoteCopyReaped'},
    S.ABANDONED: {'RemoteCopyReaped'},
}


class TestTheOrderOfEvents:
    @pytest.mark.parametrize('state', AttemptState)
    def test_a_state_refuses_every_event_that_does_not_belong_to_it(self, state: AttemptState) -> None:
        record = record_in(state)
        refused = {
            name for name, event in _events(record).items()
            if _outcome(record, event) is Refusal.WRONG_STATE
        }
        assert refused == set(_events(record)) - _LEGAL[state]

    @pytest.mark.parametrize('state', [S.SETTLED, S.RELEASED, S.ABANDONED])
    def test_an_obsolete_generation_cannot_change_anything(self, state: AttemptState) -> None:
        ended = record_in(state)
        for event in (LeaseRenewed(), _ANOTHER_CALL, LOST, PLAN, UNREACHABLE, result_sealed(ended.ref, head_sha='9' * 40)):
            for by in Owner:
                assert _refusal(ended, event, by=by) is Refusal.WRONG_STATE

    def test_a_second_start_intent_is_refused_so_only_one_start_is_sent(self) -> None:
        assert _refusal(record_in(S.STARTING), StartIntended()) is Refusal.WRONG_STATE


def _outcome(record: AttemptRecord, event: AttemptEvent) -> Refusal | None:
    """Why no actor may apply *event* to *record*, or None when one may."""
    codes: set[Refusal] = set()
    for by in Owner:
        try:
            changed = _after(record, event, by=by)
        except LeaseRefused as refused:
            codes.add(refused.code)
        else:
            return Refusal.WRONG_STATE if changed is record else None
    return Refusal.WRONG_STATE if codes == {Refusal.WRONG_STATE} else None


class TestIdentity:
    @pytest.mark.parametrize('wrong', [
        {'spec_digest': '0' * 64}, {'input_digest': '0' * 64},
        {'worker': WORKER.model_copy(update={'machine_id': 'm-2'})},
        {'worker': WORKER.model_copy(update={'principal': 'df-verify'})},
        {'worker': WORKER.model_copy(update={'factory_sha': '9' * 40})},
    ], ids=['spec', 'inputs', 'machine', 'principal', 'factory'])
    def test_a_workspace_built_from_or_on_something_else_is_refused(self, wrong: dict[str, Any]) -> None:
        record = reserved()
        assert _refusal(record, workspace_ready(record, **wrong)) is Refusal.MISMATCH

    def test_a_probe_answered_by_another_machine_is_no_evidence(self) -> None:
        elsewhere = Probed(
            worker=WORKER.model_copy(update={'machine_id': 'm-2'}), process=ProcessState.EXITED, detail='exited')
        assert _refusal(record_in(S.RECONCILING), elsewhere) is Refusal.MISMATCH

    @pytest.mark.parametrize('wrong', [
        {'input_digest': '0' * 64}, {'base_sha': TIP}, {'request': reserved().ref},
    ], ids=['inputs', 'base', 'request'])
    def test_a_result_of_another_attempt_is_refused(self, wrong: dict[str, Any]) -> None:
        record = record_in(S.RUNNING)
        assert _refusal(record, result_sealed(record.ref, **wrong)) is Refusal.MISMATCH

    def test_an_attempt_that_started_cannot_be_sealed_as_never_started(self) -> None:
        record = record_in(S.RUNNING)
        assert _refusal(record, result_sealed(record.ref, never_started=True)) is Refusal.MISMATCH

    @pytest.mark.parametrize('seen', [ProcessState.RUNNING, ProcessState.EXITED])
    def test_nor_can_one_whose_start_only_a_probe_reported(self, seen: ProcessState) -> None:
        unseen = STILL_RUNNING.model_copy(update={'process': ProcessState.NOT_STARTED})
        lost = _after(_after(record_in(S.STARTING), LOST), unseen)
        assert _after(lost, result_sealed(lost.ref, never_started=True)).never_launched
        reported = _after(lost, STILL_RUNNING.model_copy(update={'process': seen}))
        forgotten = _after(reported, unseen)
        for record in (reported, forgotten):
            assert _refusal(record, result_sealed(record.ref, never_started=True)) is Refusal.MISMATCH

    def test_a_worker_cannot_replace_the_manifest_it_sealed(self) -> None:
        held = _after(record_in(S.SEALED), UNREACHABLE)
        assert _refusal(held, result_sealed(held.ref, head_sha='9' * 40)) is Refusal.MISMATCH
        assert _refusal(record_in(S.SEALED), result_stored(held.ref, head_sha='9' * 40)) is Refusal.MISMATCH


class TestEffects:
    def test_a_replayed_call_is_answered_from_its_receipt(self) -> None:
        settled = _after(_after(record_in(S.RUNNING), EFFECT), APPLIED)
        assert _after(settled, EFFECT) is settled
        effect = settled.effect('call-1')
        assert effect is not None
        assert (effect.outcome, effect.response) == (EffectOutcome.APPLIED, {'id': 'm-7'})
        assert 'm-7' not in repr(settled)

    def test_a_reused_call_id_with_other_arguments_is_refused(self) -> None:
        begun = _after(record_in(S.RUNNING), EFFECT)
        changed = EffectBegun(**{**dict(EFFECT), 'arguments_digest': '0' * 64})
        assert _refusal(begun, changed) is Refusal.MISMATCH

    def test_an_unknown_outcome_stops_new_effects_until_it_is_settled(self) -> None:
        unknown = _after(
            _after(record_in(S.RUNNING), EFFECT), EffectReported(call_id='call-1', outcome=EffectOutcome.UNKNOWN))
        assert _refusal(unknown, _ANOTHER_CALL) is Refusal.UNSETTLED
        settled = _after(unknown, EffectReported(call_id='call-1', outcome=EffectOutcome.NOT_APPLIED))
        assert [effect.call.call_id for effect in _after(settled, _ANOTHER_CALL).effects] == ['call-1', 'call-2']

    def test_a_settled_effect_keeps_its_outcome(self) -> None:
        settled = _after(_after(record_in(S.RUNNING), EFFECT), APPLIED)
        assert _after(settled, APPLIED) is settled
        for outcome in (EffectOutcome.UNKNOWN, EffectOutcome.NOT_APPLIED):
            assert _refusal(settled, EffectReported(call_id='call-1', outcome=outcome)) is Refusal.MISMATCH

    def test_an_effect_nobody_began_cannot_be_reported(self) -> None:
        assert _refusal(record_in(S.RUNNING), APPLIED) is Refusal.MISMATCH

    def test_an_open_effect_blocks_publication_and_abandonment(self) -> None:
        fenced = _after(_after(record_in(S.RUNNING), EFFECT), LOST)
        assert _refusal(_after(fenced, UNREACHABLE), GIVE_UP, by=_OPERATOR) is Refusal.UNSETTLED
        staged = _after(_after(fenced, result_sealed(fenced.ref)), result_stored(fenced.ref))
        assert _refusal(staged, PLAN) is Refusal.UNSETTLED
        assert _after(_after(staged, APPLIED), PLAN).state is S.PUBLISHING

    def test_responses_are_erased_once_the_attempt_has_ended(self) -> None:
        *_, settled = walk(record := reserved(), journeys(record)['clean'], clock=WallClock())
        effect = settled.effect('call-1')
        assert effect is not None
        assert (effect.outcome, effect.response) == (EffectOutcome.APPLIED, None)


class TestPublication:
    def test_it_settles_only_once_every_step_is_published(self) -> None:
        publishing = record_in(S.PUBLISHING)
        assert publishing.unpublished_steps == (GIT_STEP, PLAN_STEP)
        half = _after(publishing, StepPublished(target=GIT_STEP.target))
        assert half.unpublished_steps == (PLAN_STEP,)
        assert _refusal(half, Settled()) is Refusal.UNSETTLED
        assert _refusal(half, StepPublished(target='.task/other.json')) is Refusal.MISMATCH
        assert _after(_after(half, StepPublished(target=PLAN_STEP.target)), Settled()).state is S.SETTLED

    @pytest.mark.parametrize(('observed', 'standing'), [
        (TIP, StepStanding.PENDING), (HEAD, StepStanding.APPLIED), (BASE, StepStanding.CONFLICT),
        (None, StepStanding.CONFLICT),
    ])
    def test_a_restart_compares_what_it_finds_with_both_images(
        self, observed: str | None, standing: StepStanding,
    ) -> None:
        assert GIT_STEP.standing(observed) is standing

    def test_an_absent_file_is_an_image_too(self) -> None:
        created = PublicationStep(target='.task/verdict.json', before=None, after='1' * 64)
        assert created.standing(None) is StepStanding.PENDING

    def test_a_plan_names_each_target_once(self) -> None:
        with pytest.raises(ValidationError, match='twice'):
            PublicationPlanned(steps=(GIT_STEP, GIT_STEP))

    def test_a_held_publication_is_planned_again_from_what_is_stored(self) -> None:
        half = _after(record_in(S.PUBLISHING), StepPublished(target=GIT_STEP.target))
        again = _after(_after(half, CONFLICT), PLAN)
        assert (again.state, again.unpublished_steps) == (S.PUBLISHING, (GIT_STEP, PLAN_STEP))

    def test_nothing_is_published_before_it_is_stored(self) -> None:
        assert _refusal(record_in(S.HELD), PLAN) is Refusal.UNSETTLED
        assert _refusal(record_in(S.HELD), result_stored(record_in(S.HELD).ref)) is Refusal.UNSETTLED

    @pytest.mark.defect('review:15638:8019649cc2c0')
    def test_an_attempt_that_never_launched_has_nothing_to_publish(self) -> None:
        starting = record_in(S.STARTING)
        staged = _after(
            _after(starting, result_sealed(starting.ref, never_started=True)),
            result_stored(starting.ref, never_started=True))
        assert _refusal(staged, PLAN) is Refusal.MISMATCH
        held = _after(_after(staged, LOST), UNREACHABLE)
        assert _refusal(held, PLAN) is Refusal.MISMATCH
        assert _after(held, Released(reason='no sandbox')).state is S.RELEASED


class TestAnEndNeedsProof:
    def test_after_the_start_intent_only_a_never_started_worker_releases_the_task(self) -> None:
        sealed = record_in(S.SEALED)
        assert _refusal(sealed, Released(reason='nothing to publish')) is Refusal.UNPROVEN
        starting = record_in(S.STARTING)
        unlaunched = _after(starting, result_sealed(starting.ref, never_started=True))
        assert _after(unlaunched, Released(reason='no sandbox')).state is S.RELEASED

    def test_abandoning_needs_the_old_worker_to_be_gone(self) -> None:
        unproven = GIVE_UP.model_copy(update={'termination': None})
        held = record_in(S.HELD)
        assert _refusal(held, unproven, by=_OPERATOR) is Refusal.UNPROVEN
        assert _refusal(_after(held, STILL_RUNNING), unproven, by=_OPERATOR) is Refusal.UNPROVEN
        exited = _after(held, STILL_RUNNING.model_copy(update={'process': ProcessState.EXITED}))
        sealed = _after(record_in(S.SEALED), UNREACHABLE)
        for gone in (exited, sealed):
            assert _after(gone, unproven, by=_OPERATOR).state is S.ABANDONED

    @pytest.mark.defect('review:15638:369ce0e8c071')
    @pytest.mark.parametrize(('process', 'boot_id'), [
        (ProcessState.NOT_STARTED, 'boot-1'), (ProcessState.NOT_STARTED, 'boot-2'), (ProcessState.RUNNING, 'boot-2'),
    ])
    def test_a_worker_that_can_still_start_or_run_is_not_gone(self, process: ProcessState, boot_id: str) -> None:
        answer = Probed(worker=WORKER.model_copy(update={'boot_id': boot_id}), process=process, detail='cancel requested')
        held = _after(_after(_after(record_in(S.STARTING), LOST), answer), UNREACHABLE)
        assert _refusal(held, GIVE_UP.model_copy(update={'termination': None}), by=_OPERATOR) is Refusal.UNPROVEN
        assert _after(held, GIVE_UP, by=_OPERATOR).state is S.ABANDONED

    def test_the_only_copy_of_the_work_is_never_reaped_unasked(self) -> None:
        abandoned = record_in(S.ABANDONED)
        assert abandoned.remote_copy is RemoteCopy.UNSTORED
        assert abandoned.is_outstanding
        for by in Owner:
            assert _refusal(abandoned, RemoteCopyReaped(), by=by) is Refusal.UNPROVEN
        discarded = _after(abandoned, RemoteCopyReaped(discarded_by='leo'), by=_OPERATOR)
        assert not discarded.is_outstanding
        assert _refusal(abandoned, RemoteCopyReaped(discarded_by='leo'), by=_RECOVERY) is Refusal.NOT_OWNER


class TestARepeatedReceipt:
    @pytest.mark.parametrize(('state', 'event'), [
        (S.SEALED, result_sealed), (S.STAGED, result_stored), (S.SETTLED, lambda ref: Settled()),
        (S.RELEASED, lambda ref: Released(reason='again')),
    ])
    def test_changes_nothing(self, state: AttemptState, event: Callable[..., AttemptEvent]) -> None:
        record = record_in(state)
        assert _after(record, event(record.ref), secs=9999) is record

    @pytest.mark.parametrize('discarded_by', [None, 'leo'])
    @pytest.mark.parametrize('state', list(S))
    def test_a_copy_may_be_deleted_exactly_when_its_deletion_could_be_journaled(
        self, state: S, discarded_by: str | None,
    ) -> None:
        record, reaped = record_in(state), RemoteCopyReaped(discarded_by=discarded_by)
        codes: list[Refusal | None] = []
        for ask in (
            lambda: record.require_releasable(discarded_by),
            lambda: record.after(reaped, by=_OPERATOR, at=NOW, policy=POLICY),
        ):
            try:
                ask()
                codes.append(None)
            except LeaseRefused as refused:
                codes.append(refused.code)

        assert codes[0] is codes[1]

    def test_nor_does_a_repeated_step_or_reap(self) -> None:
        half = _after(record_in(S.PUBLISHING), StepPublished(target=GIT_STEP.target))
        assert _after(half, StepPublished(target=GIT_STEP.target)) is half
        reaped = _after(record_in(S.SETTLED), RemoteCopyReaped())
        assert _after(reaped, RemoteCopyReaped()) is reaped


class TestSlots:
    def test_a_slot_is_held_until_the_worker_proves_its_processes_are_gone(self) -> None:
        holding = {state for state in AttemptState if record_in(state).holds_slot}
        assert holding == {S.RESERVED, S.PREPARED, S.STARTING, S.RUNNING, S.RECONCILING, S.HELD}
        assert not _after(record_in(S.SEALED), UNREACHABLE).holds_slot


class TestProbes:
    def test_an_answer_ends_the_run_of_unanswered_ones(self) -> None:
        silent = _after(_after(record_in(S.RECONCILING), UNANSWERED), UNANSWERED)
        assert silent.unanswered_probes == 2
        assert _after(silent, STILL_RUNNING).unanswered_probes == 0
        assert _after(silent, result_sealed(silent.ref)).unanswered_probes == 0

    def test_a_probe_says_both_who_answered_and_what_runs_there(self) -> None:
        with pytest.raises(ValidationError):
            Probed(worker=WORKER, process=None, detail='half an answer')


class TestARecordIsConsistent:
    @pytest.mark.parametrize(('state', 'missing'), [
        (S.PREPARED, 'worker'), (S.RUNNING, 'started_at'), (S.RECONCILING, 'fence'), (S.SEALED, 'sealed'),
        (S.STAGED, 'stored'), (S.PUBLISHING, 'publication'), (S.HELD, 'hold'), (S.RUNNING, 'deadline'),
    ])
    def test_one_without_what_its_state_rests_on_cannot_exist(self, state: AttemptState, missing: str) -> None:
        with pytest.raises(ValidationError, match=missing):
            AttemptRecord(**{**dict(record_in(state)), missing: None})

    def test_an_ended_one_has_no_deadline(self) -> None:
        with pytest.raises(ValidationError, match='deadline'):
            AttemptRecord(**{**dict(record_in(S.SETTLED)), 'deadline': NOW})


class TestThePolicy:
    @pytest.mark.parametrize(
        'field', [field.name for field in dataclasses.fields(LeasePolicy) if field.name != 'transport'])
    def test_every_bound_is_positive(self, field: str) -> None:
        with pytest.raises(ValueError, match=field):
            dataclasses.replace(LeasePolicy(), **{field: 0})

    def test_a_workflow_can_wait_for_a_tool_call_within_its_time_to_deliver(self) -> None:
        with pytest.raises(ValueError, match='tool_call_secs=900.0 .* delivery_secs=900.0'):
            LeasePolicy(tool_call_secs=900.0, delivery_secs=900.0)
