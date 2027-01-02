"""``orchestrator.plan_riders``: the plan-side rules of a rider pass, on plain plan documents.

Contract: plans/followup-riders-prd.md §4.2, §4.3 and §4.5, sketch rows 3 to 10.
"""

from __future__ import annotations

import copy
import dataclasses
from dataclasses import dataclass
from typing import Any

import pytest
from shared.followup_items import MAX_FOLLOWUP_ITEMS
from shared.rider_ledger import (
    RiderApplied,
    RiderDecline,
    RiderMode,
    RiderOutcome,
    RiderReleaseReason,
    RiderSkip,
    RiderVerdictKind,
)

from orchestrator.plan_riders import (
    ARCHITECT_DECLINE_REASONS,
    DECLINE_REASONS,
    RIDER_OFFERS_KEY,
    RIDER_PLAN_KEYS,
    RIDERS_KEY,
    STEP_RIDER_KEY,
    AcceptRefusal,
    CarryJudgement,
    InvalidRiderRecord,
    RiderAuthority,
    RiderPassFault,
    RiderSettlement,
    RiderVerdict,
    RiderVerdictRefused,
    abandoned_pass,
    accept_offer,
    apply_outcomes,
    closed_pass,
    decline_offer,
    invalid_pass,
    judge_carries,
    may_carry_riders,
    only_rider_steps,
    opened_pass,
    pass_mode,
    require_taggable,
    rider_verdicts,
    settle_pass,
    with_step_placed,
    without_riders,
)

A, B, C, D = 'pkg/a.py', 'pkg/b.py', 'pkg/c.py', 'pkg/d.py'
HOST_KEYS = frozenset({'pkg'})
R1, R2, R3 = 8601, 8602, 8603
_HARNESS_ONLY = ('no_verdict', 'stale_offer', 'pass_invalid')


@dataclass(frozen=True)
class Offer:
    """The facts of an offer ``opened_pass`` reads, as the selector's RiderOffer carries them."""

    rider_id: int
    files: tuple[str, ...]
    keys: frozenset[str] = HOST_KEYS
    item_count: int = 1


def step(step_id: str, *, rider: int | None = None, status: str = 'pending') -> dict[str, Any]:
    commit = 'c0ffee1' if status == 'done' else None
    tag = {} if rider is None else {STEP_RIDER_KEY: rider}
    return {'id': step_id, 'type': 'impl', 'description': step_id, 'status': status, 'commit': commit, **tag}


def plan(*steps: dict[str, Any], files: tuple[str, ...] = (A, B), **extra: Any) -> dict[str, Any]:
    return {'task_id': '8500', 'files': list(files), 'prerequisites': [], 'steps': list(steps), **extra}


def opened(
    *steps: dict[str, Any], offers: tuple[Offer, ...] = (Offer(R1, (A, C)), Offer(R2, (B,))), host_items: int = 0,
    host_keys: frozenset[str] = HOST_KEYS, **extra: Any,
) -> dict[str, Any]:
    """A pass under way: opened over the host's plan, and *steps* tagged for an offered rider added in it."""
    offered = {offer.rider_id for offer in offers}
    host_steps = [item for item in steps if item.get(STEP_RIDER_KEY) not in offered]
    document = opened_pass(plan(*host_steps, **extra), offers, host_keys=host_keys, host_item_count=host_items)
    document['steps'] = list(steps)
    return document


def accepted(rider_id: int, *step_ids: str, added: tuple[str, ...] = ()) -> RiderVerdict:
    return RiderVerdict(
        rider_id=rider_id, verdict=RiderVerdictKind.ACCEPT, step_ids=step_ids, added_files=added,
        authority=RiderAuthority.ARCHITECT,
    )


def declined(rider_id: int, reason: str = 'too_large', note: str = 'five modules') -> RiderVerdict:
    authority = RiderAuthority.HARNESS if reason in _HARNESS_ONLY else RiderAuthority.ARCHITECT
    return RiderVerdict(
        rider_id=rider_id, verdict=RiderVerdictKind.DECLINE, reason=reason,
        note='' if authority is RiderAuthority.HARNESS else note, authority=authority,
    )


def _assert_refused(code: AcceptRefusal, call: Any, document: dict[str, Any]) -> None:
    before = copy.deepcopy(document)
    with pytest.raises(RiderVerdictRefused) as raised:
        call(document)
    assert raised.value.code is code
    assert document == before


class TestVocabulary:
    def test_the_decline_reasons_are_the_shared_ones(self) -> None:
        assert frozenset(reason.value for reason in RiderDecline) == DECLINE_REASONS
        assert set(ARCHITECT_DECLINE_REASONS) == DECLINE_REASONS - set(_HARNESS_ONLY)

    def test_the_plan_keys(self) -> None:
        assert (RIDER_OFFERS_KEY, RIDERS_KEY, STEP_RIDER_KEY) == ('_rider_offers', '_riders', 'rider_id')
        assert set(RIDER_PLAN_KEYS) == {RIDER_OFFERS_KEY, RIDERS_KEY}

    def test_the_refusals(self) -> None:
        assert {code.value for code in AcceptRefusal} == {
            'not_offered', 'unknown_step', 'step_claimed', 'outside_plan_keys', 'items_cap',
        }


class TestRiderVerdict:
    @pytest.mark.parametrize(
        'verdict',
        [
            dataclasses.replace(accepted(R1, 's1', 's2', added=(C,)), merged_keys=('k1',)),
            declined(R1),
            declined(R1, 'stale_offer'),
        ],
        ids=['accept', 'architect-decline', 'harness-decline'],
    )
    def test_it_round_trips(self, verdict: RiderVerdict) -> None:
        assert RiderVerdict.from_mapping(verdict.to_dict()) == verdict

    def test_the_stored_shape_is_the_contracts(self) -> None:
        assert accepted(R1, 's1', added=(C,)).to_dict() == {
            'rider_id': R1, 'verdict': 'accept', 'step_ids': ['s1'], 'reason': '', 'note': '',
            'added_files': [C], 'merged_keys': [], 'authority': 'architect',
        }

    def test_it_is_frozen(self) -> None:
        verdict = accepted(R1, 's1')
        for field in dataclasses.fields(verdict):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(verdict, field.name, None)

    @pytest.mark.parametrize(
        ('changes', 'field', 'named'),
        [
            ({'verdict': 'accept', 'step_ids': []}, 'step_ids', '()'),
            ({'verdict': 'accept', 'step_ids': ['s1'], 'reason': 'too_large'}, 'reason', 'too_large'),
            ({'verdict': 'accept', 'step_ids': ['s1'], 'reason': '', 'authority': 'harness'}, 'authority', 'harness'),
            ({'verdict': 'accept', 'step_ids': ['s1', '  ']}, 'step_ids', '  '),
            ({'verdict': 'accept', 'step_ids': ['s1'], 'added_files': ['']}, 'added_files', "''"),
            ({'reason': 'out_of_scope'}, 'reason', 'out_of_scope'),
            ({'reason': ''}, 'reason', "''"),
            ({'step_ids': ['s1']}, 'step_ids', 's1'),
            ({'added_files': [C]}, 'added_files', C),
            ({'merged_keys': ['k1']}, 'merged_keys', 'k1'),
            ({'note': '  '}, 'note', '  '),
            *(({'reason': reason}, 'authority', 'architect') for reason in _HARNESS_ONLY),
            ({'authority': 'harness'}, 'authority', 'harness'),
            ({'verdict': 'maybe'}, 'verdict', 'maybe'),
            ({'authority': 'steward'}, 'authority', 'steward'),
            ({'rider_id': '7'}, 'rider_id', "'7'"),
            ({'rider_id': True}, 'rider_id', 'True'),
        ],
    )
    def test_construction_refuses_a_contradiction(self, changes: dict[str, Any], field: str, named: str) -> None:
        with pytest.raises(InvalidRiderRecord) as raised:
            RiderVerdict.from_mapping({**declined(R1).to_dict(), **changes})

        assert raised.value.field == field
        assert field in str(raised.value) and named in str(raised.value)

    def test_a_record_that_is_no_mapping_is_refused(self) -> None:
        with pytest.raises(InvalidRiderRecord):
            RiderVerdict.from_mapping(['accept'])


class TestOpenedPass:
    def test_it_records_the_offers(self) -> None:
        before = plan(step('s1'))

        document = opened_pass(
            before, [Offer(R1, (A, C), item_count=2), Offer(R2, (B,))], host_keys=HOST_KEYS, host_item_count=3,
        )

        assert document[RIDER_OFFERS_KEY] == {
            'host_keys': ['pkg'],
            'host_item_count': 3,
            'offers': [
                {'rider_id': R1, 'keys': ['pkg'], 'files': [A, C], 'item_count': 2},
                {'rider_id': R2, 'keys': ['pkg'], 'files': [B], 'item_count': 1},
            ],
        }
        assert {key: value for key, value in document.items() if key != RIDER_OFFERS_KEY} == before
        assert RIDER_OFFERS_KEY not in before

    def test_it_drops_the_verdicts_of_the_riders_offered_again(self) -> None:
        carried, offered_before = accepted(R3, 's3'), declined(R1)

        document = opened(step('s3', rider=R3), _riders=[offered_before.to_dict(), carried.to_dict()])

        assert rider_verdicts(document) == (carried,)

    def test_a_malformed_stored_verdict_is_not_read(self) -> None:
        document = plan(step('s1'), _riders=[{'rider_id': 'x'}, declined(R1).to_dict()])

        assert rider_verdicts(document) == (declined(R1),)


class TestAcceptOffer:
    def test_it_adds_the_files_the_plan_lacks_and_stores_the_verdict(self) -> None:
        document = opened(step('s1'), step('r1', rider=R1))

        after = accept_offer(document, R1, ['r1'])

        assert after['files'] == [A, B, C]
        assert rider_verdicts(after) == (accepted(R1, 'r1', added=(C,)),)
        assert after['steps'] == document['steps']

    @pytest.mark.parametrize('rider_id', [R3, 0], ids=['another-task', 'zero'])
    def test_an_unoffered_rider(self, rider_id: int) -> None:
        document = opened(step('r3', rider=R3))

        _assert_refused(AcceptRefusal.NOT_OFFERED, lambda plan: accept_offer(plan, rider_id, ['r3']), document)

    def test_a_plan_no_pass_opened_offers_nothing(self) -> None:
        _assert_refused(
            AcceptRefusal.NOT_OFFERED, lambda document: accept_offer(document, R1, ['r1']), plan(step('r1', rider=R1)),
        )

    @pytest.mark.parametrize('step_ids', [[], ['ghost'], ['s1'], ['r1', 's1']], ids=['none', 'absent', 'untagged', 'mixed'])
    def test_an_unknown_step(self, step_ids: list[str]) -> None:
        document = opened(step('s1'), step('r1', rider=R1))

        _assert_refused(AcceptRefusal.UNKNOWN_STEP, lambda plan: accept_offer(plan, R1, step_ids), document)

    def test_a_step_another_rider_claims(self) -> None:
        document = opened(step('r2', rider=R2))

        _assert_refused(AcceptRefusal.STEP_CLAIMED, lambda plan: accept_offer(plan, R1, ['r2']), document)

    def test_a_rider_outside_the_host_keys(self) -> None:
        document = opened(step('r1', rider=R1), offers=(Offer(R1, (A,), keys=frozenset({'pkg', 'other'})),))

        _assert_refused(AcceptRefusal.OUTSIDE_PLAN_KEYS, lambda plan: accept_offer(plan, R1, ['r1']), document)

    def test_row_5_a_rider_past_the_item_cap(self) -> None:
        document = opened(
            step('r2', rider=R2), offers=(Offer(R2, (B,), item_count=2),), host_items=MAX_FOLLOWUP_ITEMS - 1,
        )

        _assert_refused(AcceptRefusal.ITEMS_CAP, lambda plan: accept_offer(plan, R2, ['r2']), document)

    def test_the_cap_counts_the_riders_already_accepted(self) -> None:
        document = opened(step('r1', rider=R1), step('r2', rider=R2), host_items=MAX_FOLLOWUP_ITEMS - 1)

        after = accept_offer(document, R1, ['r1'])

        _assert_refused(AcceptRefusal.ITEMS_CAP, lambda plan: accept_offer(plan, R2, ['r2']), after)
        assert accept_offer(after, R1, ['r1']) == after

    def test_a_rider_carried_before_the_pass_is_already_in_the_host_count(self) -> None:
        document = opened(
            step('r3', rider=R3), step('r1', rider=R1), host_items=MAX_FOLLOWUP_ITEMS - 1,
            _riders=[accepted(R3, 'r3').to_dict()],
        )

        assert [verdict.rider_id for verdict in rider_verdicts(accept_offer(document, R1, ['r1']))] == [R3, R1]


class TestDeclineOffer:
    def test_it_stores_the_architects_decline(self) -> None:
        document = opened(step('s1'))

        after = decline_offer(document, R1, 'different_intent', 'another subsystem')

        assert rider_verdicts(after) == (declined(R1, 'different_intent', 'another subsystem'),)
        assert after['files'] == [A, B]

    def test_an_unoffered_rider(self) -> None:
        _assert_refused(
            AcceptRefusal.NOT_OFFERED, lambda plan: decline_offer(plan, R3, 'too_large', 'n'), opened(step('s1')),
        )

    @pytest.mark.parametrize('reason', [*_HARNESS_ONLY, 'out_of_scope', ''])
    def test_a_reason_that_is_not_the_architects(self, reason: str) -> None:
        document = opened(step('s1'))
        before = copy.deepcopy(document)

        with pytest.raises(InvalidRiderRecord):
            decline_offer(document, R1, reason, 'note')

        assert document == before


class TestASecondVerdict:
    def test_it_replaces_the_first_and_takes_its_files_back(self) -> None:
        document = accept_offer(opened(step('s1'), step('r1', rider=R1)), R1, ['r1'])

        after = decline_offer(document, R1, 'too_large', 'five modules')

        assert rider_verdicts(after) == (declined(R1),)
        assert after['files'] == [A, B]

    def test_a_file_another_accepted_rider_declares_stays_and_is_its_to_take_back(self) -> None:
        document = opened(
            step('r1', rider=R1), step('r2', rider=R2), offers=(Offer(R1, (C, D)), Offer(R2, (A, C))),
        )
        both = accept_offer(accept_offer(document, R1, ['r1']), R2, ['r2'])
        assert both['files'] == [A, B, C, D]

        after = decline_offer(both, R1, 'too_large', 'five modules')

        assert after['files'] == [A, B, C]
        assert rider_verdicts(after) == (accepted(R2, 'r2', added=(C,)), declined(R1))
        assert decline_offer(after, R2, 'too_large', 'five modules')['files'] == [A, B]


def _r1_accepted() -> dict[str, Any]:
    """An open pass that has accepted R1 for step r1, and not answered R2."""
    return accept_offer(opened(step('s1'), step('r1', rider=R1)), R1, ['r1'])


class TestClosedPass:
    def test_it_takes_only_the_offers_out(self) -> None:
        document = _r1_accepted()

        closed = closed_pass(document)

        assert RIDER_OFFERS_KEY not in closed
        assert {**closed, RIDER_OFFERS_KEY: document[RIDER_OFFERS_KEY]} == document == _r1_accepted()

    @pytest.mark.parametrize('rider_id', [R1, R2], ids=['accepted', 'unanswered'])
    def test_it_takes_no_more_answers(self, rider_id: int) -> None:
        closed = closed_pass(_r1_accepted())

        _assert_refused(AcceptRefusal.NOT_OFFERED, lambda plan: accept_offer(plan, rider_id, ['r1']), closed)
        _assert_refused(AcceptRefusal.NOT_OFFERED, lambda plan: decline_offer(plan, rider_id, 'too_large', 'n'), closed)

    def test_only_an_accepted_rider_may_gain_a_step(self) -> None:
        closed = closed_pass(_r1_accepted())

        require_taggable(closed, R1)
        _assert_refused(AcceptRefusal.NOT_OFFERED, lambda plan: require_taggable(plan, R2), closed)


class TestAbandonedPass:
    def test_it_takes_back_what_the_offered_riders_brought_and_nothing_else(self) -> None:
        carried_before = accepted(R3, 'r3', added=(D,))
        host = plan(step('s1'), step('r3', rider=R3), files=(A, B, D), _riders=[carried_before.to_dict()])
        began = opened_pass(host, [Offer(R1, (A, C)), Offer(R2, (B,))], host_keys=HOST_KEYS, host_item_count=1)
        began['steps'] += [step('r1', rider=R1), step('r2', rider=R2)]
        document = accept_offer(began, R1, ['r1'])
        assert document['files'] == [A, B, D, C]
        before = copy.deepcopy(document)

        assert abandoned_pass(document) == host
        assert document == before

    def test_a_plan_with_no_open_pass_comes_back_equal(self) -> None:
        closed = closed_pass(_r1_accepted())

        assert abandoned_pass(closed) == closed


class TestARiderOfferedAgain:
    """An earlier dispatch accepted R1, the store has since released it, and this pass offers it again."""

    def _host_plan(self) -> dict[str, Any]:
        """The host's own plan with R3, which it still carries, and nothing of R1's."""
        return plan(
            step('s1'), step('r3', rider=R3), files=(A, B, D), **_BEFORE_MARKERS,
            _riders=[accepted(R3, 'r3', added=(D,)).to_dict()],
        )

    def _began(self) -> dict[str, Any]:
        """The pass opened over a plan that still holds R1's accept, file C and pending step r1."""
        held = self._host_plan()
        held['files'].append(C)
        held['steps'].append(step('r1', rider=R1))
        held[RIDERS_KEY].append(accepted(R1, 'r1', added=(C,)).to_dict())
        return opened_pass(held, [Offer(R1, (A, C))], host_keys=HOST_KEYS, host_item_count=1)

    def test_the_pass_opens_without_what_the_rider_brought(self) -> None:
        assert closed_pass(self._began()) == self._host_plan()

    def test_a_step_already_done_for_it_stays(self) -> None:
        held = plan(step('s1'), step('r1', rider=R1, status='done'), _riders=[accepted(R1, 'r1').to_dict()])

        began = opened_pass(held, [Offer(R1, (A, C))], host_keys=HOST_KEYS, host_item_count=0)

        assert began['steps'] == held['steps']
        assert rider_verdicts(began) == ()

    @pytest.mark.parametrize(
        ('invoked', 'reason', 'note'), [(True, 'too_large', 'five modules'), (False, 'pass_invalid', '')],
        ids=['declined', 'failed-run'],
    )
    def test_an_answer_that_is_no_accept_leaves_nothing_of_it(self, invoked: bool, reason: str, note: str) -> None:
        began = self._began()
        ended = decline_offer(_ended(began), R1, 'too_large', 'five modules')

        settled = _settle(began, ended, invoked=invoked).plan

        assert _step_ids(settled) == ['s1', 'r3']
        assert settled['files'] == [A, B, D]
        assert rider_verdicts(settled) == (accepted(R3, 'r3', added=(D,)), declined(R1, reason, note))

    def test_a_new_accept_owns_the_files_it_brings(self) -> None:
        began = self._began()
        ended = accept_offer(_ended(began, step('r1b', rider=R1)), R1, ['r1b'])

        settled = _settle(began, ended)

        assert settled.fault is None
        assert settled.verdicts == (accepted(R1, 'r1b', added=(C,)),)
        assert settled.plan['files'] == [A, B, D, C]


class TestStepPlacement:
    def test_a_host_step_goes_before_the_first_pending_rider_step(self) -> None:
        steps = [step('s1', status='done'), step('r0', rider=R3, status='done'), step('s2'), step('r1', rider=R1)]

        placed = with_step_placed(steps, step('s3'))

        assert [item['id'] for item in placed] == ['s1', 'r0', 's2', 's3', 'r1']
        assert [item['id'] for item in steps] == ['s1', 'r0', 's2', 'r1']

    def test_a_host_step_goes_last_when_no_rider_step_is_pending(self) -> None:
        placed = with_step_placed([step('s1'), step('r0', rider=R3, status='done')], step('s2'))

        assert [item['id'] for item in placed] == ['s1', 'r0', 's2']

    def test_a_rider_step_goes_last(self) -> None:
        placed = with_step_placed([step('s1'), step('r1', rider=R1)], step('r2', rider=R2))

        assert [item['id'] for item in placed] == ['s1', 'r1', 'r2']


_BEFORE_MARKERS: dict[str, Any] = {
    '_session_id': 'session-1', '_created_at': '2026-12-20T00:00:00+00:00', '_task_text_fp': 'tfp:1',
    '_base_commit': 'base-1', '_finalized_at': '2026-12-20T00:00:00+00:00', '_confirmed_by': 'architect',
    '_revalidated_at': '2026-12-21T00:00:00+00:00',
}
_PASS_MARKERS: dict[str, Any] = {
    **_BEFORE_MARKERS, '_finalized_at': '2026-12-22T00:00:00+00:00', '_revalidated_at': '2026-12-22T00:00:00+00:00',
}


def _began(*steps: dict[str, Any], **extra: Any) -> dict[str, Any]:
    """The confirmed host plan a pass starts from, offering R1 and R2."""
    return opened(*(steps or (step('s1'), step('s2'))), **_BEFORE_MARKERS, **extra)


def _ended(began: dict[str, Any], *rider_steps: dict[str, Any], **changes: Any) -> dict[str, Any]:
    """*began* after a pass that added *rider_steps* and confirmed again."""
    return {**copy.deepcopy(began), **_PASS_MARKERS, 'steps': [*began['steps'], *rider_steps], **changes}


def _settle(began: dict[str, Any], ended: dict[str, Any], **changes: Any) -> RiderSettlement:
    return settle_pass(began, ended, **{'invoked': True, 'holds_host_locks': lambda _files: True, **changes})


def _step_ids(plan: dict[str, Any]) -> list[str]:
    return [item['id'] for item in plan['steps']]


class TestSettlePass:
    def test_an_answered_pass_keeps_its_steps_files_and_verdicts(self) -> None:
        began = _began()
        ended = decline_offer(
            accept_offer(_ended(began, step('r1', rider=R1)), R1, ['r1']), R2, 'too_large', 'five modules',
        )

        settled = _settle(began, ended)

        assert settled.fault is None
        assert settled.verdicts == (accepted(R1, 'r1', added=(C,)), declined(R2))
        assert _step_ids(settled.plan) == ['s1', 's2', 'r1']
        assert settled.plan['files'] == [A, B, C]
        assert rider_verdicts(settled.plan) == settled.verdicts

    def test_the_settled_plan_carries_the_lifecycle_it_began_with(self) -> None:
        began = _began()

        settled = _settle(began, _ended(began))

        assert {key: settled.plan.get(key) for key in _BEFORE_MARKERS} == _BEFORE_MARKERS

    def test_row_3_an_unanswered_offer_is_a_harness_no_verdict(self) -> None:
        began = _began()

        settled = _settle(began, _ended(began))

        assert settled.verdicts == (declined(R1, 'no_verdict'), declined(R2, 'no_verdict'))

    def test_the_verdicts_follow_the_offer_order(self) -> None:
        began = _began()
        ended = decline_offer(began, R2, 'too_large', 'five modules')

        assert [verdict.rider_id for verdict in _settle(began, ended).verdicts] == [R1, R2]

    def test_an_accept_whose_steps_are_gone_is_unanswered(self) -> None:
        began = _began()
        ended = accept_offer(_ended(began, step('r1', rider=R1)), R1, ['r1'])
        ended['steps'] = [item for item in ended['steps'] if item['id'] != 'r1']

        settled = _settle(began, ended)

        assert settled.verdicts[0] == declined(R1, 'no_verdict')
        assert settled.plan['files'] == [A, B]

    def test_an_accept_names_every_step_tagged_for_its_rider(self) -> None:
        began = _began()
        ended = accept_offer(_ended(began, step('r1', rider=R1)), R1, ['r1'])
        ended['steps'].append(step('r1b', rider=R1))

        assert _settle(began, ended).verdicts[0].step_ids == ('r1', 'r1b')

    def test_pending_steps_of_a_rider_that_was_not_accepted_go(self) -> None:
        began = _began()
        ended = decline_offer(_ended(began, step('r1', rider=R1), step('r2', rider=R2)), R1, 'too_large', 'five modules')

        assert _step_ids(_settle(began, ended).plan) == ['s1', 's2']

    def test_a_file_no_accepted_rider_brought_is_taken_back(self) -> None:
        began = _began()

        assert _settle(began, _ended(began, files=[A, B, D])).plan['files'] == [A, B]

    def test_an_earlier_carried_rider_keeps_its_verdict_and_steps(self) -> None:
        carried = accepted(R3, 'r3')
        began = _began(step('s1'), step('r3', rider=R3), _riders=[carried.to_dict()])

        settled = _settle(began, _ended(began))

        assert rider_verdicts(settled.plan)[0] == carried
        assert [verdict.rider_id for verdict in settled.verdicts] == [R1, R2]
        assert _step_ids(settled.plan) == ['s1', 'r3']


class TestPassFaults:
    def _assert_fault(self, settled: RiderSettlement, began: dict[str, Any], fault: RiderPassFault) -> None:
        assert settled.fault is fault
        assert settled.verdicts == (declined(R1, 'pass_invalid'), declined(R2, 'pass_invalid'))
        assert {key: value for key, value in settled.plan.items() if key != RIDERS_KEY} == began

    def test_the_faults(self) -> None:
        assert {fault.value for fault in RiderPassFault} == {
            'invocation_error', 'modules_changed', 'host_plan_changed', 'plan_unconfirmed', 'apply_failed',
        }

    def test_a_failed_run(self) -> None:
        began = _began()
        ended = accept_offer(_ended(began, step('r1', rider=R1)), R1, ['r1'])

        settled = _settle(began, ended, invoked=False, holds_host_locks=lambda _files: False)

        self._assert_fault(settled, began, RiderPassFault.INVOCATION_ERROR)

    def test_row_7_changed_lock_modules(self) -> None:
        began = _began()
        ended = _ended(began, step('x1'), files=[A])
        asked: list[list[str]] = []

        def holds(files: Any) -> bool:
            asked.append(list(files))
            return False

        self._assert_fault(_settle(began, ended, holds_host_locks=holds), began, RiderPassFault.MODULES_CHANGED)
        assert asked == [[A]]

    @pytest.mark.parametrize(
        'changes',
        [
            {'steps': [{**step('s1'), 'description': 'rewritten'}, step('s2')]},
            {'steps': [step('s1')]},
            {'steps': [step('s2'), step('s1')]},
            {'steps': [step('s1'), step('s2'), step('s3')]},
            {'prerequisites': [{'id': 'pre-1', 'description': 'new', 'status': 'pending'}]},
            {'files': [A]},
            {'steps': []},
        ],
        ids=['altered', 'removed', 'moved', 'untagged-added', 'prerequisite-added', 'file-dropped', 'recreated'],
    )
    def test_a_changed_host_plan(self, changes: dict[str, Any]) -> None:
        began = _began()

        self._assert_fault(_settle(began, _ended(began, **changes)), began, RiderPassFault.HOST_PLAN_CHANGED)

    def test_an_unconfirmed_plan(self) -> None:
        began = _began()
        ended = _ended(began, step('r1', rider=R1))
        del ended['_finalized_at']

        self._assert_fault(_settle(began, ended), began, RiderPassFault.PLAN_UNCONFIRMED)

    def test_a_fault_the_caller_found(self) -> None:
        began = _began()

        self._assert_fault(invalid_pass(began, RiderPassFault.APPLY_FAILED), began, RiderPassFault.APPLY_FAILED)


class TestApplyOutcomes:
    def _settled(self) -> RiderSettlement:
        began = opened(
            step('s1'), offers=(Offer(R1, (C, D)), Offer(R2, (B, C)), Offer(R3, (A,))), **_BEFORE_MARKERS,
        )
        ended = accept_offer(_ended(began, step('r1', rider=R1), step('r2', rider=R2)), R1, ['r1'])
        ended = decline_offer(accept_offer(ended, R2, ['r2']), R3, 'too_large', 'five modules')
        settled = _settle(began, ended)
        assert settled.plan['files'] == [A, B, C, D]
        return settled

    def test_a_carried_rider_gains_its_merged_keys(self) -> None:
        settled = self._settled()

        applied = apply_outcomes(settled, {
            R1: RiderOutcome(rider_id=R1, applied=RiderApplied.CARRIED, merged_keys=('k1',)),
            R2: RiderOutcome(rider_id=R2, applied=RiderApplied.CARRIED, merged_keys=()),
            R3: RiderOutcome(rider_id=R3, applied=RiderApplied.DECLINED),
        })

        assert applied.verdicts == (
            dataclasses.replace(settled.verdicts[0], merged_keys=('k1',)), *settled.verdicts[1:],
        )
        assert _step_ids(applied.plan) == _step_ids(settled.plan)
        assert applied.plan['files'] == settled.plan['files']

    @pytest.mark.parametrize(
        'outcome',
        [
            RiderOutcome(rider_id=R1, applied=RiderApplied.STALE_OFFER),
            RiderOutcome(rider_id=R1, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND),
            None,
        ],
        ids=['stale', 'skipped', 'missing'],
    )
    def test_row_6_an_accept_the_store_did_not_carry_is_demoted(self, outcome: RiderOutcome | None) -> None:
        carried = RiderOutcome(rider_id=R2, applied=RiderApplied.CARRIED)

        applied = apply_outcomes(self._settled(), {R2: carried, **({R1: outcome} if outcome else {})})

        assert applied.verdicts == (declined(R1, 'stale_offer'), accepted(R2, 'r2', added=(C,)), declined(R3))
        assert _step_ids(applied.plan) == ['s1', 'r2']
        assert applied.plan['files'] == [A, B, C]


class TestPassMode:
    @pytest.mark.parametrize('mode', [RiderMode.OBSERVE, RiderMode.OFFER])
    def test_only_shadow_mode_samples(self, mode: RiderMode) -> None:
        assert {pass_mode(mode, run_id=f'run-{i}', host_id=8500, sample=0.5) for i in range(20)} == {mode}

    def test_the_bounds(self) -> None:
        runs = [f'run-{i}' for i in range(50)]

        assert {pass_mode(RiderMode.SHADOW, run_id=run, host_id=8500, sample=0.0) for run in runs} == {RiderMode.OBSERVE}
        assert {pass_mode(RiderMode.SHADOW, run_id=run, host_id=8500, sample=1.0) for run in runs} == {RiderMode.SHADOW}

    def test_the_draw_is_a_digest_of_the_run_and_the_host(self) -> None:
        """Pinned draws: run-1 is 0.4308 for host 8500 and 0.9630 for 8501, whatever PYTHONHASHSEED is."""
        def mode(host_id: int, sample: float) -> RiderMode:
            return pass_mode(RiderMode.SHADOW, run_id='run-1', host_id=host_id, sample=sample)

        assert [mode(8500, 0.4298), mode(8500, 0.4318)] == [RiderMode.OBSERVE, RiderMode.SHADOW]
        assert [mode(8501, 0.9620), mode(8501, 0.9640)] == [RiderMode.OBSERVE, RiderMode.SHADOW]


class TestOnlyRiderSteps:
    @pytest.mark.parametrize(
        ('pending', 'only'),
        [
            ([], False),
            ([step('r1', rider=R1)], True),
            ([step('r1', rider=R1), step('r2', rider=R2)], True),
            ([step('s1'), step('r1', rider=R1)], False),
        ],
        ids=['none', 'one', 'two', 'a-host-step-too'],
    )
    def test_it_wants_a_non_empty_all_rider_list(self, pending: list[dict[str, Any]], only: bool) -> None:
        assert only_rider_steps(pending) is only


def carrying(*steps: dict[str, Any], verdicts: tuple[RiderVerdict, ...], files: tuple[str, ...] = (A, B, C)) -> dict[str, Any]:
    """A plan whose rider pass is over: *verdicts* stand and nothing is offered."""
    return plan(*steps, files=files, **{RIDERS_KEY: [verdict.to_dict() for verdict in verdicts]})


class TestJudgeCarries:
    """What each carry of a host has come to, read off its plan (sketch rows 8 to 10c)."""

    @pytest.mark.parametrize('execute_is_over', [True, False])
    @pytest.mark.parametrize(
        ('document', 'reason'),
        [
            (plan(step('s1')), RiderReleaseReason.RECORDS_LOST),
            (carrying(step('r1', rider=R1, status='done'), verdicts=(declined(R1),)), RiderReleaseReason.RECORDS_LOST),
            (carrying(step('s1'), verdicts=(accepted(R1, 'r1'),)), RiderReleaseReason.STEP_REMOVED),
            (
                carrying(step('r1', rider=R1, status='done'), verdicts=(accepted(R1, 'r1'),), files=(A, B)),
                RiderReleaseReason.FILE_DROPPED,
            ),
        ],
        ids=['no-verdict', 'declined', 'no-step', 'no-file'],
    )
    def test_a_carry_the_plan_cannot_deliver_is_released(
        self, document: dict[str, Any], reason: RiderReleaseReason, execute_is_over: bool,
    ) -> None:
        assert judge_carries(document, {R1: (C, D)}, execute_is_over=execute_is_over) == CarryJudgement(
            released={R1: reason},
        )

    def test_a_pending_step_waits_until_execute_is_over(self) -> None:
        document = carrying(
            step('r1', rider=R1, status='done'), step('r2', rider=R1), verdicts=(accepted(R1, 'r1', 'r2'),),
        )

        assert judge_carries(document, {R1: (C,)}, execute_is_over=False) == CarryJudgement(waiting=(R1,))
        assert judge_carries(document, {R1: (C,)}, execute_is_over=True) == CarryJudgement(
            released={R1: RiderReleaseReason.STEPS_UNDONE},
        )

    def test_a_rider_with_every_step_done_is_deliverable(self) -> None:
        document = carrying(
            step('s1'), step('r1', rider=R1, status='done'), step('r2', rider=R2),
            verdicts=(accepted(R1, 'r1'), accepted(R2, 'r2')),
        )

        assert judge_carries(document, {R1: (C, D), R2: (B,)}, execute_is_over=False) == CarryJudgement(
            deliverable=(R1,), waiting=(R2,),
        )

    def test_an_accept_the_store_does_not_carry_is_withdrawn(self) -> None:
        document = carrying(step('r1', rider=R1, status='done'), verdicts=(accepted(R1, 'r1'), declined(R2)))

        assert judge_carries(document, {}, execute_is_over=True) == CarryJudgement(withdrawn=(R1,))

    def test_a_plan_with_no_riders_has_nothing_to_judge(self) -> None:
        assert judge_carries(plan(step('s1')), {}, execute_is_over=True) == CarryJudgement()


class TestMayCarryRiders:
    """What the host's plan and its own text say of its carries when the store does not answer."""

    HOST_TEXT = 'Host details'
    CARRYING_TEXT = f'{HOST_TEXT}\n\n<!-- riders:begin -->\nRiders:\n- rider {R1}: Tidy — items k\n<!-- riders:end -->'
    NAMES_A_RIDER = carrying(step('r1', rider=R1, status='done'), verdicts=(accepted(R1, 'r1'),))

    @pytest.mark.parametrize(
        ('document', 'details', 'may_carry'),
        [
            (NAMES_A_RIDER, CARRYING_TEXT, True),
            (NAMES_A_RIDER, HOST_TEXT, True),
            (plan(step('s1')), CARRYING_TEXT, True),
            ({}, CARRYING_TEXT, True),
            (carrying(step('s1'), verdicts=(declined(R1),)), HOST_TEXT, False),
            (plan(step('s1')), None, False),
        ],
        ids=['both', 'plan-only', 'text-only', 'no-plan', 'declined', 'neither'],
    )
    def test_either_record_is_enough(self, document: dict[str, Any], details: str | None, may_carry: bool) -> None:
        assert may_carry_riders(document, details) is may_carry


class TestWithoutRiders:
    """The plan once some of its carries have ended: rider work out, everything else as it was."""

    def test_the_verdict_and_the_pending_steps_go_and_a_done_step_stays(self) -> None:
        document = carrying(
            step('s1'), step('r1', rider=R1, status='done'), step('r2', rider=R1), step('r3', rider=R2),
            verdicts=(accepted(R1, 'r1', 'r2'), accepted(R2, 'r3')), files=(A, B),
        )
        before = copy.deepcopy(document)

        after = without_riders(document, [R1], untouched=(), carried={R2: (B,)})

        assert document == before
        assert after == carrying(
            step('s1'), step('r1', rider=R1, status='done'), step('r3', rider=R2),
            verdicts=(accepted(R2, 'r3'),), files=(A, B),
        )

    def test_only_its_untouched_added_files_leave_the_plan(self) -> None:
        document = carrying(step('s1'), verdicts=(accepted(R1, 'r1', added=(C, D)),), files=(A, B, C, D))

        after = without_riders(document, [R1], untouched=(A, D), carried={})

        assert after == plan(step('s1'), files=(A, B, C))

    def test_a_file_a_remaining_rider_declares_becomes_its_own(self) -> None:
        document = carrying(
            step('r2', rider=R2), verdicts=(accepted(R1, 'r1', added=(C, D)), accepted(R2, 'r2')), files=(A, C, D),
        )

        after = without_riders(document, [R1], untouched=(C, D), carried={R1: (C, D), R2: (C,)})

        assert after == carrying(step('r2', rider=R2), verdicts=(accepted(R2, 'r2', added=(C,)),), files=(A, C))

    def test_riders_ending_together_leave_no_heir_among_themselves(self) -> None:
        document = carrying(verdicts=(accepted(R1, 'r1', added=(C,)), accepted(R2, 'r2')), files=(A, C))

        after = without_riders(document, [R1, R2], untouched=(C,), carried={R1: (C,), R2: (C,)})

        assert after == plan(files=(A,))

    def test_the_lifecycle_markers_and_declines_stand(self) -> None:
        markers = {'_session_id': 's', '_base_commit': 'abc', '_task_text_fp': 'tfp:1', '_finalized_at': 'now'}
        document = {**carrying(step('s1'), verdicts=(accepted(R1, 'r1'), declined(R2))), **markers}

        after = without_riders(document, [R1], untouched=(), carried={})

        assert after == {**carrying(step('s1'), verdicts=(declined(R2),)), **markers}
