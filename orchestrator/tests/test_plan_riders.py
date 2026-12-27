"""``orchestrator.plan_riders``: the plan-side rules of a rider pass, on plain plan documents.

Contract: plans/followup-riders-prd.md §4.2 and §4.3, sketch rows 3 to 7.
"""

from __future__ import annotations

import copy
import dataclasses
from dataclasses import dataclass
from typing import Any

import pytest
from shared.followup_items import MAX_FOLLOWUP_ITEMS
from shared.rider_ledger import RiderDecline, RiderVerdictKind

from orchestrator.plan_riders import (
    ARCHITECT_DECLINE_REASONS,
    DECLINE_REASONS,
    RIDER_OFFERS_KEY,
    RIDER_PLAN_KEYS,
    RIDERS_KEY,
    STEP_RIDER_KEY,
    AcceptRefusal,
    InvalidRiderRecord,
    RiderAuthority,
    RiderVerdict,
    RiderVerdictRefused,
    accept_offer,
    decline_offer,
    opened_pass,
    rider_verdicts,
    with_step_placed,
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
    return opened_pass(plan(*steps, **extra), offers, host_keys=host_keys, host_item_count=host_items)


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
