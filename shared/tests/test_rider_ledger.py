"""``metadata.rider_ledger`` and the other rider records in ``shared.rider_ledger``, and its SLICES row.

Contract: plans/followup-riders-prd.md §4.4 and §3 decisions 7 and 11.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from shared.followup_hold_records import PromotionCause
from shared.followup_items import FollowupItem
from shared.rider_ledger import (
    CALLER_RELEASE_REASONS,
    RIDER_LEDGER_METADATA_KEY,
    RIDER_OF_METADATA_KEY,
    CarriedHost,
    DeferredPromotion,
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderDecline,
    RiderLedger,
    RiderMode,
    RiderOutcome,
    RiderRelease,
    RiderReleaseReason,
    RiderSkip,
    RiderStamp,
    RiderVerdictKind,
    changed_rider_keys,
    promotion_is_deferrable,
    read_rider_ledger,
)
from shared.task_metadata import parse_metadata, registered_slices

_AT = '2026-12-22T19:30:00+00:00'
_LATER = '2026-12-23T08:00:00+00:00'
_ITEM = FollowupItem(key='k1', summary='Tidy a', files=('a.py',), origin_task='501')


def _carried_host() -> CarriedHost:
    return CarriedHost(text_fp_before='tfp:1', text_fp_after='tfp:2', details='Riders', followup_items=(_ITEM,))


def _full_ledger() -> RiderLedger:
    return RiderLedger(
        offers=2,
        declines=3,
        last_offered_at=_AT,
        last_host=11,
        last_decline_reason='too_large',
        carried_at=_AT,
        merged_keys=('k0',),
        deliverable_at=_AT,
        deferred_promotion=DeferredPromotion(by=PromotionCause.DEPENDENT, ref='4242', at=_AT, guard='rider'),
        waited_on_host=True,
        releases=1,
        last_release_reason='host_stalled',
    )


def test_the_metadata_keys() -> None:
    assert RIDER_LEDGER_METADATA_KEY == 'rider_ledger'
    assert RIDER_OF_METADATA_KEY == 'rider_of'


def test_every_ledger_field_has_a_default() -> None:
    ledger = RiderLedger()

    assert ledger.offers == 0
    assert ledger.declines == 0
    assert ledger.last_offered_at is None
    assert ledger.last_host is None
    assert ledger.last_decline_reason is None
    assert ledger.carried_at is None
    assert ledger.deliverable_at is None
    assert ledger.deferred_promotion is None
    assert ledger.merged_keys == ()
    assert ledger.waited_on_host is False
    assert ledger.releases == 0
    assert ledger.last_release_reason is None
    assert len(RiderLedger.model_fields) == 12


def test_the_ledger_is_frozen() -> None:
    ledger = RiderLedger()

    with pytest.raises(ValidationError):
        ledger.offers = 3


def test_the_ledger_refuses_an_unknown_key() -> None:
    with pytest.raises(ValidationError):
        RiderLedger.model_validate({'offers': 1, 'surplus': True})


@pytest.mark.parametrize('field', ['offers', 'declines', 'releases'])
def test_the_ledger_counters_refuse_negatives(field: str) -> None:
    with pytest.raises(ValidationError):
        RiderLedger.model_validate({field: -1})


def _assert_only_changed(before: RiderLedger, after: RiderLedger, **changed: object) -> None:
    assert after is not before
    assert before == _full_ledger()
    assert after.model_dump() == {**before.model_dump(), **changed}


def test_a_ledger_no_host_ever_carried_dumps_only_the_first_release_keys() -> None:
    """An orchestrator still on the release before a field refuses it as an unknown key."""
    ledger = RiderLedger(offers=1, last_host=11, last_offered_at=_AT)

    assert ledger.model_dump(mode='json', exclude_none=True) == {
        'offers': 1, 'declines': 0, 'last_host': 11, 'last_offered_at': _AT,
    }
    assert _full_ledger().model_dump(mode='json')['merged_keys'] == ['k0']
    assert RiderLedger.model_validate(ledger.model_dump(mode='json')) == ledger


def test_offered_returns_a_new_ledger_with_the_offer_counted() -> None:
    original = _full_ledger()

    _assert_only_changed(
        original, original.offered(host_id=99, at=_LATER), offers=3, last_host=99, last_offered_at=_LATER,
    )


def test_declined_returns_a_new_ledger_with_the_decline_counted() -> None:
    original = _full_ledger()

    _assert_only_changed(
        original, original.declined(RiderDecline.DIFFERENT_INTENT), declines=4, last_decline_reason='different_intent',
    )


def test_carried_returns_a_new_ledger_stamped_with_the_carry() -> None:
    original = _full_ledger()

    _assert_only_changed(
        original, original.carried(at=_LATER, merged_keys=('k1', 'k2'), waited_on_host=False),
        carried_at=_LATER, merged_keys=('k1', 'k2'), waited_on_host=False,
    )
    assert RiderLedger().carried(at=_AT, merged_keys=(), waited_on_host=True).waited_on_host is True


def test_the_carry_stamps_are_dumped_only_once_set() -> None:
    dumped = RiderLedger(offers=1).carried(at=_AT, merged_keys=(), waited_on_host=False).model_dump(mode='json')

    assert {'merged_keys', 'waited_on_host', 'releases', 'last_release_reason'}.isdisjoint(dumped)


def test_the_first_deliverability_stamp_stands_until_it_is_withdrawn() -> None:
    original = _full_ledger()

    assert original.deliverable(_LATER) == original
    _assert_only_changed(original, original.undeliverable(), deliverable_at=None)
    _assert_only_changed(original, original.undeliverable().deliverable(_LATER), deliverable_at=_LATER)


def test_the_first_deferred_cause_is_kept() -> None:
    first = DeferredPromotion(by=PromotionCause.CITATION, ref='F-1', at=_AT, guard='rider')
    second = DeferredPromotion(by=PromotionCause.PACK, ref=None, at=_LATER, guard='rider')

    deferring = RiderLedger(offers=1).deferring(first)

    assert deferring.deferred_promotion == first
    assert deferring.deferring(second) == deferring


_CARRY_ENDED = {
    'carried_at': None, 'merged_keys': (), 'waited_on_host': False, 'deliverable_at': None, 'deferred_promotion': None,
}


def _without_empty(dumped: dict[str, object]) -> dict[str, object]:
    return {key: value for key, value in dumped.items() if value}


def test_closing_clears_the_carry_and_keeps_the_history() -> None:
    before = _full_ledger()

    closed = before.closed()

    assert before == _full_ledger()
    assert _without_empty(closed.model_dump()) == _without_empty({**before.model_dump(), **_CARRY_ENDED})


def test_a_release_also_counts_and_names_its_reason() -> None:
    before = _full_ledger()

    released = before.released(RiderReleaseReason.STEPS_UNDONE)

    assert released == before.closed().model_copy(update={'releases': 2, 'last_release_reason': 'steps_undone'})
    assert RiderLedger.model_validate(released.model_dump(mode='json')) == released


def test_read_rider_ledger_answers_an_empty_ledger_when_the_key_is_absent() -> None:
    assert read_rider_ledger({'files': ['a.py']}) == RiderLedger()


def test_read_rider_ledger_parses_a_present_ledger() -> None:
    metadata = {RIDER_LEDGER_METADATA_KEY: {'offers': 2, 'declines': 1, 'last_host': 7}}

    assert read_rider_ledger(metadata) == RiderLedger(offers=2, declines=1, last_host=7)


@pytest.mark.parametrize('value', [[{'offers': 1}], {'offers': 'x'}], ids=['list', 'non-int-offers'])
def test_read_rider_ledger_raises_on_a_malformed_value(value: object) -> None:
    with pytest.raises(ValidationError):
        read_rider_ledger({RIDER_LEDGER_METADATA_KEY: value})


@pytest.mark.parametrize(
    'cause',
    [PromotionCause.DEPENDENT, PromotionCause.CITATION, PromotionCause.COMBINE, PromotionCause.PACK],
)
def test_a_deferred_promotion_accepts_every_deferrable_cause(cause: PromotionCause) -> None:
    deferred = DeferredPromotion(by=cause, ref=None, at=_AT, guard='rider')

    assert deferred.by is cause


@pytest.mark.parametrize('cause', [PromotionCause.HUMAN, PromotionCause.RIDER])
def test_a_deferred_promotion_refuses_human_and_rider(cause: PromotionCause) -> None:
    with pytest.raises(ValidationError, match='decision 11'):
        DeferredPromotion(by=cause, ref=None, at=_AT, guard='rider')


@pytest.mark.parametrize('cause', list(PromotionCause))
def test_a_promotion_is_deferrable_unless_a_human_or_a_close_makes_it(cause: PromotionCause) -> None:
    assert promotion_is_deferrable(cause) is (cause not in {PromotionCause.HUMAN, PromotionCause.RIDER})


def test_a_deferred_promotion_names_only_the_rider_guard() -> None:
    with pytest.raises(ValidationError):
        DeferredPromotion.model_validate({'by': 'pack', 'ref': None, 'at': _AT, 'guard': 'other'})


def test_a_deferred_promotion_is_frozen() -> None:
    deferred = DeferredPromotion(by=PromotionCause.PACK, ref=None, at=_AT, guard='rider')

    with pytest.raises(ValidationError):
        deferred.at = _LATER


def test_the_rider_modes_are_the_three_enumerated() -> None:
    assert {mode.value for mode in RiderMode} == {'observe', 'shadow', 'offer'}


def test_an_offered_rider_parses_the_wire_dict() -> None:
    assert OfferedRider.model_validate({'rider_id': 7, 'rank': 1}) == OfferedRider(rider_id=7, rank=1)


def test_an_offered_rider_accepts_a_numeric_string_id() -> None:
    assert OfferedRider.model_validate({'rider_id': '7', 'rank': 2}).rider_id == 7


def test_an_offered_rider_refuses_rank_zero() -> None:
    with pytest.raises(ValidationError):
        OfferedRider.model_validate({'rider_id': 7, 'rank': 0})


def test_an_offered_rider_refuses_an_unknown_key() -> None:
    with pytest.raises(ValidationError):
        OfferedRider.model_validate({'rider_id': 7, 'rank': 1, 'relation': 'sibling'})


def test_the_verdict_vocabulary() -> None:
    assert {kind.value for kind in RiderVerdictKind} == {'accept', 'decline'}
    assert {reason.value for reason in RiderDecline} == {
        'different_intent', 'outside_plan_keys', 'too_large', 'already_done', 'other',
        'no_verdict', 'stale_offer', 'items_cap', 'pass_invalid',
    }


@pytest.mark.parametrize(
    ('verdict', 'reason'),
    [(None, None), ('accept', None), ('decline', 'too_large')],
    ids=['unanswered', 'accept', 'decline-with-reason'],
)
def test_an_offered_rider_carries_its_answer(verdict: str | None, reason: str | None) -> None:
    offer = OfferedRider.model_validate({'rider_id': 7, 'rank': 1, 'verdict': verdict, 'reason': reason})

    assert (offer.verdict, offer.reason) == (verdict, reason)


@pytest.mark.parametrize(
    ('verdict', 'reason'),
    [('decline', None), ('accept', 'too_large'), (None, 'too_large')],
    ids=['decline-no-reason', 'accept-with-reason', 'unanswered-with-reason'],
)
def test_an_offered_rider_refuses_a_reason_that_contradicts_its_verdict(
    verdict: str | None, reason: str | None,
) -> None:
    with pytest.raises(ValidationError, match='reason exactly when') as raised:
        OfferedRider.model_validate({'rider_id': 7, 'rank': 1, 'verdict': verdict, 'reason': reason})

    assert f'verdict={verdict!r}' in str(raised.value)
    assert f'reason={reason!r}' in str(raised.value)


def test_an_offered_rider_refuses_a_decline_reason_outside_the_vocabulary() -> None:
    with pytest.raises(ValidationError):
        OfferedRider.model_validate({'rider_id': 7, 'rank': 1, 'verdict': 'decline', 'reason': 'out_of_scope'})


def test_the_outcome_vocabulary() -> None:
    assert {applied.value for applied in RiderApplied} == {
        'offered', 'skipped', 'carried', 'declined', 'stale_offer', 'shadow',
    }
    assert {reason.value for reason in RiderSkip} == {'not_found', 'ledger_malformed'}


@pytest.mark.parametrize(
    ('applied', 'reason'),
    [(RiderApplied.OFFERED, None), (RiderApplied.SKIPPED, RiderSkip.NOT_FOUND)],
    ids=['offered-no-reason', 'skipped-with-reason'],
)
def test_an_outcome_carries_a_reason_exactly_when_skipped(applied: RiderApplied, reason: RiderSkip | None) -> None:
    assert RiderOutcome(rider_id=7, applied=applied, reason=reason).reason is reason


@pytest.mark.parametrize(
    ('applied', 'reason'),
    [(RiderApplied.OFFERED, RiderSkip.NOT_FOUND), (RiderApplied.SKIPPED, None)],
    ids=['offered-with-reason', 'skipped-no-reason'],
)
def test_an_outcome_refuses_a_reason_that_contradicts_applied(applied: RiderApplied, reason: RiderSkip | None) -> None:
    with pytest.raises(ValueError, match='reason exactly when it is skipped') as raised:
        RiderOutcome(rider_id=7, applied=applied, reason=reason)

    assert f'applied={applied.value!r}' in str(raised.value)


def test_an_outcome_refuses_an_applied_value_outside_the_vocabulary() -> None:
    with pytest.raises(ValidationError):
        RiderOutcome.model_validate({'rider_id': 7, 'applied': 'promoted', 'reason': None})


def test_a_carried_outcome_names_the_keys_it_merged() -> None:
    assert RiderOutcome(rider_id=7, applied=RiderApplied.CARRIED, merged_keys=('k1',)).merged_keys == ('k1',)
    assert RiderOutcome(rider_id=7, applied=RiderApplied.CARRIED).merged_keys == ()


@pytest.mark.parametrize('applied', [applied for applied in RiderApplied if applied is not RiderApplied.CARRIED])
def test_only_a_carried_outcome_names_merged_keys(applied: RiderApplied) -> None:
    reason = RiderSkip.NOT_FOUND if applied is RiderApplied.SKIPPED else None

    with pytest.raises(ValidationError, match='merged_keys only when it is carried') as raised:
        RiderOutcome(rider_id=7, applied=applied, reason=reason, merged_keys=('k1',))

    assert f'applied={applied.value!r}' in str(raised.value)


_CARRIED = RiderOutcome(rider_id=7, applied=RiderApplied.CARRIED, merged_keys=('k1',))
_DECLINED = RiderOutcome(rider_id=8, applied=RiderApplied.DECLINED)


def test_the_apply_result_carries_the_host_when_a_rider_is_carried() -> None:
    result = RiderApplyResult(host_id=500, outcomes=(_CARRIED, _DECLINED), host=_carried_host())

    assert RiderApplyResult.model_validate_json(result.model_dump_json()) == result


@pytest.mark.parametrize(
    ('outcomes', 'host', 'named'),
    [((_CARRIED, _DECLINED), None, 'carried riders [7], host=None'),
     ((_DECLINED,), _carried_host(), 'carried riders [], host=')],
    ids=['carried-no-host', 'host-nothing-carried'],
)
def test_the_apply_result_refuses_a_host_that_contradicts_its_outcomes(
    outcomes: tuple[RiderOutcome, ...], host: CarriedHost | None, named: str,
) -> None:
    with pytest.raises(ValidationError, match='host record exactly when') as raised:
        RiderApplyResult(host_id=500, outcomes=outcomes, host=host)

    assert named in str(raised.value)


def test_the_apply_result_round_trips_its_wire_dict() -> None:
    result = RiderApplyResult(
        host_id=500,
        outcomes=(
            RiderOutcome(rider_id=7, applied=RiderApplied.OFFERED),
            RiderOutcome(rider_id=8, applied=RiderApplied.SKIPPED, reason=RiderSkip.NOT_FOUND),
        ),
    )
    wire = {
        'host_id': 500,
        'outcomes': [
            {'rider_id': 7, 'applied': 'offered', 'reason': None},
            {'rider_id': 8, 'applied': 'skipped', 'reason': 'not_found'},
        ],
    }

    assert result.model_dump(mode='json') == wire
    assert RiderApplyResult.model_validate(wire) == result


def test_the_release_reasons() -> None:
    assert {reason.value for reason in RiderReleaseReason} == {
        'steps_undone', 'step_removed', 'file_dropped', 'records_lost', 'not_deliverable',
        'host_not_merged', 'host_cancelled', 'host_stalled', 'close_failed', 'human',
    }
    assert {reason.value for reason in CALLER_RELEASE_REASONS} == {
        'human', 'steps_undone', 'step_removed', 'file_dropped', 'records_lost',
    }


@pytest.mark.parametrize('host', [None, _carried_host()], ids=['no-host', 'host'])
def test_a_release_round_trips(host: CarriedHost | None) -> None:
    release = RiderRelease(host_id=500, rider_id=7, released=True, host=host)

    assert RiderRelease.model_validate_json(release.model_dump_json()) == release


def test_a_stamp_round_trips() -> None:
    stamp = RiderStamp(host_id=500, rider_id=7, stamped=False)

    assert stamp.model_dump(mode='json') == {'host_id': 500, 'rider_id': 7, 'stamped': False}
    assert RiderStamp.model_validate_json(stamp.model_dump_json()) == stamp


@pytest.mark.parametrize(
    ('model', 'wire'),
    [(RiderRelease, {'host_id': 500, 'rider_id': 7, 'released': True, 'host': None}),
     (RiderStamp, {'host_id': 500, 'rider_id': 7, 'stamped': True})],
    ids=['release', 'stamp'],
)
def test_a_reply_record_refuses_an_unknown_key(model: type[RiderRelease] | type[RiderStamp], wire: dict[str, object]) -> None:
    assert model.model_validate(wire).rider_id == 7
    with pytest.raises(ValidationError):
        model.model_validate({**wire, 'surplus': True})


def test_rider_ledger_is_a_dict_slice_of_its_model() -> None:
    spec = registered_slices()[RIDER_LEDGER_METADATA_KEY]

    assert spec.model is RiderLedger
    assert spec.cardinality == 'dict'


def test_a_valid_ledger_parses_without_a_schema_warning() -> None:
    metadata, warnings = parse_metadata({RIDER_LEDGER_METADATA_KEY: {'offers': 2}}, direction='write', enforce=True)

    assert warnings == []
    assert metadata.model_extra is not None
    assert metadata.model_extra[RIDER_LEDGER_METADATA_KEY] == RiderLedger(offers=2)


def test_a_list_shaped_ledger_warns_wrong_cardinality() -> None:
    _, warnings = parse_metadata({RIDER_LEDGER_METADATA_KEY: [{'offers': 2}]}, direction='read')

    assert [(w.field, w.code) for w in warnings] == [(RIDER_LEDGER_METADATA_KEY, 'wrong_cardinality')]


def test_rider_of_is_a_known_key() -> None:
    _, warnings = parse_metadata({RIDER_OF_METADATA_KEY: 7}, direction='write')

    assert warnings == []


_STORED = {'rider_of': 500, 'rider_ledger': {'offers': 2}, 'files': ['a.py']}


@pytest.mark.parametrize(
    ('stored', 'payload', 'replace', 'changed'),
    [
        ({}, {'files': ['a.py']}, False, ()),
        ({}, {'files': ['a.py']}, True, ()),
        ({}, {'rider_of': 7}, False, ('rider_of',)),
        ({}, {'rider_of': 7, 'rider_ledger': {}}, True, ('rider_of', 'rider_ledger')),
        ({}, {'rider_of': None}, False, ('rider_of',)),
        (_STORED, {'files': ['b.py']}, False, ()),
        (_STORED, {'rider_of': 500, 'rider_ledger': {'offers': 2}}, False, ()),
        (_STORED, _STORED, True, ()),
        (_STORED, {'rider_of': 501}, False, ('rider_of',)),
        (_STORED, {'rider_ledger': {'offers': 3}}, False, ('rider_ledger',)),
        (_STORED, {'files': ['b.py']}, True, ('rider_of', 'rider_ledger')),
        (_STORED, {'rider_ledger': {'offers': 2}}, True, ('rider_of',)),
    ],
    ids=[
        'none-merge', 'none-replace', 'add-merge', 'add-both-replace', 'add-null-merge', 'silent-merge',
        'echo-merge', 'echo-replace', 'alter-rider-of', 'alter-ledger', 'replace-omits-both', 'replace-omits-one',
    ],
)
def test_changed_rider_keys_names_what_a_write_would_change(
    stored: dict[str, object], payload: dict[str, object], replace: bool, changed: tuple[str, ...],
) -> None:
    assert changed_rider_keys(stored, payload, replace=replace) == changed
