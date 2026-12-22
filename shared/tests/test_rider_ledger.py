"""``metadata.rider_ledger`` and the other rider records in ``shared.rider_ledger``, and its SLICES row.

Contract: plans/followup-riders-prd.md §4.4 and §3 decisions 7 and 11.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from shared.followup_hold_records import PromotionCause
from shared.rider_ledger import (
    RIDER_LEDGER_METADATA_KEY,
    DeferredPromotion,
    OfferedRider,
    RiderApplied,
    RiderApplyResult,
    RiderLedger,
    RiderMode,
    RiderOutcome,
    RiderSkip,
    read_rider_ledger,
)
from shared.task_metadata import parse_metadata, registered_slices

_AT = '2026-12-22T19:30:00+00:00'
_LATER = '2026-12-23T08:00:00+00:00'


def test_the_metadata_key() -> None:
    assert RIDER_LEDGER_METADATA_KEY == 'rider_ledger'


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
    assert len(RiderLedger.model_fields) == 8


def test_the_ledger_is_frozen() -> None:
    ledger = RiderLedger()

    with pytest.raises(ValidationError):
        ledger.offers = 3


def test_the_ledger_refuses_an_unknown_key() -> None:
    with pytest.raises(ValidationError):
        RiderLedger.model_validate({'offers': 1, 'surplus': True})


@pytest.mark.parametrize('field', ['offers', 'declines'])
def test_the_ledger_counters_refuse_negatives(field: str) -> None:
    with pytest.raises(ValidationError):
        RiderLedger.model_validate({field: -1})


def test_offered_returns_a_new_ledger_with_the_offer_counted() -> None:
    deferred = DeferredPromotion(by=PromotionCause.DEPENDENT, ref='4242', at=_AT, guard='rider')
    original = RiderLedger(
        offers=2,
        declines=3,
        last_offered_at=_AT,
        last_host=11,
        last_decline_reason='out_of_scope',
        carried_at=_AT,
        deliverable_at=_AT,
        deferred_promotion=deferred,
    )

    offered = original.offered(host_id=99, at=_LATER)

    assert offered is not original
    assert offered.offers == 3
    assert offered.last_host == 99
    assert offered.last_offered_at == _LATER
    assert offered.declines == 3
    assert offered.last_decline_reason == 'out_of_scope'
    assert offered.carried_at == _AT
    assert offered.deliverable_at == _AT
    assert offered.deferred_promotion == deferred
    assert original.offers == 2
    assert original.last_host == 11
    assert original.last_offered_at == _AT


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


def test_the_outcome_vocabulary_is_the_observe_arms() -> None:
    assert {applied.value for applied in RiderApplied} == {'offered', 'skipped'}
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
        RiderOutcome.model_validate({'rider_id': 7, 'applied': 'carried', 'reason': None})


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
