"""The ``metadata.merge_rejoin`` record: a restart rejoin's stamp plus its bounded count."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from shared.merge_rejoin_record import (
    MAX_REJOINS_BETWEEN_LANDINGS,
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RecordedVerifyFailure,
    RejoinKind,
    RejoinStamp,
)
from shared.task_metadata import parse_metadata, registered_metadata_submodel

_STAMP_SLICE = {
    'request_id': 'mr-1135b7f3',
    'outcome_kind': 'content_conflict',
    'reason': 'rebase conflict in app.py',
    'tip': 'a' * 40,
    'stamped_at': '2026-12-09T10:00:00+00:00',
    'files': ['orchestrator/src/orchestrator/app.py', 'docs/index.md'],
}


def _stamp(request_id: str = 'mr-1', kind: RejoinKind = RejoinKind.CONTENT_CONFLICT) -> RejoinStamp:
    return RejoinStamp(
        request_id=request_id,
        outcome_kind=kind,
        reason='red verify',
        tip=None,
        stamped_at='2026-12-09T10:00:00+00:00',
        files=('a.py',),
    )


def test_the_key_is_merge_rejoin_and_the_bound_is_two() -> None:
    assert MERGE_REJOIN_METADATA_KEY == 'merge_rejoin'
    assert MAX_REJOINS_BETWEEN_LANDINGS == 2


def test_an_absent_key_reads_as_the_empty_record() -> None:
    record = MergeRejoinRecord.from_metadata({'files': ['x.py']})
    assert record.count == 0
    assert record.stamp is None
    assert record == MergeRejoinRecord()


def test_a_stored_record_round_trips_unchanged() -> None:
    stored = {'count': 1, 'stamp': dict(_STAMP_SLICE)}
    record = MergeRejoinRecord.from_metadata({MERGE_REJOIN_METADATA_KEY: stored, 'other': 1})
    assert record.count == 1
    assert record.stamp is not None
    assert record.stamp.outcome_kind is RejoinKind.CONTENT_CONFLICT
    assert record.stamp.files == tuple(_STAMP_SLICE['files'])
    assert record.to_metadata() == stored


def test_a_stamp_without_a_tip_round_trips() -> None:
    stored = {'count': 2, 'stamp': {**_STAMP_SLICE, 'tip': None, 'outcome_kind': 'red_verify'}}
    record = MergeRejoinRecord.from_metadata({MERGE_REJOIN_METADATA_KEY: stored})
    assert record.stamp is not None and record.stamp.tip is None
    assert record.stamp.outcome_kind is RejoinKind.RED_VERIFY
    assert record.to_metadata() == stored


def test_a_newer_writers_field_survives_round_trip() -> None:
    stored = {'count': 0, 'stamp': None, 'x_note': 'keep'}
    assert MergeRejoinRecord.from_metadata({MERGE_REJOIN_METADATA_KEY: stored}).to_metadata() == stored


def test_rejoined_raises_the_count_and_carries_the_stamp_on_a_new_record() -> None:
    original = MergeRejoinRecord()
    stamp = _stamp()
    raised = original.rejoined(stamp)
    assert raised is not None
    assert raised.count == 1
    assert raised.stamp == stamp
    assert original.count == 0 and original.stamp is None
    again = raised.rejoined(_stamp('mr-2'))
    assert again is not None and again.count == 2
    assert again.stamp is not None and again.stamp.request_id == 'mr-2'


@pytest.mark.parametrize('field', ['count', 'stamp'])
def test_the_record_is_frozen(field: str) -> None:
    record = MergeRejoinRecord(count=1, stamp=_stamp())
    with pytest.raises(ValidationError):
        setattr(record, field, None)


@pytest.mark.parametrize('field', ['request_id', 'outcome_kind', 'reason', 'tip', 'stamped_at', 'files'])
def test_the_stamp_is_frozen(field: str) -> None:
    stamp = _stamp()
    with pytest.raises(ValidationError):
        setattr(stamp, field, None)


def test_rejoined_at_the_bound_answers_none() -> None:
    at_bound = MergeRejoinRecord(count=MAX_REJOINS_BETWEEN_LANDINGS, stamp=None)
    assert at_bound.rejoined(_stamp()) is None


def test_consumed_clears_the_stamp_and_keeps_the_count() -> None:
    consumed = MergeRejoinRecord(count=2, stamp=_stamp()).consumed()
    assert consumed.count == 2
    assert consumed.stamp is None


def test_cleared_is_the_empty_record() -> None:
    cleared = MergeRejoinRecord(count=2, stamp=_stamp()).cleared()
    assert cleared == MergeRejoinRecord()
    assert cleared.to_metadata() == {'count': 0, 'stamp': None}


@pytest.mark.parametrize(
    'count',
    [pytest.param(-1, id='negative'), pytest.param(MAX_REJOINS_BETWEEN_LANDINGS + 1, id='above_bound')],
)
def test_construction_refuses_a_count_outside_the_bound_naming_it(count: int) -> None:
    with pytest.raises(ValidationError) as caught:
        MergeRejoinRecord(count=count)
    assert 'count' in str(caught.value)
    assert str(count) in str(caught.value)


@pytest.mark.parametrize(
    ('field', 'value'),
    [
        pytest.param('outcome_kind', 'duplicate_request', id='unknown_kind'),
        pytest.param('stamped_at', 'yesterday', id='not_iso'),
        pytest.param('stamped_at', '2026-12-09T10:00:00', id='naive'),
        pytest.param('stamped_at', '2026-12-09T10:00:00+02:00', id='not_utc'),
        pytest.param('request_id', '', id='empty_request_id'),
    ],
)
def test_a_malformed_stamp_is_refused_naming_the_field_and_value(field: str, value: str) -> None:
    with pytest.raises(ValidationError) as caught:
        RejoinStamp(**{**_STAMP_SLICE, field: value})
    assert field in str(caught.value)
    assert repr(value) in str(caught.value) or value in str(caught.value)


def test_from_metadata_of_a_malformed_slice_raises_the_same_typed_error() -> None:
    with pytest.raises(ValidationError) as caught:
        MergeRejoinRecord.from_metadata(
            {MERGE_REJOIN_METADATA_KEY: {'count': 1, 'stamp': {**_STAMP_SLICE, 'stamped_at': 'yesterday'}}}
        )
    assert 'stamped_at' in str(caught.value)
    with pytest.raises(ValidationError):
        MergeRejoinRecord.from_metadata({MERGE_REJOIN_METADATA_KEY: 'not-a-dict'})


def test_parse_metadata_knows_the_key_and_raises_no_warning() -> None:
    assert registered_metadata_submodel(MERGE_REJOIN_METADATA_KEY) is MergeRejoinRecord
    blob = {MERGE_REJOIN_METADATA_KEY: {'count': 1, 'stamp': dict(_STAMP_SLICE)}}
    model, warnings = parse_metadata(blob, direction='read')
    assert warnings == []
    assert model.model_dump()[MERGE_REJOIN_METADATA_KEY] == blob[MERGE_REJOIN_METADATA_KEY]


def test_the_key_is_registered_with_dict_cardinality() -> None:
    _, warnings = parse_metadata({MERGE_REJOIN_METADATA_KEY: [{'count': 0}]}, direction='read')
    assert [(w.field, w.code) for w in warnings] == [(MERGE_REJOIN_METADATA_KEY, 'wrong_cardinality')]


_RECORDED = {'category': 'pytest', 'cause_hint': 'tests/test_x.py::test_y', 'disposition': 'branch_bug'}


def test_a_red_verify_stamps_recorded_failure_round_trips_as_a_plain_dict() -> None:
    stamp = RejoinStamp(
        **{**_STAMP_SLICE, 'outcome_kind': 'red_verify'},
        verify_failure=RecordedVerifyFailure(**_RECORDED),
    )
    rendered = MergeRejoinRecord(count=1, stamp=stamp).to_metadata()
    assert rendered['stamp']['verify_failure'] == _RECORDED
    back = MergeRejoinRecord.from_metadata({MERGE_REJOIN_METADATA_KEY: rendered})
    assert back.stamp == stamp
    assert back.stamp is not None
    assert back.stamp.verify_failure == RecordedVerifyFailure(**_RECORDED)


def test_a_red_verify_stamp_written_without_a_recorded_failure_still_validates() -> None:
    stored = {'count': 1, 'stamp': {**_STAMP_SLICE, 'outcome_kind': 'red_verify'}}
    record = MergeRejoinRecord.from_metadata({MERGE_REJOIN_METADATA_KEY: stored})
    assert record.stamp is not None
    assert record.stamp.verify_failure is None
    assert _stamp(kind=RejoinKind.RED_VERIFY).verify_failure is None


def test_a_recorded_failure_on_a_content_conflict_stamp_is_refused_naming_kind_and_field() -> None:
    with pytest.raises(ValidationError) as caught:
        RejoinStamp(**{**_STAMP_SLICE, 'outcome_kind': 'content_conflict', 'verify_failure': dict(_RECORDED)})
    assert 'content_conflict' in str(caught.value)
    assert 'verify_failure' in str(caught.value)


def test_the_recorded_failure_is_frozen_and_its_fields_default_empty() -> None:
    empty = RecordedVerifyFailure()
    assert (empty.category, empty.cause_hint, empty.disposition) == ('', '', '')
    for field in ('category', 'cause_hint', 'disposition'):
        with pytest.raises(ValidationError):
            setattr(empty, field, 'x')


@pytest.mark.parametrize('kind', list(RejoinKind))
def test_a_stamp_of_every_kind_passes_the_enforced_write_boundary(kind: RejoinKind) -> None:
    verify_failure = RecordedVerifyFailure(**_RECORDED) if kind is RejoinKind.RED_VERIFY else None
    stamp = RejoinStamp(**{**_STAMP_SLICE, 'outcome_kind': kind}, verify_failure=verify_failure)
    blob = {MERGE_REJOIN_METADATA_KEY: MergeRejoinRecord(count=1, stamp=stamp).to_metadata()}

    model, warnings = parse_metadata(blob, direction='write', enforce=True)

    assert warnings == []
    assert model.model_dump()[MERGE_REJOIN_METADATA_KEY] == blob[MERGE_REJOIN_METADATA_KEY]
