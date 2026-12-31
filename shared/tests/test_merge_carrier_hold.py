"""The merge carrier hold's stored forms: a record, the legacy literal true, or malformed."""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from shared.merge_carrier_hold import (
    CARRIER_HOLD_RECORD_SHAPE,
    MERGE_CARRIER_HOLD_KEY,
    CarrierHoldRecord,
    LegacyCarrierHold,
    MalformedCarrierHold,
    carrier_held,
    parse_carrier_hold,
)

RECORD = {
    'holder': 'prd-session x',
    'since': '2026-12-31T09:00:00Z',
    'reason': 'lands the x PRD family',
}


def _without(field: str) -> dict[str, Any]:
    return {key: value for key, value in RECORD.items() if key != field}


def test_a_full_record_holds() -> None:
    metadata = {MERGE_CARRIER_HOLD_KEY: RECORD}

    assert parse_carrier_hold(metadata) == CarrierHoldRecord(
        holder='prd-session x',
        since=datetime(2026, 12, 31, 9, 0, tzinfo=UTC),
        reason='lands the x PRD family',
    )
    assert carrier_held(metadata)


def test_a_since_with_another_offset_is_normalised_to_utc() -> None:
    hold = parse_carrier_hold(
        {MERGE_CARRIER_HOLD_KEY: {**RECORD, 'since': '2026-12-31T11:00:00+02:00'}},
    )

    assert isinstance(hold, CarrierHoldRecord)
    assert hold.since == datetime(2026, 12, 31, 9, 0, tzinfo=UTC)
    assert hold.since.utcoffset() == timedelta(0)


def test_the_literal_true_holds_as_the_legacy_form() -> None:
    metadata = {MERGE_CARRIER_HOLD_KEY: True}

    assert parse_carrier_hold(metadata) == LegacyCarrierHold()
    assert carrier_held(metadata)


@pytest.mark.parametrize('metadata', [
    None, {}, {MERGE_CARRIER_HOLD_KEY: False}, {MERGE_CARRIER_HOLD_KEY: None},
])
def test_no_hold(metadata: dict[str, Any] | None) -> None:
    assert parse_carrier_hold(metadata) is None
    assert not carrier_held(metadata)


@pytest.mark.parametrize(('value', 'names'), [
    ('yes', "'yes'"),
    ('true', "'true'"),
    (1, '1'),
    ([], '[]'),
    ({}, 'holder'),
    (_without('holder'), 'holder'),
    (_without('since'), 'since'),
    (_without('reason'), 'reason'),
    ({**RECORD, 'holder': '  '}, 'holder'),
    ({**RECORD, 'reason': ''}, 'reason'),
    ({**RECORD, 'holder': 7}, 'holder'),
    ({**RECORD, 'since': 'yesterday'}, 'since'),
    ({**RECORD, 'since': '2026-12-31T09:00:00'}, 'since'),
    ({**RECORD, 'since': 1798707600}, 'since'),
    ({**RECORD, 'since': '0001-01-01T00:00:00+23:00'}, 'since'),
])
def test_a_malformed_value_is_refused_and_does_not_hold(value: object, names: str) -> None:
    metadata = {MERGE_CARRIER_HOLD_KEY: value}

    with pytest.raises(MalformedCarrierHold) as refused:
        parse_carrier_hold(metadata)

    problem = str(refused.value).removesuffix(CARRIER_HOLD_RECORD_SHAPE)
    assert MERGE_CARRIER_HOLD_KEY in problem
    assert names in problem
    assert not carrier_held(metadata)


def test_the_shape_constant_names_the_records_fields() -> None:
    assert set(json.loads(CARRIER_HOLD_RECORD_SHAPE)) == {
        field.name for field in dataclasses.fields(CarrierHoldRecord)
    }
