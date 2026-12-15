"""The typed ``metadata.early_start`` mark and its write-boundary registration."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pytest

from shared.early_start_mark import (
    EARLY_START_METADATA_KEY,
    EarlyStartMark,
    early_start_mark,
    has_early_start_mark,
)
from shared.task_metadata import parse_metadata


def test_the_mark_says_only_that_a_ledger_record_exists() -> None:
    assert early_start_mark() == {'ledger_record': True}


def test_parse_metadata_accepts_the_mark_as_a_typed_slice() -> None:
    assert EARLY_START_METADATA_KEY == 'early_start'

    metadata, warnings = parse_metadata({EARLY_START_METADATA_KEY: early_start_mark()}, direction='write')

    assert warnings == []
    assert metadata.model_extra is not None
    mark = metadata.model_extra[EARLY_START_METADATA_KEY]
    assert isinstance(mark, EarlyStartMark)
    assert mark.ledger_record is True


def test_the_reader_sees_the_mark_as_a_dict() -> None:
    assert has_early_start_mark({'early_start': early_start_mark()}) is True


def test_the_reader_sees_the_typed_slice_parse_metadata_hands_back() -> None:
    metadata, _ = parse_metadata({'early_start': early_start_mark()}, direction='read')

    assert has_early_start_mark(metadata.model_extra) is True


@pytest.mark.parametrize(
    'metadata',
    [
        None,
        {},
        {'other': 1},
        {'early_start': {'ledger_record': False}},
        {'early_start': {'predecessor': 'x'}},
        {'early_start': ['x']},
        {'early_start': 'x'},
    ],
    ids=['none', 'empty', 'no-mark', 'record-false', 'retired-predecessor-shape', 'a-list', 'a-string'],
)
def test_the_reader_answers_false_for_an_absent_or_malformed_mark(
    metadata: Mapping[str, Any] | None,
) -> None:
    assert has_early_start_mark(metadata) is False


@pytest.mark.parametrize(
    'malformed',
    [{'ledger_record': True, 'predecessor': 'x'}, {'predecessor': 'x'}, ['x']],
    ids=['an-extra-key', 'retired-predecessor-shape', 'a-list'],
)
def test_a_malformed_mark_is_warned_as_a_malformed_slice(malformed: object) -> None:
    _, warnings = parse_metadata({'early_start': malformed}, direction='write')

    slice_codes = [w.code for w in warnings if w.field == 'early_start']
    assert slice_codes
    assert 'unknown_key' not in slice_codes
    assert set(slice_codes) <= {'invalid_submodel', 'wrong_cardinality'}
