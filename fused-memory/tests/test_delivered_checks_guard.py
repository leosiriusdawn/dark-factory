"""Unit tests for fused_memory.middleware.delivered_checks_guard (task 4700).

delivered_checks_error validates the whole ``metadata.delivered_checks`` slice,
premises included, at the submit_task/update_task boundary. Mirrors
test_model_overrides_guard.py's style.
"""

from __future__ import annotations

import json

import pytest

from fused_memory.middleware.delivered_checks_guard import delivered_checks_error

_PREMISE = {'stated': 'neither file exists', 'as_of': '2026-08-24'}
_PATH_ABSENT = {'name': 'no-legacy', 'kind': 'path', 'expect': 'absent', 'paths': ['a.py']}
_GREP_PRESENT = {'name': 'has-foo', 'kind': 'grep', 'pattern': 'Foo', 'expect': 'present'}


def _metadata(*entries: object) -> dict:
    return {'delivered_checks': list(entries)}


class TestDeliveredChecksErrorAcceptance:
    @pytest.mark.parametrize('metadata', [None, {}, '', {'files': ['a.py']}])
    def test_metadata_without_delivered_checks_accepts(self, metadata):
        assert delivered_checks_error(metadata) is None

    @pytest.mark.parametrize('value', [None, []])
    def test_an_empty_slice_accepts(self, value):
        assert delivered_checks_error({'delivered_checks': value}) is None

    def test_well_formed_entries_with_and_without_a_premise_accept(self):
        metadata = _metadata({**_PATH_ABSENT, 'premise': _PREMISE}, _GREP_PRESENT)
        assert delivered_checks_error(metadata) is None

    def test_well_formed_entries_as_a_json_string_accept(self):
        metadata = json.dumps(_metadata({**_PATH_ABSENT, 'premise': _PREMISE}, _GREP_PRESENT))
        assert delivered_checks_error(metadata) is None


def _assert_rejected(result: dict | None) -> dict:
    assert result is not None
    assert result['error_type'] == 'ValidationError'
    assert result['error']
    assert result['hint']
    return result


class TestDeliveredChecksErrorRejection:
    @pytest.mark.parametrize(
        ('premise', 'field_path'),
        [
            ({'stated': 's', 'as_of': '2026-8-24'}, 'premise.as_of'),
            ({'as_of': '2026-08-24'}, 'premise.stated'),
            ({**_PREMISE, 'evidence': 'ls'}, 'premise.evidence'),
        ],
        ids=['bad-as_of', 'no-stated', 'extra-key'],
    )
    def test_a_malformed_premise_is_rejected_naming_the_entry_and_field(self, premise, field_path):
        result = _assert_rejected(
            delivered_checks_error(_metadata(_GREP_PRESENT, {**_PATH_ABSENT, 'premise': premise}))
        )
        assert 'metadata.delivered_checks[1]' in result['error']
        assert 'no-legacy' in result['error']
        assert field_path in result['error']
        (invalid,) = result['invalid_entries']
        assert invalid['index'] == 1
        assert invalid['name'] == 'no-legacy'
        assert invalid['loc'] == field_path
        assert invalid['msg']

    def test_a_malformed_predicate_is_rejected(self):
        result = _assert_rejected(
            delivered_checks_error(_metadata({'name': 'c', 'kind': 'grep', 'expect': 'present'}))
        )
        assert 'metadata.delivered_checks[0]' in result['error']
        assert result['invalid_entries'][0]['index'] == 0

    def test_a_non_list_slice_is_rejected(self):
        result = _assert_rejected(delivered_checks_error({'delivered_checks': _PATH_ABSENT}))
        assert 'metadata.delivered_checks' in result['error']

    def test_a_non_dict_entry_is_rejected(self):
        result = _assert_rejected(delivered_checks_error(_metadata('no-legacy')))
        assert 'metadata.delivered_checks[0]' in result['error']

    def test_the_first_bad_entry_is_named_when_two_are_bad(self):
        bad = {**_PATH_ABSENT, 'premise': {'stated': 's', 'as_of': 'later'}}
        result = _assert_rejected(delivered_checks_error(_metadata(_GREP_PRESENT, bad, bad)))
        assert result['invalid_entries'][0]['index'] == 1

    def test_the_hint_shows_the_premise_shape_and_points_at_the_contract(self):
        result = _assert_rejected(
            delivered_checks_error(_metadata({**_PATH_ABSENT, 'premise': 'last week'}))
        )
        assert 'docs/task-authoring.md' in result['hint']
        assert 'YYYY-MM-DD' in result['hint']
