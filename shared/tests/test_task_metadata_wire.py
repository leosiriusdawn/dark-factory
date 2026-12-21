"""Tests for shared.task_metadata_wire — a task's ``metadata`` wire value and the two write axes.

The value contract is a tri-state: ``{}`` for absent (``None`` or exactly
``''``), the dict itself for readable metadata, and ``None`` only for metadata
that is present but unreadable. Every such case must return, never raise.

The write-axis contract: ``metadata_mode`` (required with metadata, refused
without it) and ``text_mode`` (``details``/``prompt`` only) are checked by one
function, :func:`write_modes`, whose refusal is a :class:`WriteModeError`.
"""
from __future__ import annotations

from typing import get_args

import pytest

from shared.mcp_envelope import McpErrorType, error_envelope, wire_error_type
from shared.task_metadata_wire import (
    METADATA_MODES,
    TEXT_MODES,
    MetadataMode,
    TextMode,
    WriteModeError,
    coerce_task_metadata,
    resolve_wire_write_modes,
    write_modes,
)


class TestAbsent:
    @pytest.mark.parametrize('raw', [None, ''])
    def test_absent_is_empty_dict(self, raw):
        assert coerce_task_metadata(raw) == {}

    def test_absent_result_is_fresh_not_shared(self):
        first = coerce_task_metadata(None)
        second = coerce_task_metadata(None)
        assert first is not None
        assert first is not second
        first['k'] = 1
        assert coerce_task_metadata(None) == {}
        assert coerce_task_metadata('') == {}


class TestReadable:
    def test_dict_is_returned_as_the_same_object(self):
        d = {'a': 1}
        assert coerce_task_metadata(d) is d

    def test_empty_dict_is_a_dict(self):
        assert coerce_task_metadata({}) == {}

    def test_json_object_string_is_decoded(self):
        assert coerce_task_metadata('{"a": 1, "files": ["x.py"]}') == {
            'a': 1,
            'files': ['x.py'],
        }


class TestUnreadable:
    @pytest.mark.parametrize(
        'raw', ['{not json', '   ', '[1,2]', '"x"', '42', 'null', 'true']
    )
    def test_string_that_is_not_a_json_object_is_none(self, raw):
        assert coerce_task_metadata(raw) is None

    @pytest.mark.parametrize(
        'raw', [[], ['cross_repo'], (), 42, 3.5, True, False, object(), b'{}']
    )
    def test_non_string_non_dict_is_none(self, raw):
        assert coerce_task_metadata(raw) is None


# ---------------------------------------------------------------------------
# The two write axes
# ---------------------------------------------------------------------------


class TestModeSets:
    def test_metadata_modes_are_the_literal_members(self):
        assert get_args(MetadataMode) == METADATA_MODES
        assert set(METADATA_MODES) == {'merge', 'additive', 'replace'}

    def test_text_modes_are_the_literal_members(self):
        assert get_args(TextMode) == TEXT_MODES
        assert set(TEXT_MODES) == {'replace', 'append'}


def _modes(
    *, metadata_present: bool = False, metadata_mode: str | None = None,
    text_present: bool = False, text_mode: str = 'replace',
):
    return write_modes(
        metadata_present=metadata_present, metadata_mode=metadata_mode,
        text_present=text_present, text_mode=text_mode,
    )


class TestLegalCombinations:
    def test_nothing_sent_resolves_to_no_metadata_mode_and_replace(self):
        assert write_modes(metadata_present=False, metadata_mode=None, text_present=False) == (
            None, 'replace',
        )

    @pytest.mark.parametrize('mode', ['merge', 'additive', 'replace'])
    @pytest.mark.parametrize('text_present', [False, True])
    def test_metadata_with_each_mode_and_replace_text(self, mode, text_present):
        assert _modes(metadata_present=True, metadata_mode=mode, text_present=text_present) == (
            mode, 'replace',
        )

    @pytest.mark.parametrize('mode', ['merge', 'additive', 'replace'])
    def test_the_axes_are_independent(self, mode):
        assert _modes(
            metadata_present=True, metadata_mode=mode, text_present=True, text_mode='append',
        ) == (mode, 'append')

    def test_text_append_alone(self):
        assert _modes(text_present=True, text_mode='append') == (None, 'append')

    def test_text_replace_alone(self):
        assert _modes(text_present=True) == (None, 'replace')

    def test_text_replace_with_no_text_is_accepted(self):
        assert _modes(text_mode='replace') == (None, 'replace')


def _refusal(**kwargs) -> WriteModeError:
    with pytest.raises(WriteModeError) as excinfo:
        _modes(**kwargs)
    return excinfo.value


class TestRefusals:
    def test_metadata_without_a_mode_is_refused(self):
        exc = _refusal(metadata_present=True)
        assert (exc.code, exc.field, exc.value, exc.allowed) == (
            'metadata_mode_required', 'metadata_mode', None, METADATA_MODES,
        )

    @pytest.mark.parametrize('metadata_present', [True, False])
    def test_an_invalid_metadata_mode_outranks_presence(self, metadata_present):
        exc = _refusal(metadata_present=metadata_present, metadata_mode='append')
        assert (exc.code, exc.field, exc.value, exc.allowed) == (
            'invalid_metadata_mode', 'metadata_mode', 'append', METADATA_MODES,
        )

    @pytest.mark.parametrize('mode', ['merge', 'additive', 'replace'])
    def test_a_mode_without_metadata_is_refused(self, mode):
        exc = _refusal(metadata_mode=mode)
        assert (exc.code, exc.field, exc.value, exc.allowed) == (
            'metadata_mode_without_metadata', 'metadata_mode', mode, METADATA_MODES,
        )

    @pytest.mark.parametrize('text_present', [True, False])
    def test_an_invalid_text_mode_is_refused(self, text_present):
        exc = _refusal(text_present=text_present, text_mode='prepend')
        assert (exc.code, exc.field, exc.value, exc.allowed) == (
            'invalid_text_mode', 'text_mode', 'prepend', TEXT_MODES,
        )

    def test_text_append_without_text_is_refused(self):
        exc = _refusal(metadata_present=True, metadata_mode='merge', text_mode='append')
        assert (exc.code, exc.field, exc.value, exc.allowed) == (
            'text_mode_without_text', 'text_mode', 'append', TEXT_MODES,
        )

    def test_write_mode_error_is_a_value_error_with_a_declared_code(self):
        exc = _refusal(metadata_present=True)
        assert isinstance(exc, ValueError)
        assert wire_error_type(exc) == 'WriteModeError'
        assert McpErrorType.WRITE_MODE.value == 'WriteModeError'


class TestErrorDict:
    def test_the_dict_carries_the_envelope_and_the_refusal(self):
        exc = _refusal(metadata_mode='merge')
        payload = exc.to_error_dict()

        assert set(error_envelope(exc)) <= set(payload)
        assert payload['success'] is False
        assert payload['error'] == 'metadata_mode_without_metadata'
        assert payload['error_type'] == McpErrorType.WRITE_MODE.value
        assert payload['field'] == 'metadata_mode'
        assert payload['value'] == 'merge'
        assert list(payload['allowed']) == list(METADATA_MODES)
        assert 'metadata_mode' in payload['hint']
        assert 'repaired_call' not in payload


_CALL = {'id': '7', 'project_root': '/p'}


def _wire(call: dict) -> dict:
    refused = resolve_wire_write_modes(call)
    assert isinstance(refused, dict), refused
    return refused


class TestRepairedCall:
    def test_metadata_without_a_mode_repairs_to_merge(self):
        call = {**_CALL, 'metadata': {'k': 1}}
        refused = _wire(call)
        assert refused['error'] == 'metadata_mode_required'
        assert refused['repaired_call'] == {**call, 'metadata_mode': 'merge'}

    def test_append_true_on_metadata_repairs_to_additive(self):
        call = {**_CALL, 'metadata': {'k': 1}, 'append': True}
        refused = _wire(call)
        assert refused['error'] == 'append_retired'
        assert refused['error_type'] == 'WriteModeError'
        assert refused['field'] == 'append'
        assert refused['repaired_call'] == {**_CALL, 'metadata': {'k': 1}, 'metadata_mode': 'additive'}

    @pytest.mark.parametrize('column', ['details', 'prompt'])
    def test_append_true_on_text_repairs_to_text_mode_append(self, column):
        call = {**_CALL, column: 'more', 'append': True}
        assert _wire(call)['repaired_call'] == {**_CALL, column: 'more', 'text_mode': 'append'}

    def test_append_true_on_both_axes_repairs_both(self):
        call = {**_CALL, 'details': 'more', 'metadata': {'k': 1}, 'append': True}
        assert _wire(call)['repaired_call'] == {
            **_CALL, 'details': 'more', 'metadata': {'k': 1},
            'metadata_mode': 'additive', 'text_mode': 'append',
        }

    def test_append_true_keeps_an_explicit_metadata_mode(self):
        call = {**_CALL, 'metadata': {'k': 1}, 'metadata_mode': 'merge', 'append': True}
        assert _wire(call)['repaired_call'] == {**_CALL, 'metadata': {'k': 1}, 'metadata_mode': 'merge'}

    def test_append_false_on_metadata_repairs_to_merge(self):
        call = {**_CALL, 'metadata': {'k': 1}, 'append': False}
        refused = _wire(call)
        assert refused['error'] == 'append_retired'
        assert refused['repaired_call'] == {**_CALL, 'metadata': {'k': 1}, 'metadata_mode': 'merge'}

    def test_append_false_alone_repairs_to_the_call_without_it(self):
        call = {**_CALL, 'details': 'x', 'append': False}
        assert _wire(call)['repaired_call'] == {**_CALL, 'details': 'x'}

    def test_a_mode_without_metadata_repairs_by_dropping_it(self):
        call = {**_CALL, 'title': 't', 'metadata_mode': 'merge'}
        refused = _wire(call)
        assert refused['error'] == 'metadata_mode_without_metadata'
        assert refused['repaired_call'] == {**_CALL, 'title': 't'}

    def test_text_append_without_text_repairs_by_dropping_it(self):
        call = {**_CALL, 'title': 't', 'text_mode': 'append'}
        refused = _wire(call)
        assert refused['error'] == 'text_mode_without_text'
        assert refused['repaired_call'] == {**_CALL, 'title': 't'}

    @pytest.mark.parametrize(('call', 'code'), [
        ({**_CALL, 'metadata': {'k': 1}, 'metadata_mode': 'append'}, 'invalid_metadata_mode'),
        ({**_CALL, 'details': 'x', 'text_mode': 'prepend'}, 'invalid_text_mode'),
    ])
    def test_an_invalid_value_gets_no_repaired_call(self, call, code):
        refused = _wire(call)
        assert refused['error'] == code
        assert 'repaired_call' not in refused

    def test_the_append_refusal_names_the_parameter_without_spelling_the_retired_form(self):
        refused = _wire({**_CALL, 'metadata': {'k': 1}, 'append': True})
        assert 'append' in refused['hint']
        assert 'metadata_mode' in refused['hint']
        assert 'text_mode' in refused['hint']
        assert 'append=True' not in refused['hint']
        assert 'append=True' not in str(refused)

    def test_a_legal_call_resolves_to_the_typed_pair(self):
        assert resolve_wire_write_modes(
            {**_CALL, 'metadata': {'k': 1}, 'metadata_mode': 'additive', 'details': 'x', 'text_mode': 'append'},
        ) == ('additive', 'append')
        assert resolve_wire_write_modes(_CALL) == (None, 'replace')

    def test_the_call_map_is_not_mutated(self):
        call = {**_CALL, 'metadata': {'k': 1}, 'append': True}
        snapshot = dict(call)
        _wire(call)
        assert call == snapshot
