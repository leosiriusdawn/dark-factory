"""Tests for shared.declared_files — a task's declared files: one key, one reader.

``metadata.files`` is the one declared-files key. :func:`declared_files` reads
it and nothing else: a ``str`` is one path, a list or tuple keeps its
non-blank ``str`` entries in order, and every other value declares nothing.
The retired ``metadata.files_to_modify`` is never read; a caller sending it is
refused by :func:`refuse_retired_files_key` with a
:class:`FilesToModifyRetiredError` whose repair moves the paths into ``files``.
"""
from __future__ import annotations

import copy
from typing import Any

import pytest

from shared.declared_files import (
    DECLARED_FILES_KEY,
    RETIRED_FILES_KEY,
    FilesToModifyRetiredError,
    declared_files,
    declared_paths,
    refuse_retired_files_key,
)
from shared.mcp_envelope import wire_error_type

# ---------------------------------------------------------------------------
# The keys
# ---------------------------------------------------------------------------


def test_the_declared_key_is_files() -> None:
    assert DECLARED_FILES_KEY == 'files'


def test_the_retired_key_is_files_to_modify() -> None:
    assert RETIRED_FILES_KEY == 'files_to_modify'


# ---------------------------------------------------------------------------
# declared_files
# ---------------------------------------------------------------------------


@pytest.mark.parametrize('metadata', [None, {}, ['a.py'], 'a.py', 42], ids=repr)
def test_absent_or_non_mapping_metadata_declares_nothing(metadata: Any) -> None:
    assert declared_files(metadata) == ()


def test_a_list_value_keeps_its_paths_in_order() -> None:
    assert declared_files({'files': ['b.py', 'a.py']}) == ('b.py', 'a.py')


def test_a_list_value_is_not_deduplicated() -> None:
    assert declared_files({'files': ['a.py', 'a.py']}) == ('a.py', 'a.py')


def test_a_tuple_value_is_read_like_a_list() -> None:
    assert declared_files({'files': ('a.py', 'b.py')}) == ('a.py', 'b.py')


def test_a_str_value_is_one_path_never_shredded_into_characters() -> None:
    assert declared_files({'files': 'a.py'}) == ('a.py',)


@pytest.mark.parametrize('value', ['', '   '], ids=repr)
def test_a_blank_str_value_declares_nothing(value: str) -> None:
    assert declared_files({'files': value}) == ()


def test_non_str_and_blank_entries_are_dropped() -> None:
    metadata = {'files': ['a.py', 42, None, {'b.py': 1}, '', '  ', 'c.py']}

    assert declared_files(metadata) == ('a.py', 'c.py')


@pytest.mark.parametrize(
    'value',
    [{'a/b.py': 1}, 5, {'a.py', 'b.py'}, None, True],
    # Named ids: a set's repr follows hash order, which differs between xdist workers.
    ids=['dict', 'int', 'set', 'none', 'bool'],
)
def test_a_dict_int_set_or_other_value_declares_nothing(value: Any) -> None:
    assert declared_files({'files': value}) == ()


def test_the_retired_key_alone_declares_nothing() -> None:
    assert declared_files({'files_to_modify': ['b.py']}) == ()


def test_the_retired_key_contributes_nothing_beside_files() -> None:
    assert declared_files({'files': ['a.py'], 'files_to_modify': ['b.py']}) == ('a.py',)


def test_declared_files_does_not_mutate_its_input() -> None:
    metadata = {'files': ['a.py', 42, ''], 'files_to_modify': ['b.py'], 'x_note': {'k': [1]}}
    before = copy.deepcopy(metadata)

    declared_files(metadata)

    assert metadata == before


# ---------------------------------------------------------------------------
# declared_paths: the one path-list rule, for any field that carries one
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'value',
    [
        'a.py', '  ', ['a.py', 42, '', ' ', 'b.py'], ('a.py',), {'a.py': 1}, {'a.py'}, 5, None,
    ],
    ids=['str', 'blank-str', 'list', 'tuple', 'dict', 'set', 'int', 'none'],
)
def test_declared_files_reads_its_value_by_declared_paths(value: Any) -> None:
    assert declared_files({'files': value}) == declared_paths(value)


def test_declared_paths_keeps_non_blank_str_entries_in_order() -> None:
    assert declared_paths(['b.py', 7, '  ', 'a.py', 'b.py']) == ('b.py', 'a.py', 'b.py')


def test_declared_paths_reads_a_str_as_one_path() -> None:
    assert declared_paths('a.py') == ('a.py',)


# ---------------------------------------------------------------------------
# refuse_retired_files_key
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    'incoming', [None, {}, {'files': ['a.py']}, ['files_to_modify'], 'files_to_modify'], ids=repr,
)
def test_incoming_without_the_retired_key_is_accepted(incoming: Any) -> None:
    assert refuse_retired_files_key(incoming) is None


@pytest.mark.parametrize('value', [['a.py'], [], None], ids=repr)
def test_the_retired_key_is_refused_whatever_its_value(value: Any) -> None:
    """Key presence is the refusal: an empty or null value is refused too."""
    with pytest.raises(FilesToModifyRetiredError):
        refuse_retired_files_key({'files_to_modify': value})


def test_refusal_does_not_mutate_the_incoming_mapping() -> None:
    incoming = {'files': ['a.py'], 'files_to_modify': ['b.py']}
    before = copy.deepcopy(incoming)

    with pytest.raises(FilesToModifyRetiredError):
        refuse_retired_files_key(incoming)

    assert incoming == before


# ---------------------------------------------------------------------------
# FilesToModifyRetiredError
# ---------------------------------------------------------------------------


def _refusal(incoming: dict[str, Any]) -> FilesToModifyRetiredError:
    with pytest.raises(FilesToModifyRetiredError) as refused:
        refuse_retired_files_key(incoming)
    return refused.value


def test_the_refusal_is_a_value_error() -> None:
    assert isinstance(_refusal({'files_to_modify': ['a.py']}), ValueError)


def test_the_refusal_declares_its_wire_code() -> None:
    assert wire_error_type(_refusal({'files_to_modify': ['a.py']})) == 'FilesToModifyRetiredError'


def test_the_message_names_the_key_and_the_remedy() -> None:
    message = str(_refusal({'files_to_modify': ['a.py']}))

    assert 'files_to_modify' in message
    assert 'metadata.files' in message


def test_to_error_dict_shape() -> None:
    payload = _refusal({'files_to_modify': ['a.py']}).to_error_dict()

    assert payload['success'] is False
    assert payload['error'] == 'files_to_modify_retired'
    assert payload['error_type'] == 'FilesToModifyRetiredError'
    assert payload['field'] == 'files_to_modify'
    assert 'metadata.files' in payload['hint']
    assert payload['repaired_call'] == {'metadata': {'files': ['a.py']}}


def test_the_repair_keeps_every_other_incoming_key() -> None:
    payload = _refusal({'files_to_modify': ['b.py'], 'x_note': 1}).to_error_dict()

    assert payload['repaired_call'] == {'metadata': {'x_note': 1, 'files': ['b.py']}}


def test_the_repair_unions_declared_files_first_then_retired_paths_not_present() -> None:
    incoming = {'files': ['a.py', 'b.py'], 'files_to_modify': ['b.py', 'c.py', 'a.py', 'd.py']}

    repaired = _refusal(incoming).to_error_dict()['repaired_call']['metadata']

    assert repaired == {'files': ['a.py', 'b.py', 'c.py', 'd.py']}
    assert 'files_to_modify' not in repaired


def test_a_str_retired_value_repairs_as_one_path() -> None:
    repaired = _refusal({'files_to_modify': 'a.py'}).to_error_dict()['repaired_call']['metadata']

    assert repaired == {'files': ['a.py']}


def test_a_malformed_retired_value_contributes_no_path_but_is_still_dropped() -> None:
    repaired = _refusal({'files_to_modify': 5, 'files': ['a.py']}).to_error_dict()['repaired_call']['metadata']

    assert repaired == {'files': ['a.py']}


def test_the_repair_does_not_share_state_with_the_incoming_mapping() -> None:
    incoming = {'files': ['a.py'], 'files_to_modify': ['b.py'], 'x_note': 1}
    payload = _refusal(incoming).to_error_dict()

    payload['repaired_call']['metadata']['files'].append('z.py')

    assert incoming == {'files': ['a.py'], 'files_to_modify': ['b.py'], 'x_note': 1}
    assert _refusal(incoming).to_error_dict()['repaired_call']['metadata']['files'] == ['a.py', 'b.py']
