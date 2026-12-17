"""Tests for shared.execution_path — the one "author declared leaf_owner" predicate."""
from __future__ import annotations

from enum import StrEnum

import pytest

from shared.execution_path import (
    EXECUTION_PATH_KEY,
    ExecutionPath,
    declared_execution_path,
    declares_leaf_owner,
)
from shared.run_events import EventType


@pytest.mark.parametrize('key', [EXECUTION_PATH_KEY, 'execution_path'], ids=['constant', 'wire'])
@pytest.mark.parametrize(
    'value',
    ['leaf_owner', ' Leaf_Owner ', 'LEAF_OWNER', '\tleaf_owner\n'],
    ids=['canonical', 'padded-mixed-case', 'upper', 'tab-newline'],
)
def test_leaf_owner_spellings_declare_the_path(key, value):
    assert declares_leaf_owner({key: value}) is True


def test_other_keys_beside_the_declaration_do_not_matter():
    assert declares_leaf_owner(
        {'complexity': 'simple', 'files': ['a.py'], EXECUTION_PATH_KEY: 'leaf_owner'}
    ) is True


@pytest.mark.parametrize(
    'metadata',
    [
        None,
        ['execution_path', 'leaf_owner'],
        'leaf_owner',
        {},
        {'complexity': 'leaf_owner'},
        {EXECUTION_PATH_KEY: None},
        {EXECUTION_PATH_KEY: ''},
        {EXECUTION_PATH_KEY: 'pipeline'},
        {EXECUTION_PATH_KEY: 'simple'},
        {EXECUTION_PATH_KEY: 'simple_task'},
        {EXECUTION_PATH_KEY: 1},
        {EXECUTION_PATH_KEY: ['leaf_owner']},
    ],
    ids=[
        'none-metadata',
        'non-mapping-list',
        'non-mapping-str',
        'missing-key',
        'other-key-carries-the-value',
        'none-value',
        'empty',
        'pipeline',
        'simple',
        'simple_task',
        'non-str-int',
        'non-str-list',
    ],
)
def test_everything_else_does_not_declare_the_path(metadata):
    assert declares_leaf_owner(metadata) is False


@pytest.mark.parametrize(
    ('metadata', 'declared'),
    [
        ({EXECUTION_PATH_KEY: ' Leaf_Owner '}, 'leaf_owner'),
        ({EXECUTION_PATH_KEY: 'PIPELINE'}, 'pipeline'),
        ({EXECUTION_PATH_KEY: ' leaf-owner '}, 'leaf-owner'),
        ({EXECUTION_PATH_KEY: ''}, ''),
        ({EXECUTION_PATH_KEY: 1}, None),
        ({}, None),
        (None, None),
        ('leaf_owner', None),
    ],
    ids=['padded-mixed-case', 'upper-non-declarable', 'misspelt', 'empty', 'non-str', 'missing-key',
         'none-metadata', 'non-mapping'],
)
def test_declared_execution_path_is_the_normalised_value_whatever_it_names(metadata, declared):
    assert declared_execution_path(metadata) == declared


@pytest.mark.parametrize(
    'metadata',
    [{EXECUTION_PATH_KEY: ' LEAF_OWNER '}, {EXECUTION_PATH_KEY: 'leaf-owner'}, {EXECUTION_PATH_KEY: 'pipeline'}, {}],
    ids=['declares', 'misspelt', 'other-path', 'absent'],
)
def test_declares_leaf_owner_reads_the_declared_value(metadata):
    assert declares_leaf_owner(metadata) is (declared_execution_path(metadata) == ExecutionPath.LEAF_OWNER)


def test_execution_path_key_is_the_wire_spelling():
    assert EXECUTION_PATH_KEY == 'execution_path'


def test_execution_path_is_a_str_enum_naming_every_selection_outcome():
    assert issubclass(ExecutionPath, StrEnum)
    assert ExecutionPath('leaf_owner') is ExecutionPath.LEAF_OWNER
    assert ExecutionPath('simple_task') is ExecutionPath.SIMPLE_TASK
    assert ExecutionPath('pipeline') is ExecutionPath.PIPELINE


def test_execution_path_selected_event_type_exists():
    assert EventType.execution_path_selected.value == 'execution_path_selected'
