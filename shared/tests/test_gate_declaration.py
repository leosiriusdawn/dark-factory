"""C6: one rule for "is a human gate", its refinements, and the two honestly named selectors.

Boundary row 23 of plans/review-all-s10-task-write-contract-metadata-modes-success-signal-and-registry-prd.md
is the classification table below; fused-memory/tests/test_gate_rule_boundary.py pins each fused-memory
consumer to the property this table names, and dashboard/tests/test_prd_view.py pins the dashboard's.
"""

import dataclasses
from collections.abc import Iterator, Mapping
from typing import Any

import pytest

from shared.gate_declaration import (
    CONSOLIDATION_GATE_METADATA_KEY,
    GATE_DECLARATION_METADATA_KEYS,
    gate_declaration,
)

_DEPLOY_BEFORE_DONE = {'kind': 'deploy', 'services': ['fused-memory']}
_SCRIPT_BEFORE_DONE = {'kind': 'script', 'script': 'scripts/check.sh'}

_PROPERTIES = (
    'is_human_gate',
    'is_pure_human_gate',
    'is_curator_gate',
    'awaits_human_after_deterministic_step',
    'carries_curator_resolution_mode',
)


def _expect(**true_properties: bool) -> dict[str, bool]:
    expected: dict[str, bool] = {name: False for name in _PROPERTIES}
    expected.update(true_properties)
    return expected


@pytest.mark.parametrize(
    ('metadata', 'expected'),
    [
        ({'execution_class': 'operational'}, _expect()),
        (
            {'task_kind': 'normal', 'operational_mode': 'gate'},
            _expect(carries_curator_resolution_mode=True),
        ),
        (
            {'task_kind': 'deterministic', 'always_escalates': True},
            _expect(
                is_human_gate=True,
                is_pure_human_gate=True,
                awaits_human_after_deterministic_step=True,
            ),
        ),
        (
            {'task_kind': 'deterministic', 'always_escalates': True, 'before_done': _DEPLOY_BEFORE_DONE},
            _expect(is_human_gate=True, awaits_human_after_deterministic_step=True),
        ),
        ({'execution_class': 'decision'}, _expect()),
        (
            {'task_kind': 'deterministic', 'before_done': _SCRIPT_BEFORE_DONE},
            _expect(awaits_human_after_deterministic_step=True),
        ),
        (
            {'task_kind': 'deterministic', 'always_escalates': 'false'},
            _expect(awaits_human_after_deterministic_step=True),
        ),
        ({'task_kind': 'deterministic', 'operational_mode': None}, _expect()),
    ],
    ids=[
        'row1-reify-5376-operational-normal-task',
        'row2-dark-factory-2963-stray-gate-mode',
        'row3-deterministic-always-escalates',
        'row4-act-then-ask-before-done',
        'row5-decision-submission-before-coercion',
        'row6-deterministic-before-done-no-escalation',
        'row7-always-escalates-string-false',
        'row8-operational-mode-explicit-none',
    ],
)
def test_boundary_row_23_classification(metadata, expected):
    declaration = gate_declaration(metadata)

    assert {name: getattr(declaration, name) for name in _PROPERTIES} == expected


def test_an_explicit_none_mode_is_present_but_not_a_gate_mode():
    declaration = gate_declaration({'task_kind': 'deterministic', 'operational_mode': None})

    assert declaration.operational_mode_present is True
    assert declaration.operational_mode is None
    assert gate_declaration({'task_kind': 'deterministic'}).operational_mode_present is False


@pytest.mark.parametrize(
    ('metadata', 'expected'),
    [
        ({'task_kind': 'deterministic', 'always_escalates': True}, True),
        ({'task_kind': 'deterministic', 'always_escalates': 1}, False),
        ({'task_kind': 'deterministic', 'always_escalates': 'yes'}, False),
        ({'task_kind': 'deterministic', 'always_escalates': 'true'}, False),
        ({'task_kind': 'deterministic'}, False),
        ({'task_kind': 'llm', 'always_escalates': True}, False),
        ({'task_kind': 'normal', 'always_escalates': True}, False),
        ({'always_escalates': True}, False),
        ({}, False),
    ],
    ids=[
        'gate',
        'truthy_int',
        'truthy_str',
        'string_true',
        'no_flag',
        'not_deterministic',
        'normal_kind',
        'no_task_kind',
        'empty',
    ],
)
def test_is_human_gate_is_value_sensitive(metadata, expected):
    assert gate_declaration(metadata).is_human_gate is expected


@pytest.mark.parametrize(
    ('metadata', 'expected'),
    [
        (
            {'task_kind': 'deterministic', 'always_escalates': True, 'operational_mode': 'gate'},
            True,
        ),
        ({'task_kind': 'normal', 'operational_mode': 'gate'}, False),
        ({'task_kind': 'deterministic', 'always_escalates': True}, False),
        (
            {'task_kind': 'deterministic', 'always_escalates': True, 'operational_mode': 'llm'},
            False,
        ),
    ],
    ids=['curator-gate', 'row2-mode-without-gate', 'row3-gate-without-mode', 'gate-with-llm-mode'],
)
def test_is_curator_gate_needs_the_rule_and_the_gate_mode(metadata, expected):
    assert gate_declaration(metadata).is_curator_gate is expected


@pytest.mark.parametrize(
    ('before_done', 'expected'),
    [(None, False), ({}, False), (_SCRIPT_BEFORE_DONE, True)],
    ids=['none', 'empty-mapping', 'script'],
)
def test_has_before_done_follows_truthiness(before_done, expected):
    metadata = {'task_kind': 'deterministic', 'always_escalates': True, 'before_done': before_done}

    declaration = gate_declaration(metadata)

    assert declaration.has_before_done is expected
    assert declaration.is_pure_human_gate is not expected


@pytest.mark.parametrize(
    ('stamp', 'expected'),
    [('2026-12-01T00:00:00+00:00', True), ('', False), (5, False), (None, False)],
    ids=['iso-stamp', 'empty-string', 'int', 'none'],
)
def test_has_gate_escalated_at_needs_a_non_empty_string(stamp, expected):
    declaration = gate_declaration({'task_kind': 'normal', 'gate_escalated_at': stamp})

    assert declaration.has_gate_escalated_at is expected
    assert declaration.awaits_human_after_deterministic_step is expected


@pytest.mark.parametrize(
    ('block', 'expected'),
    [({'topic': 'memory-write-path'}, True), ({}, True), (['memory-write-path'], False), ('x', False)],
    ids=['mapping', 'empty-mapping', 'list', 'str'],
)
def test_has_gate_block_needs_a_mapping_under_the_consolidation_key(block, expected):
    assert gate_declaration({CONSOLIDATION_GATE_METADATA_KEY: block}).has_gate_block is expected


@pytest.mark.parametrize('task_kind', [1, ['deterministic'], None], ids=['int', 'list', 'none'])
def test_a_non_str_task_kind_reads_as_none(task_kind):
    declaration = gate_declaration({'task_kind': task_kind, 'always_escalates': True})

    assert declaration.task_kind is None
    assert declaration.is_human_gate is False


@pytest.mark.parametrize(
    'metadata',
    [None, {}, '{"task_kind": "deterministic", "always_escalates": true}', 42, []],
    ids=['none', 'empty', 'unparsed-json-string', 'int', 'list'],
)
def test_no_declaration_reads_every_property_false(metadata):
    declaration = gate_declaration(metadata)

    assert {name: getattr(declaration, name) for name in _PROPERTIES} == _expect()
    assert declaration.has_before_done is False
    assert declaration.operational_mode_present is False
    assert declaration.has_gate_escalated_at is False
    assert declaration.has_gate_block is False


def test_gate_declaration_is_frozen():
    declaration = gate_declaration({'task_kind': 'deterministic', 'always_escalates': True})

    field = 'always_escalates'
    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(declaration, field, False)


def test_consolidation_gate_metadata_key_is_the_wire_key():
    assert CONSOLIDATION_GATE_METADATA_KEY == 'x_recon_consolidation_gate'


class _RecordingMapping(Mapping[str, Any]):
    """A metadata mapping that records every key looked up in it."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data
        self.looked_up: set[str] = set()

    def __getitem__(self, key: str) -> Any:
        self.looked_up.add(key)
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


@pytest.mark.parametrize(
    'data',
    [
        {},
        {
            'task_kind': 'deterministic',
            'always_escalates': True,
            'before_done': _DEPLOY_BEFORE_DONE,
            'operational_mode': 'gate',
            'gate_escalated_at': '2026-12-22T00:00:00+00:00',
            CONSOLIDATION_GATE_METADATA_KEY: {'topic': 'demo'},
            'files': ['a.py'],
        },
    ],
    ids=['empty', 'every-key-present'],
)
def test_gate_declaration_reads_exactly_the_declared_keys(data):
    """A row projection derived from GATE_DECLARATION_METADATA_KEYS serves everything the reader reads."""
    metadata = _RecordingMapping(data)

    gate_declaration(metadata)

    assert metadata.looked_up == set(GATE_DECLARATION_METADATA_KEYS)
