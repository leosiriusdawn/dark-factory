"""DependencyRef.parse: one dependency, however it is spelled, parses to one value."""

from __future__ import annotations

import pytest

from shared.dependency_ref import DependencyRef


@pytest.mark.parametrize(
    ('spelling', 'expected'),
    [
        ('42', DependencyRef(task_id=42)),
        (' 042 ', DependencyRef(task_id=42)),
        ('reify:7', DependencyRef(task_id=7, project_id='reify')),
        ('Reify:07', DependencyRef(task_id=7, project_id='reify')),
        ('dark-factory:13', DependencyRef(task_id=13, project_id='dark_factory')),
        (' reify : 7 ', DependencyRef(task_id=7, project_id='reify')),
    ],
)
def test_spellings_of_one_dependency_parse_to_one_value(spelling: str, expected: DependencyRef):
    assert DependencyRef.parse(spelling) == expected


def test_a_local_id_and_a_qualified_id_are_different_dependencies():
    assert DependencyRef.parse('42') != DependencyRef.parse('dark_factory:42')


@pytest.mark.parametrize(
    'spelling',
    ['', '  ', '0', '-5', '5.1', 'abc', 'reify:', ':7', 'reify:0', 'reify:5.1', 'a:b:7', 'reify:x'],
)
def test_a_spelling_that_names_no_task_parses_to_none(spelling: str):
    assert DependencyRef.parse(spelling) is None
