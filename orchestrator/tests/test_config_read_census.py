"""Tests for the OrchestratorConfig read census in _config_read_census.py."""
from __future__ import annotations

import ast
from types import MappingProxyType

import pytest
from _config_read_census import CENSUS_NAMES, ConfigReadCensus, census_of, dynamic_config_access

from orchestrator import task_verify_spec


def test_dynamic_access_check_flags_every_computed_shape() -> None:
    source = (
        'def f(config: OrchestratorConfig, other, name):\n'
        '    getattr(config, name); vars(config); config.model_dump(); config.__dict__\n'
        "    getattr(config, 'scope_cargo'); getattr(other, name); config.scope_cargo\n"
    )
    node = ast.parse(source).body[0]
    assert isinstance(node, ast.FunctionDef)
    assert set(dynamic_config_access(node)) == {
        'getattr(config, name)',
        'vars(config)',
        'config.model_dump',
        'config.__dict__',
    }


def test_census_follows_an_imported_callee_into_its_defining_module() -> None:
    census = census_of((task_verify_spec.apply_task_verify_spec,))
    assert 'orchestrator.task_verify_spec::apply_task_verify_spec' in census.reads['merge_screen']
    assert 'orchestrator.verify_spec_shared::apply_spec_to_host_config' in census.reads['effective_verify_env']
    assert {'orchestrator.task_verify_spec', 'orchestrator.verify_spec_shared'} <= census.visited_modules


def _defined_outside_the_source_tree() -> None:
    """An entry point the census cannot find under orchestrator/src."""


def test_census_refuses_an_entry_point_outside_the_source_tree() -> None:
    entry = _defined_outside_the_source_tree
    with pytest.raises(ValueError, match=f'{entry.__module__}::{entry.__qualname__}'):
        census_of((entry,))


def test_census_names_cover_fields_and_public_members() -> None:
    assert 'scope_cargo' in CENSUS_NAMES
    assert {'module_configs_or_empty', 'effective_verify_env'} <= CENSUS_NAMES
    private = sorted(name for name in CENSUS_NAMES if name.startswith(('_', 'model_')))
    assert not private, private


def test_census_compares_its_reads_with_a_set_of_names() -> None:
    census = ConfigReadCensus(
        reads=MappingProxyType({'scope_cargo': ('m::f',), 'verify_env': ('m::g',)}),
        dynamic_access=(),
        visited_modules=frozenset({'m'}),
    )
    names = {'verify_env', 'lock_depth'}
    assert census.read_outside(names) == ('scope_cargo',)
    assert census.unread_among(names) == ('lock_depth',)
    assert census.read_among(names) == ('verify_env',)
