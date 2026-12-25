"""Tests for orchestrator.agents.tool_surface: the deny that hides what a surface does not see.

Contract: ``plans/tool-surface-slimming-prd.md`` §4.2 and §5 contracts 3-4.
deny = (catalogue − visible) ∪ (situational built-ins − kept). Expected ids are
literals, never read back from the module under test.
"""
from __future__ import annotations

from typing import Any

import pytest
from shared.mcp_tool_catalogue import MCP_TOOL_CATALOGUE

from orchestrator.agents.tool_surface import (
    SITUATIONAL_BUILTIN_TOOLS,
    RoleDenies,
    catalogue_tools_named_in,
    declare_surface,
    named_surfaces,
    role_denies,
    surface_denies,
    with_surface_denies,
)


def test_situational_builtins_are_glob_only() -> None:
    assert SITUATIONAL_BUILTIN_TOOLS == ('Glob',)


class TestSurfaceDenies:
    def test_visible_ids_and_kept_builtins_are_not_denied(self) -> None:
        denies = surface_denies({'mcp__fused-memory__search', 'Glob'})
        assert 'mcp__fused-memory__search' not in denies
        assert 'Glob' not in denies
        assert 'mcp__fused-memory__delete_memory' in denies
        assert 'mcp__escalation__halt_scheduler' in denies
        assert 'mcp__escalation__reload_config' in denies
        assert 'mcp__fused-memory__reload_config' in denies

    def test_unkept_situational_builtin_is_denied_after_the_catalogue(self) -> None:
        denies = surface_denies({'Read'})
        assert denies[-1] == 'Glob'
        assert denies[:-1] == MCP_TOOL_CATALOGUE.tool_ids

    def test_catalogue_order_is_kept(self) -> None:
        denies = surface_denies({'mcp__fused-memory__search', 'Glob'})
        assert list(denies) == [
            t for t in MCP_TOOL_CATALOGUE.tool_ids if t != 'mcp__fused-memory__search'
        ]

    def test_server_wildcard_shows_every_tool_of_that_server(self) -> None:
        denies = surface_denies({'mcp__fused-memory__*'})
        assert not [t for t in denies if t.startswith('mcp__fused-memory__')]
        assert 'mcp__escalation__escalate_info' in denies
        assert 'mcp__escalation__resolve_issue' in denies

    def test_input_order_does_not_matter(self) -> None:
        visible = ['Read', 'mcp__escalation__escalate_info', 'mcp__fused-memory__get_task']
        assert surface_denies(visible) == surface_denies(list(reversed(visible)))


class TestWithSurfaceDenies:
    def test_declared_first_then_each_surface_deny_once(self) -> None:
        result = with_surface_denies(
            ['Edit', 'mcp__fused-memory__delete_memory'], {'mcp__fused-memory__search'},
        )
        assert result[:2] == ['Edit', 'mcp__fused-memory__delete_memory']
        assert result.count('mcp__fused-memory__delete_memory') == 1
        assert 'mcp__fused-memory__search' not in result
        assert 'Glob' in result
        assert len(result) == len(set(result))

    def test_idempotent(self) -> None:
        visible = {'mcp__fused-memory__search', 'Glob'}
        once = with_surface_denies(['Edit'], visible)
        assert with_surface_denies(once, visible) == once


class TestDeclareSurface:
    # declare_surface records into a process-wide registry that the placement
    # checks in test_role_tool_surfaces.py read, so these probes show no
    # catalogue tool and cannot change those checks' answers.

    def test_returns_the_surface_deny_and_records_the_visible_set(self) -> None:
        result = declare_surface('test-probe-surface-a', declared=['Edit'], visible=['Read'])
        assert result == with_surface_denies(['Edit'], ['Read'])
        assert 'mcp__fused-memory__search' in result
        assert named_surfaces()['test-probe-surface-a'] == frozenset({'Read'})

    def test_redeclaring_the_same_surface_is_a_no_op(self) -> None:
        first = declare_surface('test-probe-surface-b', declared=['Edit'], visible=['Read'])
        again = declare_surface('test-probe-surface-b', declared=['Edit'], visible=['Read'])
        assert first == again

    def test_redeclaring_with_another_visible_set_raises(self) -> None:
        declare_surface('test-probe-surface-c', declared=[], visible=['Read'])
        with pytest.raises(ValueError) as exc:
            declare_surface('test-probe-surface-c', declared=[], visible=['Read', 'Glob'])
        msg = str(exc.value)
        assert 'test-probe-surface-c' in msg and 'Glob' in msg

    def test_named_surfaces_is_a_snapshot(self) -> None:
        before = named_surfaces()
        declare_surface('test-probe-surface-d', declared=[], visible=['Read'])
        assert 'test-probe-surface-d' not in before
        assert 'test-probe-surface-d' in named_surfaces()


class TestCatalogueToolsNamedIn:
    def test_finds_prefixed_catalogue_ids(self) -> None:
        text = (
            'Read it with `mcp__fused-memory__get_task`, then call '
            'mcp__escalation__resolve_issue(id) when done.'
        )
        assert catalogue_tools_named_in(text) == frozenset({
            'mcp__fused-memory__get_task', 'mcp__escalation__resolve_issue',
        })

    def test_ignores_bare_names_other_servers_and_unknown_ids(self) -> None:
        text = (
            'call `get_task`, then mcp__plan-tools__create_plan, '
            'then mcp__fused-memory__not_a_tool'
        )
        assert catalogue_tools_named_in(text) == frozenset()


def _role_denies(**overrides):
    kwargs: dict[str, Any] = dict(
        system_prompt='plain prompt',
        allowed_tools=['Read', 'mcp__fused-memory__search'],
        ungranted_visible_tools=frozenset({'mcp__fused-memory__get_task'}),
        declared_denies=['Edit'],
    )
    kwargs.update(overrides)
    return role_denies('probe', **kwargs)


class TestRoleDenies:
    def test_returns_declared_then_surface_denies(self) -> None:
        result = _role_denies()
        assert result == with_surface_denies(
            ['Edit'], {'Read', 'mcp__fused-memory__search', 'mcp__fused-memory__get_task'},
        )
        assert 'mcp__fused-memory__get_task' not in result
        assert 'Glob' in result

    def test_remembers_its_declared_part(self) -> None:
        result = _role_denies(declared_denies=['Edit', 'Write'])
        assert isinstance(result, RoleDenies)
        assert result.declared == ('Edit', 'Write')

    def test_deriving_again_from_its_own_result_starts_from_the_declared_part(self) -> None:
        once = _role_denies()
        widened = _role_denies(
            allowed_tools=['Read', 'Glob', 'mcp__fused-memory__search'], declared_denies=once,
        )
        assert 'Glob' not in widened
        assert widened.declared == ('Edit',)

    def test_ungranted_visible_outside_catalogue_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _role_denies(ungranted_visible_tools=frozenset({'mcp__fused-memory__no_such_tool'}))
        msg = str(exc.value)
        assert 'probe' in msg
        assert 'mcp__fused-memory__no_such_tool' in msg
        assert 'mcp_tool_catalogue' in msg

    def test_visible_catalogue_id_declared_denied_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _role_denies(declared_denies=['mcp__fused-memory__get_task'])
        msg = str(exc.value)
        assert 'probe' in msg and 'mcp__fused-memory__get_task' in msg

    def test_kept_builtin_declared_denied_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _role_denies(allowed_tools=['Read', 'Glob'], declared_denies=['Glob'])
        msg = str(exc.value)
        assert 'probe' in msg and 'Glob' in msg

    def test_prompt_naming_a_hidden_tool_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _role_denies(system_prompt='then call `mcp__escalation__resolve_issue`')
        msg = str(exc.value)
        assert 'probe' in msg
        assert 'mcp__escalation__resolve_issue' in msg
        assert 'allowed_tools' in msg and 'ungranted_visible_tools' in msg

    def test_prompt_naming_a_visible_tool_is_fine(self) -> None:
        result = _role_denies(system_prompt='call `mcp__fused-memory__get_task`')
        assert 'mcp__fused-memory__get_task' not in result
