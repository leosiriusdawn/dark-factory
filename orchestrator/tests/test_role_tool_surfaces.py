"""AgentRole tool surfaces: the deny each role derives, and the shipped roles' lists.

Contract: ``plans/tool-surface-slimming-prd.md`` §4.2 and §5 contracts 2-4.
Part 1 drives AgentRole construction with probe roles. Expected tool ids are
literals, never read back from ``orchestrator/agents/role_tool_surfaces.py``.
"""
from __future__ import annotations

import dataclasses

import pytest

from orchestrator.agents.roles import AgentRole


def _probe(**overrides) -> AgentRole:
    kwargs = dict(
        name='probe',
        system_prompt='plain prompt',
        allowed_tools=['Read', 'mcp__fused-memory__search'],
        ungranted_visible_tools=frozenset({'mcp__fused-memory__get_task'}),
        mcp_families=frozenset({'orchestrator'}),
    )
    kwargs.update(overrides)
    return AgentRole(**kwargs)


class TestAgentRoleDerivesItsDeny:
    def test_hides_what_it_does_not_see(self) -> None:
        probe = _probe()
        assert 'mcp__fused-memory__delete_memory' in probe.disallowed_tools
        assert 'mcp__escalation__halt_scheduler' in probe.disallowed_tools
        assert 'Glob' in probe.disallowed_tools
        assert 'mcp__fused-memory__search' not in probe.disallowed_tools
        assert 'mcp__fused-memory__get_task' not in probe.disallowed_tools

    def test_visible_tools_is_grants_and_ungranted_visible(self) -> None:
        assert _probe().visible_tools == frozenset({
            'Read', 'mcp__fused-memory__search', 'mcp__fused-memory__get_task',
        })

    def test_granted_glob_is_kept(self) -> None:
        probe = _probe(allowed_tools=['Read', 'Glob', 'mcp__fused-memory__search'])
        assert 'Glob' not in probe.disallowed_tools

    def test_declared_denies_stay_first_in_order(self) -> None:
        probe = _probe(disallowed_tools=['Edit', 'Write'])
        assert probe.disallowed_tools[:2] == ['Edit', 'Write']

    def test_replace_is_idempotent(self) -> None:
        probe = _probe(disallowed_tools=['Edit'])
        assert dataclasses.replace(probe).disallowed_tools == probe.disallowed_tools
        assert (
            dataclasses.replace(probe, system_prompt='other text').disallowed_tools
            == probe.disallowed_tools
        )


class TestAgentRoleRejectsALyingSurface:
    def test_prompt_naming_a_hidden_tool_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _probe(
                system_prompt='call `mcp__fused-memory__get_task`',
                ungranted_visible_tools=frozenset(),
            )
        msg = str(exc.value)
        assert 'mcp__fused-memory__get_task' in msg
        assert 'probe' in msg

    def test_uncatalogued_ungranted_visible_tool_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _probe(ungranted_visible_tools=frozenset({'mcp__fused-memory__no_such_tool'}))
        assert 'mcp__fused-memory__no_such_tool' in str(exc.value)

    def test_ungranted_visible_tool_needs_its_family(self) -> None:
        with pytest.raises(ValueError) as exc:
            _probe(allowed_tools=['Read'], mcp_families=frozenset())
        msg = str(exc.value)
        assert 'mcp__fused-memory__get_task' in msg
        assert 'orchestrator' in msg

    def test_visible_but_denied_raises(self) -> None:
        with pytest.raises(ValueError) as exc:
            _probe(disallowed_tools=['mcp__fused-memory__get_task'])
        assert 'mcp__fused-memory__get_task' in str(exc.value)

    def test_a_role_denying_every_tool_has_no_surface(self) -> None:
        probe = _probe(
            allowed_tools=[], ungranted_visible_tools=frozenset(), disallowed_tools=['*'],
        )
        assert probe.disallowed_tools == ['*']
