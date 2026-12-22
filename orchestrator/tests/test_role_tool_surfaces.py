"""AgentRole tool surfaces: the deny each role derives, and the shipped roles' lists.

Contract: ``plans/tool-surface-slimming-prd.md`` §4.2 and §5 contracts 2-4.
Part 1 drives AgentRole construction with probe roles; part 2 checks every
shipped surface. Expected tool ids are literals, never read back from
``orchestrator/agents/role_tool_surfaces.py``.
"""
from __future__ import annotations

import dataclasses
import importlib
import pathlib
import sys
from typing import Any

import pytest
from shared.mcp_tool_catalogue import MCP_TOOL_CATALOGUE

import orchestrator
from orchestrator.agents.blocker_severity_checker import BLOCKER_SEVERITY_CHECKER
from orchestrator.agents.resettled_adjudicator import RESETTLED_ADJUDICATOR
from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.agents.roles import ROLES, AgentRole, reviewers_for
from orchestrator.agents.tool_surface import catalogue_tools_named_in, named_surfaces

_ORCHESTRATOR_SRC = pathlib.Path(orchestrator.__file__).resolve().parent


def _surface_declaring_modules() -> list[str]:
    """Every orchestrator module whose source calls declare_surface(, by dotted name."""
    modules = []
    for path in sorted(_ORCHESTRATOR_SRC.rglob('*.py')):
        if path.name == 'tool_surface.py' and path.parent.name == 'agents':
            continue
        if 'declare_surface(' in path.read_text(encoding='utf-8'):
            parts = path.relative_to(_ORCHESTRATOR_SRC.parent).with_suffix('').parts
            modules.append('.'.join(parts))
    return modules


# Importing each declaring module records its surfaces in named_surfaces().
_SURFACE_MODULES = _surface_declaring_modules()
for _module in _SURFACE_MODULES:
    importlib.import_module(_module)


def _probe(**overrides) -> AgentRole:
    kwargs: dict[str, Any] = dict(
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

    def test_replace_granting_a_hidden_tool_drops_it_from_the_deny(self) -> None:
        probe = _probe(disallowed_tools=['Edit'])
        widened = dataclasses.replace(probe, allowed_tools=[*probe.allowed_tools, 'Glob'])
        assert 'Glob' not in widened.disallowed_tools
        assert 'Edit' in widened.disallowed_tools

    def test_replace_adding_an_ungranted_visible_tool_drops_it_from_the_deny(self) -> None:
        probe = _probe()
        widened = dataclasses.replace(
            probe,
            ungranted_visible_tools=probe.ungranted_visible_tools
            | {'mcp__fused-memory__delete_memory'},
        )
        assert 'mcp__fused-memory__delete_memory' not in widened.disallowed_tools

    def test_replace_narrowing_a_grant_hides_it_again(self) -> None:
        probe = _probe(allowed_tools=['Read', 'Glob', 'mcp__fused-memory__search'])
        narrowed = dataclasses.replace(probe, allowed_tools=['Read'])
        assert 'Glob' in narrowed.disallowed_tools
        assert 'mcp__fused-memory__search' in narrowed.disallowed_tools

    def test_declared_disallowed_tools_excludes_the_derived_deny(self) -> None:
        probe = _probe(disallowed_tools=['Edit', 'Write'])
        assert probe.declared_disallowed_tools == ['Edit', 'Write']
        assert dataclasses.replace(probe).declared_disallowed_tools == ['Edit', 'Write']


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


# --- Part 2: the shipped surfaces ------------------------------------------


def _shipped_roles() -> list[tuple[str, AgentRole]]:
    labelled = [(name, role) for name, role in ROLES.items()]
    labelled += [
        (f'{role.name}[{briefing.value}]', role)
        for briefing in ReviewBriefing for role in reviewers_for(briefing)
    ]
    labelled += [
        ('resettled_adjudicator', RESETTLED_ADJUDICATOR),
        ('blocker_severity_checker', BLOCKER_SEVERITY_CHECKER),
    ]
    seen: set[int] = set()
    unique = []
    for label, role in labelled:
        if id(role) not in seen:
            seen.add(id(role))
            unique.append((label, role))
    return unique


_SHIPPED = _shipped_roles()
_ROLE_PARAMS = [pytest.param(role, id=label) for label, role in _SHIPPED]


def _all_visible_sets() -> list[frozenset[str]]:
    return [
        *(role.visible_tools for _label, role in _SHIPPED),
        *named_surfaces().values(),
    ]


class TestEveryCatalogueToolIsPlaced:
    """PRD §5 contract 2 / boundary row 3."""

    def test_the_non_role_surfaces_are_declared(self) -> None:
        assert 'orchestrator.harness' in _SURFACE_MODULES
        assert 'orchestrator.dry_run_unblock' in _SURFACE_MODULES
        assert {'watcher', 'investigator'} <= set(named_surfaces())
        assert all(m in sys.modules for m in _SURFACE_MODULES)

    def test_no_tool_is_unhomed(self) -> None:
        unhomed = MCP_TOOL_CATALOGUE.unhomed(_all_visible_sets())
        assert unhomed == (), (
            f'{list(unhomed)} are visible to no dispatched surface and not recorded as '
            'operator-only: place each in a surface or in '
            'shared/src/shared/mcp_tool_catalogue.py::OPERATOR_ONLY'
        )

    def test_no_operator_only_tool_is_visible(self) -> None:
        shown = MCP_TOOL_CATALOGUE.operator_only_but_visible(_all_visible_sets())
        assert shown == (), (
            f'{list(shown)} are recorded operator-only but a dispatched surface sees '
            'them: take each out of that surface or out of '
            'shared/src/shared/mcp_tool_catalogue.py::OPERATOR_ONLY'
        )


@pytest.mark.parametrize('role', _ROLE_PARAMS)
def test_a_role_never_hides_a_tool_it_is_granted_or_told_to_call(role: AgentRole) -> None:
    """PRD §5 contract 3, over the FINAL prompt (ARCHITECT/IMPLEMENTER are extended by +=)."""
    catalogue = frozenset(MCP_TOOL_CATALOGUE.tool_ids)
    named = (frozenset(role.allowed_tools) & catalogue) | catalogue_tools_named_in(
        role.system_prompt,
    )
    hidden = sorted(named & frozenset(role.disallowed_tools))
    assert hidden == [], f'{role.name} grants or names {hidden} but denies them'


@pytest.mark.parametrize('role', _ROLE_PARAMS)
def test_replace_keeps_a_role_deny_unchanged(role: AgentRole) -> None:
    """PRD §5 contract 4."""
    assert dataclasses.replace(role).disallowed_tools == role.disallowed_tools


def _deny(name: str) -> list[str]:
    return ROLES[name].disallowed_tools


class TestShippedRoleSurfaces:
    def test_implementer(self) -> None:
        deny = _deny('implementer')
        assert 'mcp__fused-memory__delete_memory' in deny
        assert 'mcp__fused-memory__consolidate_memories' in deny
        for kept in (
            'mcp__fused-memory__add_memory',
            'mcp__fused-memory__search',
            'mcp__fused-memory__submit_task',
            'mcp__escalation__escalate_blocker',
            'mcp__fused-memory__get_task',
            'mcp__fused-memory__search_tasks',
        ):
            assert kept not in deny, kept

    def test_architect(self) -> None:
        deny = _deny('architect')
        for kept in (
            'mcp__fused-memory__get_task',
            'mcp__fused-memory__search_tasks',
            'mcp__fused-memory__update_task',
            'mcp__escalation__get_task_escalations',
        ):
            assert kept not in deny, kept

    def test_steward(self) -> None:
        deny = _deny('steward')
        assert 'mcp__fused-memory__delete_memory' in deny
        for kept in (
            'mcp__escalation__resolve_issue',
            'mcp__fused-memory__set_task_status',
            'mcp__fused-memory__update_task',
        ):
            assert kept not in deny, kept

    def test_deep_reviewer_sees_get_task(self) -> None:
        assert 'mcp__fused-memory__get_task' not in _deny('deep_reviewer')

    @pytest.mark.parametrize('name', ['merger', 'debugger'])
    def test_submit_task_is_visible(self, name: str) -> None:
        assert 'mcp__fused-memory__submit_task' not in _deny(name)


class TestGlobIsKeptOnlyWhereUsed:
    @pytest.mark.parametrize('name', [
        'architect', 'implementer', 'debugger', 'merger', 'steward',
        'deep_reviewer', 'judge', 'simple_task', 'leaf_owner',
    ])
    def test_roles_whose_prompt_prescribes_glob_keep_it(self, name: str) -> None:
        assert 'Glob' not in _deny(name)

    @pytest.mark.parametrize('briefing', list(ReviewBriefing))
    def test_the_reviewer_denies_glob(self, briefing: ReviewBriefing) -> None:
        for role in reviewers_for(briefing):
            assert 'Glob' in role.disallowed_tools, role.name

    def test_the_blocker_severity_checker_denies_glob(self) -> None:
        assert 'Glob' in BLOCKER_SEVERITY_CHECKER.disallowed_tools
