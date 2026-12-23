"""The steward heals a confirmed main break through ``ensure_main_fix_task`` (task 8795).

A heal filed with ``submit_task`` carries no ``main_health_signature``, so the
run-slot reserve for main-health fixes never admits it and it duplicates the
owner the orchestrator files for the same break (specimen 8468).  The rule is a
named constant, spliced into the steward prompt beside the tool it governs.
Assertions follow the ``test_roles_*.py`` family rule stated in
``test_roles_merge_halt_safety.py``'s module docstring: no pins of prose.
"""

from __future__ import annotations

from _roles_helpers import tool_is_granted

from orchestrator.agents.roles import ROLES, STEWARD, STEWARD_MAIN_RED_HEAL_RULE

_TOOL = 'mcp__escalation__ensure_main_fix_task'


def test_the_rule_reaches_the_steward() -> None:
    assert STEWARD_MAIN_RED_HEAL_RULE in STEWARD.system_prompt


def test_the_steward_holds_the_tool() -> None:
    assert _TOOL in STEWARD.allowed_tools


def test_the_rule_names_the_tool_it_governs() -> None:
    assert _TOOL in STEWARD_MAIN_RED_HEAL_RULE


def test_the_steward_is_the_only_role_holding_the_tool() -> None:
    """Wildcard-aware: an `mcp__escalation__*` grant would also make a holder."""
    holders = {
        name
        for name, role in ROLES.items()
        if tool_is_granted(_TOOL, set(role.allowed_tools))
    }
    assert holders == {'steward'}


def test_the_rule_names_the_refusal_recourse() -> None:
    assert 'escalate_blocker' in STEWARD_MAIN_RED_HEAL_RULE
    assert 'level=1' in STEWARD_MAIN_RED_HEAL_RULE
