"""Which dispatched roles' tool lists grant or deny the two defect-record tools.

No role in ``ROLES`` grants ``record_defect_outcome`` and every one denies it;
``declare_defect`` is granted to exactly the roles that declare a defect off
the planning path.

Authority over a defect's proof and ruling is by tool exposure
(``plans/defect-tests-prd.md`` decision 7): fused-memory has no authenticated
caller identity, so its only callers are meant to be three non-dispatched
writers: the orchestrator workflow, ``scripts/prove_defect.py``, and the client
defect filer ``client-feed file-defects`` (``client-feed/src/client_feed/filer.py``),
which records Leo's acceptance when a portal ruling withdraws a client defect.
No role's ``allowed_tools`` may grant it.
A grant can be the tool's own name, the whole ``mcp__fused-memory`` server, or
a glob that matches it; the planted cases below show the predicate catches each
form, so the guard over ``ROLES`` is not vacuous.

``declare_defect`` is any filer's tool (decision 7), granted to IMPLEMENTER,
DEBUGGER, STEWARD and SIMPLE_TASK (leaf ε). ARCHITECT declares through the plan
instead, and reviewers, judges and the merger never declare.

``allowed_tools`` is a permission allow list, so the denial is a
``disallowed_tools`` entry on every role in ``ROLES``
(``orchestrator/src/orchestrator/agents/roles.py::_NO_DEFECT_OUTCOME_WRITE``),
which removes the tool from a claude-backend session (the codex backend drops
MCP deny specs); the deny test pins it.
"""

from fnmatch import fnmatchcase

import pytest

from orchestrator.agents.roles import ROLES
from orchestrator.defect_record_writes import (
    DECLARE_DEFECT_TOOL,
    RECORD_DEFECT_OUTCOME_TOOL,
)

RECORD_DEFECT_OUTCOME = 'mcp__fused-memory__' + RECORD_DEFECT_OUTCOME_TOOL
DECLARE_DEFECT = 'mcp__fused-memory__' + DECLARE_DEFECT_TOOL

#: The roles that declare defects, closures and retirements off the planning path.
_DECLARING_ROLES = frozenset({'implementer', 'debugger', 'steward', 'simple_task', 'leaf_owner'})


def _server_of(tool: str) -> str:
    return '__'.join(tool.split('__', 2)[:2])


def _grants(entry: str, tool: str) -> bool:
    return entry == tool or entry == _server_of(tool) or fnmatchcase(tool, entry)


@pytest.mark.parametrize(
    'entry',
    [
        RECORD_DEFECT_OUTCOME,
        'mcp__fused-memory',
        'mcp__fused-memory__*',
        'mcp__fused-memory__record_*',
        '*',
    ],
)
def test_each_grant_form_counts_as_a_grant(entry: str) -> None:
    assert _grants(entry, RECORD_DEFECT_OUTCOME)


@pytest.mark.parametrize(
    'entry',
    [
        'mcp__fused-memory__declare_defect',
        'mcp__fused-memory__get_task',
        'mcp__escalation__*',
        'mcp__escalation',
        'mcp__fused-memory__record_defect',
        'Read',
    ],
)
def test_other_entries_do_not_count_as_a_grant(entry: str) -> None:
    assert not _grants(entry, RECORD_DEFECT_OUTCOME)


def test_no_role_grants_record_defect_outcome() -> None:
    assert ROLES
    grants = [
        (name, entry)
        for name, role in ROLES.items()
        for entry in role.allowed_tools
        if _grants(entry, RECORD_DEFECT_OUTCOME)
    ]
    assert not grants, (
        f'{RECORD_DEFECT_OUTCOME} is reserved for the orchestrator workflow, '
        f'scripts/prove_defect.py and client-feed file-defects (client-feed/src/client_feed/filer.py), '
        f'but these (role, allowed_tools entry) pairs grant it: '
        f'{grants}'
    )


def test_every_role_denies_record_defect_outcome() -> None:
    assert ROLES
    undenied = sorted(
        name for name, role in ROLES.items()
        if RECORD_DEFECT_OUTCOME not in role.disallowed_tools
    )
    assert not undenied, (
        f'{RECORD_DEFECT_OUTCOME} is reserved for the orchestrator workflow, '
        f'scripts/prove_defect.py and client-feed file-defects '
        f'(plans/defect-tests-prd.md decision 7), but these roles do not carry it '
        f'in disallowed_tools: {undenied}. allowed_tools is a permission allow '
        f'list; under bypassPermissions only a disallowed_tools entry removes an '
        f'MCP tool from the session.'
    )


def test_exactly_the_declaring_roles_grant_declare_defect() -> None:
    granting = {
        name for name, role in ROLES.items()
        if any(_grants(entry, DECLARE_DEFECT) for entry in role.allowed_tools)
    }

    assert granting == _DECLARING_ROLES
    assert 'architect' not in granting
