"""The escalation server's served tool descriptions and instructions, held to a budget.

ESCALATION_BUDGET is the checked-in per-tool limit on what a client is served;
raising an entry is a reviewed diff, not silent growth.

The sizes are measured on the identity-less server
(``create_server(queue, startup_sweep=False)``). A production server is built
with a StoreIdentity, and ``escalation/src/escalation/tool_description_block.py``
appends the same store-identity block (about 400 chars, depending on the queue
path) to every served description; that block is not counted here, so leave
room for it under any live ceiling.

The sizes are measured on CPython 3.13+, which strips docstring indentation at
compile time. Most tools serve their docstring as-is, so under 3.11 or 3.12
(still allowed by requires-python) each would carry its closure indentation and
overrun its entry; only the agent_tool_descriptions constants, written at
column 0, are immune.
"""

from __future__ import annotations

from types import MappingProxyType

import pytest
from shared.tool_description_budget import DescriptionBudget, budget_breaches, served_surface

from escalation.queue import EscalationQueue
from escalation.server import create_server

ESCALATION_BUDGET = DescriptionBudget(
    tools=MappingProxyType({
        'amend_escalation': 2000,
        'claim_policy_class': 1500,
        'claim_warm_worktree': 1500,
        'clear_verify_host_quarantine': 750,
        'declare_pin': 4750,
        'ensure_main_fix_task': 500,
        'escalate_blocker': 6250,
        'escalate_info': 3750,
        'evict_workflow': 1250,
        'get_escalation': 250,
        'get_merge_halt_status': 500,
        'get_merge_queue': 750,
        'get_pending_escalations': 4000,
        'get_task_escalation_history': 3250,
        'get_task_escalations': 2750,
        'get_task_runtime_state': 1250,
        'halt_merge_queue': 750,
        'halt_scheduler': 1000,
        'merge_cancel': 5250,
        'merge_relane': 2750,
        'merge_request': 12250,
        'merge_status': 1500,
        'promote_to_l2': 12500,
        'release_warm_worktree': 2000,
        'release_workflow': 2250,
        'reload_config': 1250,
        'resolve_escalation_shas': 1500,
        'resolve_issue': 20000,
        'resume_scheduler': 750,
        'stamp_triage': 1250,
        'unhalt_merge_queue': 750,
    }),
    instructions=500,
    table_home='escalation/tests/test_escalation_tool_description_budget.py::ESCALATION_BUDGET',
)


@pytest.mark.asyncio
async def test_the_served_surface_fits_its_budget(tmp_path):
    server = create_server(EscalationQueue(tmp_path / 'esc'), startup_sweep=False)

    surface = await served_surface(server)

    breaches = budget_breaches(surface, ESCALATION_BUDGET)
    assert breaches == [], '\n'.join(map(str, breaches))
