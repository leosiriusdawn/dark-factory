"""The fused-memory/escalation tools each dispatched role sees without a grant.

A role's visible set is its allowed_tools plus the frozenset here
(orchestrator/src/orchestrator/agents/roles.py::AgentRole.visible_tools);
orchestrator/src/orchestrator/agents/tool_surface.py hides every other
catalogue tool. The lists apply plans/tool-surface-slimming-prd.md D2: a role
sees a tool it is granted, a tool its system prompt names, or a tool at least
5 of its sessions called in plans/tool-surface-slimming-2026-12-15/role-observed-tool-calls.md.
That study names roles by session kind: planner is the architect, merge-fix the
merger, integration-reviewer the deep_reviewer, simple-task simple_task, and
the others by their role names.

A prompt mention counts unless its sentence forbids the call ("Do NOT call
`resolve_ticket`", "`update_memory` ... is not yours to perform") or makes it
conditional on something the role never has (the deep_reviewer's
"`escalate_blocker` ... if you hold it", the architect's `declare_defect`
"off the planning path"). The ESCALATE_INFO_CONTRACT sentence "A work item is
`submit_task`." is why the debugger, merger and simple_task see submit_task.
Roles with no rows in the study (leaf_owner, judge, blocker_severity_checker)
see only their grants and prompt mentions, so they need no entry here.

The lists are checked-in data derived once from that evidence; nothing reads
the study at runtime. They hold bare names, which _ids turns into full ids
(``mcp__<server>__<name>``), so search for a tool's bare name, quoted, to find
which roles see it.
"""
from __future__ import annotations

from shared.mcp_tool_catalogue import McpServer, mcp_tool_id

__all__ = [
    'ARCHITECT_UNGRANTED_VISIBLE',
    'DEBUGGER_UNGRANTED_VISIBLE',
    'DEEP_REVIEWER_UNGRANTED_VISIBLE',
    'IMPLEMENTER_UNGRANTED_VISIBLE',
    'MERGER_UNGRANTED_VISIBLE',
    'SIMPLE_TASK_UNGRANTED_VISIBLE',
    'STEWARD_UNGRANTED_VISIBLE',
]


def _ids(
    *, escalation: tuple[str, ...] = (), fused_memory: tuple[str, ...] = (),
) -> frozenset[str]:
    return frozenset(
        [mcp_tool_id(McpServer.ESCALATION, name) for name in escalation]
        + [mcp_tool_id(McpServer.FUSED_MEMORY, name) for name in fused_memory]
    )


ARCHITECT_UNGRANTED_VISIBLE = _ids(
    escalation=('get_escalation', 'get_task_escalation_history', 'get_task_escalations'),
    fused_memory=(
        'add_dependency', 'find_tasks_by_metadata', 'get_memories_by_metadata',
        'get_memory_by_id', 'get_statuses', 'get_task', 'get_tasks', 'get_ticket',
        'search_tasks', 'update_task',
    ),
)

IMPLEMENTER_UNGRANTED_VISIBLE = _ids(
    escalation=('get_escalation', 'get_task_escalations'),
    fused_memory=(
        'find_tasks_by_metadata', 'get_statuses', 'get_task', 'get_ticket', 'list_tickets',
        'lookup_defect_ref', 'search_tasks', 'update_task',
    ),
)

DEBUGGER_UNGRANTED_VISIBLE = _ids(
    escalation=('get_escalation', 'get_pending_escalations', 'get_task_escalations'),
    fused_memory=('get_task', 'search_tasks', 'submit_task'),
)

MERGER_UNGRANTED_VISIBLE = _ids(fused_memory=('submit_task',))

STEWARD_UNGRANTED_VISIBLE = _ids(
    escalation=('get_merge_queue', 'get_task_escalations'),
    fused_memory=('add_dependency', 'search_tasks', 'update_task'),
)

DEEP_REVIEWER_UNGRANTED_VISIBLE = _ids(fused_memory=('get_task', 'search_tasks'))

SIMPLE_TASK_UNGRANTED_VISIBLE = _ids(fused_memory=('submit_task',))
