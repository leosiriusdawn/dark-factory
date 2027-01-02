"""Every tool the fused-memory server and the orchestrator-composed escalation server serve, by bare name, and the ones no dispatched role sees.

``orchestrator/tests/test_mcp_tool_catalogue_servers.py`` checks these lists
against the in-process servers; the design is
``plans/tool-surface-slimming-prd.md`` §4.2.

Every list here holds bare names; a session knows a tool by its full id,
``mcp__<server>__<name>`` (mcp_tool_id), which no line of this file spells. To
find where a full id is placed, search for its bare name, quoted, here and in
``orchestrator/src/orchestrator/agents/role_tool_surfaces.py``.
"""
from __future__ import annotations

import dataclasses
import functools
from collections.abc import Collection, Iterable, Mapping
from enum import StrEnum
from types import MappingProxyType

__all__ = [
    'ESCALATION_TOOLS',
    'FUSED_MEMORY_TOOLS',
    'MCP_TOOL_CATALOGUE',
    'OPERATOR_ONLY',
    'CatalogueDrift',
    'McpServer',
    'ToolCatalogue',
    'id_visible_in',
    'mcp_tool_id',
]

_MODULE_PATH = 'shared/src/shared/mcp_tool_catalogue.py'


class McpServer(StrEnum):
    """The server keys ``MCPLifecycle.mcp_config_json`` uses, hence the tool-id prefixes."""

    FUSED_MEMORY = 'fused-memory'
    ESCALATION = 'escalation'


def mcp_tool_id(server: McpServer, name: str) -> str:
    """The id a Claude session knows *name* on *server* by."""
    return f'mcp__{server.value}__{name}'


def id_visible_in(tool_id: str, visible: Collection[str]) -> bool:
    """Whether *visible* shows *tool_id*: the exact id, or a ``mcp__<server>__*`` entry."""
    if tool_id in visible:
        return True
    prefix, sep, _name = tool_id.rpartition('__')
    return bool(sep) and f'{prefix}__*' in visible


FUSED_MEMORY_TOOLS: tuple[str, ...] = (
    'add_dependency', 'add_episode', 'add_memory', 'add_system_record',
    'apply_rider_verdicts', 'cancel_ticket', 'clear_task_priority_override', 'commit_planning',
    'consolidate_memories', 'count_memories_by_metadata', 'declare_defect',
    'delete_dead_letters', 'delete_entity', 'delete_episode', 'delete_memory',
    'ensure_entity_node', 'find_tasks_by_landed_files', 'find_tasks_by_metadata',
    'get_cancel_children', 'get_curator_state', 'get_cycle_summary_presence',
    'get_dead_letters', 'get_edge_by_uuid', 'get_entity', 'get_entity_by_uuid',
    'get_episode_by_uuid', 'get_episodes', 'get_external_statuses',
    'get_memories_by_metadata', 'get_memory_by_id', 'get_pin_queue',
    'get_queue_stats', 'get_referent_source_counts', 'get_scheduler_events',
    'get_scheduler_state', 'get_status', 'get_status_counts', 'get_statuses',
    'get_task', 'get_task_facts', 'get_tasks', 'get_ticket', 'get_wal_status',
    'list_tickets', 'lookup_defect_ref', 'merge_entities', 'propose_consolidation',
    'reassign_edge', 'rebuild_candidate_key_index', 'rebuild_entity_summaries',
    'record_defect_outcome', 'redact_episode_content', 'refile_task',
    'refile_task_preview', 'refresh_entity_summary', 'release_rider',
    'reload_config', 'remove_dependency', 'remove_task', 'rename_entity',
    'reorder_pin_queue', 'replay_dead_letters', 'replay_event_dead_letters',
    'replay_to_graphiti', 'request_park_eviction', 'resolve_ticket',
    'resync_capability_manifests', 'scan_memory_content', 'search', 'search_tasks',
    'set_entity_summary', 'set_task_claimant', 'set_task_priority_override',
    'set_task_status', 'split_entity', 'stamp_legacy_cancel_reason',
    'stamp_rider_deliverability', 'submit_task', 'trigger_reconciliation',
    'unhalt_reconciliation', 'update_edge', 'update_memory', 'update_task',
)

# escalation.server.create_server's tools plus the operator tools the harness
# composes onto the same server
# (orchestrator/src/orchestrator/mcp/ops_tools.py::OPS_TOOL_NAMES).
ESCALATION_TOOLS: tuple[str, ...] = (
    'abandon_agent_attempt', 'amend_escalation', 'claim_policy_class', 'claim_warm_worktree',
    'clear_verify_host_quarantine', 'declare_pin', 'ensure_main_fix_task',
    'escalate_blocker', 'escalate_info', 'evict_workflow', 'get_escalation',
    'get_merge_halt_status', 'get_merge_queue', 'get_pending_escalations',
    'get_task_escalation_history', 'get_task_escalations', 'get_task_runtime_state',
    'get_warm_lane_status', 'halt_merge_queue', 'halt_scheduler', 'merge_cancel',
    'merge_relane', 'merge_request', 'merge_status', 'promote_to_l2', 'recover_agent_attempt',
    'release_policy_class', 'release_warm_worktree', 'release_workflow', 'reload_config',
    'resolve_escalation_shas', 'resolve_issue', 'resume_scheduler', 'run_agent_trial', 'stamp_triage',
    'unhalt_merge_queue',
)

_CURATION = 'memory and knowledge-graph curation, done by the operator or a curator sitting'
_SERVICE_OPS = 'reconciliation, scheduler and server state the operator reads or repairs'
_OPERATOR_LEVER = (
    'an operator lever: it halts, resumes, reconfigures, overrides or force-moves fleet work'
)
_OPERATOR_SESSION = "serves an operator's interactive session: the warm worktree lane"
_WORKFLOW_ONLY = (
    'recorded only by the orchestrator workflow, never by a dispatched session'
    ' (plans/defect-tests-prd.md decision 7)'
)
_RIDER_RECORDS = (
    'rider records, written by the orchestrator workflow, and by an operator through release_rider,'
    ' never by a dispatched session'
    ' (plans/followup-riders-prd.md decision 7)'
)
_UNCALLED = (
    'fewer than 5 sessions of any dispatched role called it in 2026-12-01..12-15'
    ' (plans/tool-surface-slimming-prd.md D2)'
)
_EXECUTOR_ONLY = (
    'executor-only: refused to every identity but the escalation executor, whose'
    ' rotation has no dispatched role surface yet (task 8423)'
)


def _reasons(server: McpServer, reason: str, names: tuple[str, ...]) -> dict[str, str]:
    return {mcp_tool_id(server, name): reason for name in names}


_FM = McpServer.FUSED_MEMORY
_ESC = McpServer.ESCALATION

# Keyed by tool id, not bare name: reload_config is on both servers. Every
# catalogue id no dispatched surface sees is here with the reason it stays
# hidden (INV-12); orchestrator/tests/test_role_tool_surfaces.py checks that
# this is exactly the catalogue minus every surface's visible set.
OPERATOR_ONLY: Mapping[str, str] = MappingProxyType({
    **_reasons(_FM, _CURATION, (
        'add_episode', 'add_system_record', 'consolidate_memories',
        'count_memories_by_metadata', 'delete_entity', 'delete_episode', 'delete_memory',
        'ensure_entity_node', 'get_cycle_summary_presence', 'get_edge_by_uuid',
        'get_entity_by_uuid', 'get_episode_by_uuid', 'get_episodes',
        'get_referent_source_counts', 'merge_entities', 'propose_consolidation',
        'reassign_edge', 'rebuild_candidate_key_index', 'rebuild_entity_summaries',
        'redact_episode_content', 'refresh_entity_summary', 'rename_entity',
        'replay_to_graphiti', 'scan_memory_content', 'set_entity_summary', 'split_entity',
        'update_edge', 'update_memory',
    )),
    **_reasons(_FM, _SERVICE_OPS, (
        'delete_dead_letters', 'get_curator_state', 'get_dead_letters', 'get_pin_queue',
        'get_queue_stats', 'get_scheduler_events', 'get_scheduler_state', 'get_status',
        'get_wal_status', 'reload_config', 'replay_dead_letters',
        'replay_event_dead_letters', 'resync_capability_manifests',
        'trigger_reconciliation', 'unhalt_reconciliation',
    )),
    **_reasons(_FM, _OPERATOR_LEVER, (
        'clear_task_priority_override', 'refile_task', 'reorder_pin_queue',
        'request_park_eviction', 'set_task_claimant', 'set_task_priority_override',
        'stamp_legacy_cancel_reason',
    )),
    **_reasons(_ESC, _OPERATOR_LEVER, (
        'abandon_agent_attempt', 'clear_verify_host_quarantine', 'evict_workflow', 'halt_merge_queue',
        'halt_scheduler', 'merge_cancel', 'merge_relane', 'release_workflow',
        'recover_agent_attempt', 'reload_config', 'resume_scheduler', 'run_agent_trial', 'unhalt_merge_queue',
    )),
    **_reasons(_ESC, _OPERATOR_SESSION, (
        'claim_warm_worktree', 'get_warm_lane_status', 'release_warm_worktree',
    )),
    **_reasons(_FM, _WORKFLOW_ONLY, ('record_defect_outcome',)),
    **_reasons(_FM, _RIDER_RECORDS, (
        'apply_rider_verdicts', 'release_rider', 'stamp_rider_deliverability',
    )),
    **_reasons(_FM, _UNCALLED, (
        'cancel_ticket', 'commit_planning', 'find_tasks_by_landed_files',
        'get_cancel_children', 'get_external_statuses', 'get_status_counts',
        'get_task_facts', 'remove_dependency', 'remove_task',
    )),
    **_reasons(_ESC, _UNCALLED, (
        'amend_escalation', 'get_merge_halt_status', 'get_task_runtime_state',
        'resolve_escalation_shas',
    )),
    **_reasons(_ESC, _EXECUTOR_ONLY, ('claim_policy_class', 'release_policy_class')),
})


@dataclasses.dataclass(frozen=True)
class CatalogueDrift:
    """How one server's served tool names differ from the catalogue's list for it."""

    server: McpServer
    unlisted: tuple[str, ...]
    stale: tuple[str, ...]

    def __str__(self) -> str:
        return (
            f'the {self.server.value} MCP server and the tool catalogue disagree: '
            f'served but not catalogued {list(self.unlisted)}; '
            f'catalogued but not served {list(self.stale)}. '
            f'Edit {_MODULE_PATH} to match the server, and place each new tool in a '
            f'role surface or in OPERATOR_ONLY.'
        )


@dataclasses.dataclass(frozen=True)
class ToolCatalogue:
    """Each server's sorted bare tool names, and the ids no dispatched surface sees, with why."""

    tools: Mapping[McpServer, tuple[str, ...]]
    operator_only: Mapping[str, str]

    def __post_init__(self) -> None:
        for server, names in self.tools.items():
            duplicates = sorted({n for n in names if names.count(n) > 1})
            if duplicates:
                raise ValueError(
                    f'catalogue names for server {server.value!r} must be unique; '
                    f'duplicated: {duplicates}'
                )
            if list(names) != sorted(names):
                misplaced = [a for a, b in zip(names, names[1:], strict=False) if a > b]
                raise ValueError(
                    f'catalogue names for server {server.value!r} must be sorted; '
                    f'out of order after: {misplaced} (in {list(names)})'
                )
        known = set(self.tool_ids)
        outside = sorted(k for k in self.operator_only if k not in known)
        if outside:
            raise ValueError(
                f'every OPERATOR_ONLY key must be a catalogue tool id '
                f'(mcp__<server>__<name>); not in the catalogue: {outside}'
            )
        blank = sorted(k for k, reason in self.operator_only.items() if not reason.strip())
        if blank:
            raise ValueError(
                f'every OPERATOR_ONLY entry needs a non-blank reason (INV-12); blank: {blank}'
            )

    @functools.cached_property
    def tool_ids(self) -> tuple[str, ...]:
        """Every id, fused-memory first then escalation, each in name order."""
        return tuple(
            mcp_tool_id(server, name)
            for server in McpServer
            for name in self.tools.get(server, ())
        )

    def drift(self, server: McpServer, served: Iterable[str]) -> CatalogueDrift | None:
        """None when *served* equals this catalogue's names for *server*."""
        served_set = set(served)
        listed = set(self.tools.get(server, ()))
        if served_set == listed:
            return None
        return CatalogueDrift(
            server=server,
            unlisted=tuple(sorted(served_set - listed)),
            stale=tuple(sorted(listed - served_set)),
        )

    def _visible_somewhere(self, tool_id: str, visible_sets: list[Collection[str]]) -> bool:
        return any(id_visible_in(tool_id, visible) for visible in visible_sets)

    def unhomed(self, visible_sets: Iterable[Collection[str]]) -> tuple[str, ...]:
        """The ids no set in *visible_sets* shows and OPERATOR_ONLY does not hold."""
        sets = list(visible_sets)
        return tuple(
            tool_id for tool_id in self.tool_ids
            if tool_id not in self.operator_only and not self._visible_somewhere(tool_id, sets)
        )

    def operator_only_but_visible(
        self, visible_sets: Iterable[Collection[str]],
    ) -> tuple[str, ...]:
        """The OPERATOR_ONLY ids some set in *visible_sets* shows anyway."""
        sets = list(visible_sets)
        return tuple(
            tool_id for tool_id in self.tool_ids
            if tool_id in self.operator_only and self._visible_somewhere(tool_id, sets)
        )


MCP_TOOL_CATALOGUE = ToolCatalogue(
    tools=MappingProxyType({_FM: FUSED_MEMORY_TOOLS, _ESC: ESCALATION_TOOLS}),
    operator_only=OPERATOR_ONLY,
)
