"""The fused-memory server's served tool descriptions and instructions, held to a budget.

FUSED_MEMORY_BUDGET is the checked-in per-tool limit on what a client is
served; raising an entry is a reviewed diff, not silent growth.

The sizes are measured on CPython 3.13+, which strips docstring indentation at
compile time. Most tools serve their docstring as-is, so under 3.11 or 3.12
(still allowed by requires-python) each would carry its closure indentation and
overrun its entry; only the agent_tool_descriptions constants, written at
column 0, are immune.
"""

from __future__ import annotations

from types import MappingProxyType
from unittest.mock import AsyncMock

import pytest
from shared.tool_description_budget import DescriptionBudget, budget_breaches, served_surface

from fused_memory.server.tools import create_mcp_server

FUSED_MEMORY_BUDGET = DescriptionBudget(
    tools=MappingProxyType({
        'add_dependency': 1750,
        'add_episode': 6750,
        'add_memory': 4750,
        'add_system_record': 2250,
        'apply_rider_verdicts': 1250,
        'cancel_ticket': 1000,
        'clear_task_priority_override': 500,
        'commit_planning': 2500,
        'consolidate_memories': 12000,
        'count_memories_by_metadata': 1750,
        'declare_defect': 1000,
        'delete_dead_letters': 4000,
        'delete_entity': 1250,
        'delete_episode': 1000,
        'delete_memory': 7250,
        'ensure_entity_node': 3750,
        'find_tasks_by_landed_files': 2000,
        'find_tasks_by_metadata': 2000,
        'get_cancel_children': 1000,
        'get_curator_state': 1250,
        'get_cycle_summary_presence': 3500,
        'get_dead_letters': 750,
        'get_edge_by_uuid': 1000,
        'get_entity': 2500,
        'get_entity_by_uuid': 1250,
        'get_episode_by_uuid': 750,
        'get_episodes': 750,
        'get_external_statuses': 2250,
        'get_memories_by_metadata': 2500,
        'get_memory_by_id': 6750,
        'get_pin_queue': 750,
        'get_queue_stats': 4000,
        'get_referent_source_counts': 750,
        'get_scheduler_events': 750,
        'get_scheduler_state': 1000,
        'get_status': 2750,
        'get_status_counts': 750,
        'get_statuses': 1750,
        'get_task': 750,
        'get_task_facts': 1000,
        'get_tasks': 2000,
        'get_ticket': 1000,
        'get_wal_status': 1000,
        'list_tickets': 1500,
        'lookup_defect_ref': 500,
        'merge_entities': 1500,
        'propose_consolidation': 1500,
        'reassign_edge': 1750,
        'rebuild_candidate_key_index': 1500,
        'rebuild_entity_summaries': 1750,
        'record_defect_outcome': 1250,
        'redact_episode_content': 1500,
        'refile_task': 2000,
        'refile_task_preview': 2000,
        'refresh_entity_summary': 1750,
        'reload_config': 1000,
        'release_rider': 1000,
        'remove_dependency': 1500,
        'remove_task': 1250,
        'rename_entity': 1500,
        'reorder_pin_queue': 500,
        'replay_dead_letters': 1000,
        'replay_event_dead_letters': 1500,
        'replay_to_graphiti': 500,
        'request_park_eviction': 1500,
        'resolve_ticket': 2250,
        'resync_capability_manifests': 1250,
        'scan_memory_content': 4000,
        'search': 2500,
        'search_tasks': 2250,
        'set_entity_summary': 1500,
        'set_task_claimant': 1000,
        'set_task_priority_override': 750,
        'set_task_status': 3878,
        'split_entity': 1750,
        'stamp_legacy_cancel_reason': 1000,
        'stamp_rider_deliverability': 750,
        'submit_task': 3250,
        'trigger_reconciliation': 1750,
        'unhalt_reconciliation': 1000,
        'update_edge': 2000,
        'update_memory': 4750,
        'update_task': 3500,
    }),
    instructions=2200,
    table_home='fused-memory/tests/test_fused_memory_tool_description_budget.py::FUSED_MEMORY_BUDGET',
)


@pytest.mark.asyncio
async def test_the_served_surface_fits_its_budget():
    service = AsyncMock()
    service.durable_queue = None

    surface = await served_surface(create_mcp_server(service))

    breaches = budget_breaches(surface, FUSED_MEMORY_BUDGET)
    assert breaches == [], '\n'.join(map(str, breaches))
