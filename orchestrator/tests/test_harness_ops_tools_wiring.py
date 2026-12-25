"""The harness serves the operator tools on its escalation server.

``Harness._start_escalation_server`` composes
``orchestrator/src/orchestrator/mcp/ops_tools.py::register_ops_tools`` onto
the server ``create_server`` returns. The ops-tool tests build their server
through ``_escalation_server_factory.py::dark_factory_server`` and cannot see
the harness's own composition; this is the guard that fails if the harness
stops serving the tools, or stops wiring them to itself.
"""

from __future__ import annotations

import dataclasses
import os
import threading
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _escalation_server_capture import composed_escalation_server
from _warm_lane_scenes import warm_pool_config
from fastmcp import Client, FastMCP
from shared.uuid_prefix_guard import UuidPrefixGuardMiddleware

from orchestrator.harness import Harness
from orchestrator.lane_lifecycle import LaneLifecycle
from orchestrator.mcp.ops_tools import OPS_TOOL_NAMES, WarmLaneStatusAnswer

pytestmark = pytest.mark.medium

_WARM_LANE_STATUS_KEYS = set(WarmLaneStatusAnswer.model_fields)


def _build_harness(mock_orch_config) -> Harness:
    mock_orch_config.max_concurrent_tasks = 2
    mock_orch_config.fused_memory.project_id = 'test-project'
    mock_orch_config.escalation.host = '127.0.0.1'
    mock_orch_config.escalation.port = 0

    with patch('orchestrator.harness.McpLifecycle'), \
         patch('orchestrator.harness.Scheduler'), \
         patch('orchestrator.harness.BriefingAssembler'):
        h = Harness(mock_orch_config)
    h.review_checkpoint = None
    return h


async def _served_answer(server: FastMCP, name: str, **arguments: Any) -> Any:
    """*name*'s answer as a client is served it, over an in-memory MCP session."""
    async with Client(server) as client:
        result = await client.call_tool(name, arguments)
    return result.structured_content


@pytest.mark.asyncio
async def test_the_served_server_lists_the_operator_tools(mock_orch_config) -> None:
    server = await composed_escalation_server(_build_harness(mock_orch_config))

    names = {tool.name for tool in await server.list_tools()}

    assert names >= OPS_TOOL_NAMES, f'missing: {sorted(OPS_TOOL_NAMES - names)}'


@pytest.mark.asyncio
async def test_release_workflow_on_an_idle_task_reads_the_harness(
    mock_orch_config,
) -> None:
    h = _build_harness(mock_orch_config)
    h.scheduler.get_status = AsyncMock(return_value='pending')
    server = await composed_escalation_server(h)

    result = await _served_answer(server, 'release_workflow', task_id='77', timeout_secs=1)

    assert result == {'released': False, 'was_active': False, 'slot_cleared': True, 'parked': None}
    h.scheduler.get_status.assert_awaited_once_with('77')


@pytest.mark.asyncio
async def test_get_merge_halt_status_answers_from_the_harness(
    mock_orch_config,
) -> None:
    server = await composed_escalation_server(_build_harness(mock_orch_config))

    assert await _served_answer(server, 'get_merge_halt_status') == {'wired': False}


@pytest.mark.asyncio
async def test_the_served_servers_prefix_guard_forwards_for_every_tool_it_serves(
    mock_orch_config,
) -> None:
    """PRD uuid-prefix-resolution C3, on the server the harness composes.

    Every tool the harness serves forwards on ambiguity, including those a
    registrar composes after ``create_server`` returns. A tool moved out of
    ``create_server`` without being declared to it fails here.
    """
    server = await composed_escalation_server(_build_harness(mock_orch_config))
    guards = [m for m in server.middleware if isinstance(m, UuidPrefixGuardMiddleware)]

    assert len(guards) == 1
    served = {tool.name for tool in await server.list_tools()}
    assert guards[0].forward_on_ambiguity_tools == served


@pytest.mark.asyncio
async def test_get_warm_lane_status_matches_the_live_pool(mock_orch_config) -> None:
    """The served answer is the harness's own pool, read on the event-loop thread."""
    mock_orch_config.git = warm_pool_config().model_copy(
        update={'warm_lane_reclaim_on_exhaustion': True},
    )
    h = _build_harness(mock_orch_config)
    pool = h.git_ops.warm_lane_pool
    assert pool is not None
    predicate_threads: list[int] = []

    def is_dispatched(tid: str) -> bool:
        predicate_threads.append(threading.get_ident())
        return tid == '42'

    h.scheduler.is_dispatched = is_dispatched
    await pool.acquire_for('42')
    await pool.acquire_for('43')
    server = await composed_escalation_server(h)

    answer = await _served_answer(server, 'get_warm_lane_status')
    served_threads = list(predicate_threads)

    assert set(answer) == _WARM_LANE_STATUS_KEYS
    assert answer['enabled'] is True
    assert answer['unavailable_reason'] is None
    assert answer['records_error'] is None
    assert answer['census'] == dataclasses.asdict(h.git_ops.warm_lane_census())
    assert answer['census']['n_assigned_dispatched'] == 1
    assert answer['census']['n_pinned_non_dispatched'] == 1
    task_by_lane = {lane: task for task, lane in pool.assignments_snapshot().items()}
    assert [(row['lane'], row['state'], row['task_id']) for row in answer['lanes']] == [
        (lane.name, state.value, task_by_lane.get(lane))
        for lane, state in pool.lane_states().items()
    ]
    assert [row['dispatched'] for row in answer['lanes']] == [True, False, None]
    records = LaneLifecycle(h.git_ops.worktree_base)
    for row in answer['lanes']:
        record = records.read(row['lane'])
        expected = (None, None) if record is None else (record.state.value, record.task_id)
        assert (row['record_state'], row['record_task_id']) == expected
    assert [row['record_state'] for row in answer['lanes']][:2] == ['assigned', 'assigned']
    assert served_threads
    assert set(served_threads) == {threading.get_ident()}


@pytest.mark.asyncio
async def test_get_warm_lane_status_serves_unreadable_records_as_records_error(
    mock_orch_config,
) -> None:
    """An unreadable ``.lane-state`` record reaches the wire as text, not a crash."""
    if os.geteuid() == 0:
        pytest.skip('root reads a mode-000 file')
    mock_orch_config.git = warm_pool_config()
    h = _build_harness(mock_orch_config)

    def is_dispatched(tid: str) -> bool:
        return True

    h.scheduler.is_dispatched = is_dispatched
    pool = h.git_ops.warm_lane_pool
    assert pool is not None
    acquired = await pool.acquire_for('42')
    assert acquired is not None
    record_file = LaneLifecycle(h.git_ops.worktree_base).state_dir / f'{acquired[0].name}.json'
    assert record_file.is_file()
    server = await composed_escalation_server(h)
    record_file.chmod(0o000)
    try:
        answer = await _served_answer(server, 'get_warm_lane_status')
    finally:
        record_file.chmod(0o600)

    assert set(answer) == _WARM_LANE_STATUS_KEYS
    assert isinstance(answer['records_error'], str) and answer['records_error']
    assert answer['census']['n_quarantined'] is None
    assert all(
        row['record_state'] is None and row['record_task_id'] is None
        for row in answer['lanes']
    )


@pytest.mark.asyncio
async def test_get_warm_lane_status_on_a_harness_without_a_pool(mock_orch_config) -> None:
    server = await composed_escalation_server(_build_harness(mock_orch_config))

    answer = await _served_answer(server, 'get_warm_lane_status')

    assert set(answer) == _WARM_LANE_STATUS_KEYS
    assert answer['enabled'] is False
    assert answer['census'] is None
    assert answer['lanes'] == []
