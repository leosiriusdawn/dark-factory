"""The shadow steward's recording escalation MCP server.

The server stands in for the live escalation server inside a shadow steward
invocation: it carries the live tool table, records every write call, and
answers reads from a per-cell snapshot, so the shadow arm can never reach a
production queue.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pytest
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from escalation.server import create_server
from fastmcp import Client
from fastmcp.client.transports import StdioTransport

from orchestrator.agents.roles import STEWARD
from orchestrator.mcp import escalation_recorder
from orchestrator.mcp.escalation_recorder import (
    RecorderNeverServed,
    build_recorder,
    clear_served,
    is_recorder_entry,
    mark_served,
    read_recorded_calls,
    record_call,
    recorder_server_entry,
    require_served,
    write_recorder_snapshot,
)
from orchestrator.mcp_lifecycle import plan_tools_mcp_server
from orchestrator.shadow_steward import RecordedCall

pytestmark = pytest.mark.medium

_PREFIX = 'mcp__escalation__'
_STEWARD_ESCALATION_TOOLS = frozenset(
    name.removeprefix(_PREFIX) for name in STEWARD.allowed_tools if name.startswith(_PREFIX)
)

_WRITES: dict[str, dict[str, Any]] = {
    'resolve_issue': {'escalation_id': 'esc-42-1', 'resolution': 'retry it', 'action': 'resume'},
    'escalate_blocker': {
        'task_id': '42', 'agent_role': 'steward', 'summary': 'stuck', 'detail': 'still stuck',
    },
    'escalate_info': {'task_id': '42', 'agent_role': 'steward', 'summary': 'fyi'},
    'declare_pin': {'task_id': '42'},
    'ensure_main_fix_task': {'task_id': '42'},
    'merge_request': {'task_id': '42', 'branch': 'task/42', 'worktree': '/tmp/wt'},
}


def _l0(queue: EscalationQueue) -> Escalation:
    esc = Escalation(
        id=queue.make_id('42'), task_id='42', agent_role='implementer',
        severity='blocking', category='task_failure', summary='verify red',
    )
    queue.submit(esc)
    return esc


@pytest.fixture
def live_queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'production-queue')


@pytest.fixture
def recorder_paths(tmp_path: Path, live_queue: EscalationQueue) -> tuple[Path, Path, dict]:
    record_to = tmp_path / 'cell' / 'calls.jsonl'
    snapshot = tmp_path / 'cell' / 'snapshot.json'
    escalation = _l0(live_queue).to_dict()
    write_recorder_snapshot(snapshot, escalation, [escalation])
    return record_to, snapshot, escalation


@pytest.fixture
def task_snapshot(
    tmp_path: Path, live_queue: EscalationQueue,
) -> tuple[Path, Path, list[dict[str, Any]]]:
    """A snapshot of task 42's L0, a sibling L0 and a pending L1, in that order."""
    record_to = tmp_path / 'cell' / 'calls.jsonl'
    snapshot = tmp_path / 'cell' / 'snapshot.json'
    l0, sibling = _l0(live_queue), _l0(live_queue)
    l1 = Escalation(
        id=live_queue.make_id('42'), task_id='42', agent_role='steward',
        severity='blocking', category='task_failure', summary='needs a human', level=1,
    )
    live_queue.submit(l1)
    records = [esc.to_dict() for esc in (l0, sibling, l1)]
    write_recorder_snapshot(snapshot, records[0], records)
    return record_to, snapshot, records


async def _call(server, tool: str, arguments: dict[str, Any]) -> Any:
    async with Client(server) as client:
        result = await client.call_tool(tool, arguments)
    return result.structured_content


def _queue_bytes(queue: EscalationQueue) -> dict[str, bytes]:
    root = queue.queue_dir
    return {
        str(path.relative_to(root)): path.read_bytes()
        for path in sorted(root.rglob('*')) if path.is_file()
    }


@pytest.mark.asyncio
async def test_the_tool_table_is_the_stewards_escalation_allowlist_with_live_schemas(
    tmp_path: Path, recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    recorder = build_recorder(record_to, snapshot)
    live = create_server(EscalationQueue(tmp_path / 'scratch'), startup_sweep=False)

    recorded = {tool.name: tool for tool in await recorder.list_tools()}
    live_tools = {tool.name: tool for tool in await live.list_tools()}

    assert recorder.name == 'escalation'
    assert set(recorded) == _STEWARD_ESCALATION_TOOLS
    for name, tool in recorded.items():
        assert tool.parameters == live_tools[name].parameters, name


@pytest.mark.asyncio
@pytest.mark.parametrize('tool', sorted(_WRITES))
async def test_a_write_call_is_recorded_and_answered_as_a_success(
    tool: str, recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    answer = await _call(recorder, tool, _WRITES[tool])

    assert isinstance(answer, dict)
    assert 'error' not in answer
    [call] = read_recorded_calls(record_to)
    assert call.tool == tool
    assert {key: call.arguments[key] for key in _WRITES[tool]} == _WRITES[tool]


@pytest.mark.asyncio
async def test_a_recorded_call_carries_the_live_defaults_the_agent_omitted(
    recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    await _call(recorder, 'resolve_issue', {'escalation_id': 'esc-42-1', 'resolution': 'go'})

    [call] = read_recorded_calls(record_to)
    assert call.arguments['action'] == 'resume'


@pytest.mark.asyncio
async def test_calls_are_read_back_in_order_and_record_call_is_the_shared_writer(
    recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    await _call(recorder, 'escalate_info', _WRITES['escalate_info'])
    record_call(record_to, 'declare_pin', {'task_id': '42'})
    await _call(recorder, 'resolve_issue', _WRITES['resolve_issue'])

    calls = read_recorded_calls(record_to)
    assert [call.tool for call in calls] == ['escalate_info', 'declare_pin', 'resolve_issue']
    assert calls[1] == RecordedCall('declare_pin', {'task_id': '42'})


def test_no_record_file_reads_as_no_calls(tmp_path: Path) -> None:
    assert read_recorded_calls(tmp_path / 'absent.jsonl') == ()


@pytest.mark.asyncio
async def test_get_escalation_answers_from_the_snapshot(
    recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, escalation = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    found = await _call(recorder, 'get_escalation', {'escalation_id': escalation['id']})
    missing = await _call(recorder, 'get_escalation', {'escalation_id': 'esc-other-9'})

    assert found == escalation
    assert set(missing) == {'error'}
    assert 'esc-other-9' in missing['error']
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_the_list_reads_answer_with_the_snapshot_pending_list(
    recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, escalation = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    pending = await _call(recorder, 'get_pending_escalations', {})
    history = await _call(recorder, 'get_task_escalation_history', {'task_id': '42'})

    assert pending == {'result': [escalation]}
    assert history['escalations'] == [escalation]
    assert history['count'] == 1
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_get_escalation_answers_any_record_of_the_snapshot(
    task_snapshot: tuple[Path, Path, list[dict[str, Any]]],
) -> None:
    record_to, snapshot, [_l0_record, sibling, _l1] = task_snapshot
    recorder = build_recorder(record_to, snapshot)

    found = await _call(recorder, 'get_escalation', {'escalation_id': sibling['id']})
    missing = await _call(recorder, 'get_escalation', {'escalation_id': 'esc-other-9'})

    assert found == sibling
    assert set(missing) == {'error'}
    assert 'esc-other-9' in missing['error']
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_the_list_reads_honour_the_level_filter(
    task_snapshot: tuple[Path, Path, list[dict[str, Any]]],
) -> None:
    record_to, snapshot, [l0_record, sibling, l1] = task_snapshot
    recorder = build_recorder(record_to, snapshot)

    pending = await _call(recorder, 'get_pending_escalations', {'level': 0})
    history = await _call(
        recorder, 'get_task_escalation_history', {'task_id': '42', 'level': 1},
    )

    assert pending == {'result': [l0_record, sibling]}
    assert history['escalations'] == [l1]
    assert history['count'] == 1
    assert history['level_filter'] == 1
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_the_list_reads_answer_nothing_for_another_task(
    task_snapshot: tuple[Path, Path, list[dict[str, Any]]],
) -> None:
    record_to, snapshot, _records = task_snapshot
    recorder = build_recorder(record_to, snapshot)

    pending = await _call(recorder, 'get_pending_escalations', {'task_id': '43'})
    history = await _call(recorder, 'get_task_escalation_history', {'task_id': '43'})

    assert pending == {'result': []}
    assert history['count'] == 0
    assert history['escalations'] == []
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_get_pending_escalations_reads_an_empty_task_id_as_no_filter(
    task_snapshot: tuple[Path, Path, list[dict[str, Any]]],
) -> None:
    record_to, snapshot, records = task_snapshot
    recorder = build_recorder(record_to, snapshot)

    pending = await _call(recorder, 'get_pending_escalations', {'task_id': ''})

    assert pending == {'result': records}
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_merge_status_answers_that_no_merge_client_exists(
    recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    answer = await _call(recorder, 'merge_status', {'task_id': '42'})

    assert set(answer) == {'error'}
    assert 'merge' in answer['error']
    assert read_recorded_calls(record_to) == ()


@pytest.mark.asyncio
async def test_no_recorder_call_touches_a_production_queue(
    live_queue: EscalationQueue, recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, escalation = recorder_paths
    recorder = build_recorder(record_to, snapshot)
    before = _queue_bytes(live_queue)

    for tool, arguments in _WRITES.items():
        await _call(recorder, tool, {**arguments, 'escalation_id': escalation['id']}
                    if tool == 'resolve_issue' else arguments)
    await _call(recorder, 'get_escalation', {'escalation_id': escalation['id']})
    await _call(recorder, 'get_pending_escalations', {})

    assert _queue_bytes(live_queue) == before


def test_the_server_entry_launches_this_module_over_stdio(tmp_path: Path) -> None:
    record_to, snapshot = tmp_path / 'calls.jsonl', tmp_path / 'snapshot.json'

    entry = recorder_server_entry(record_to, snapshot)

    assert entry == {
        'command': sys.executable,
        'args': [
            '-m', 'orchestrator.mcp.escalation_recorder',
            '--record-to', str(record_to), '--snapshot', str(snapshot),
        ],
    }
    assert is_recorder_entry(entry)


def test_a_live_url_entry_or_the_plan_tools_entry_is_not_a_recorder(tmp_path: Path) -> None:
    plan_tools = plan_tools_mcp_server(
        tmp_path, tmp_path / 'wt', python_executable=sys.executable,
    )

    assert not is_recorder_entry({'type': 'http', 'url': 'http://127.0.0.1:8102/mcp'})
    assert not is_recorder_entry(plan_tools)


def test_the_module_has_a_command_line(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(sys, 'argv', ['escalation_recorder', '--help'])

    with pytest.raises(SystemExit) as exited:
        escalation_recorder.main()

    assert exited.value.code == 0
    assert '--record-to' in capsys.readouterr().out


@pytest.mark.asyncio
async def test_the_server_entry_serves_and_records_a_call_over_stdio(
    tmp_path: Path, recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    entry = recorder_server_entry(record_to, snapshot)
    transport = StdioTransport(
        command=entry['command'], args=entry['args'], cwd=str(tmp_path), keep_alive=False,
    )

    async with Client(transport) as client:
        tools = await client.list_tools()
        answer = await client.call_tool('resolve_issue', _WRITES['resolve_issue'])

    assert {tool.name for tool in tools} == _STEWARD_ESCALATION_TOOLS
    assert answer.structured_content == {'success': True, 'tool': 'resolve_issue'}
    [call] = read_recorded_calls(record_to)
    assert call.tool == 'resolve_issue'
    assert {key: call.arguments[key] for key in _WRITES['resolve_issue']} == _WRITES['resolve_issue']
    require_served(record_to)


def test_a_recorder_no_client_reached_has_never_served(tmp_path: Path) -> None:
    with pytest.raises(RecorderNeverServed) as raised:
        require_served(tmp_path / 'cell' / 'calls.jsonl')

    assert str(tmp_path / 'cell') in str(raised.value)


def test_a_cleared_marker_no_longer_vouches_for_the_recorder(tmp_path: Path) -> None:
    record_to = tmp_path / 'cell' / 'calls.jsonl'
    mark_served(record_to)
    clear_served(record_to)
    clear_served(record_to)

    with pytest.raises(RecorderNeverServed):
        require_served(record_to)


@pytest.mark.asyncio
async def test_listing_the_tool_table_marks_the_recorder_served(
    recorder_paths: tuple[Path, Path, dict],
) -> None:
    record_to, snapshot, _ = recorder_paths
    recorder = build_recorder(record_to, snapshot)

    with pytest.raises(RecorderNeverServed):
        require_served(record_to)
    async with Client(recorder) as client:
        await client.list_tools()

    require_served(record_to)
