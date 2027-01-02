"""An agent's tool call all the way, through a real stdio server (``plans/remote-agent-workers-prd.md`` §6, B7)."""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _agent_attempt_fakes import PROJECT, TASK, binding
from _agent_tool_bridge import (
    CALLER,
    ROOT,
    ToolBridge,
    ToolScene,
    relay,
    relay_environment,
    tool_bridge,
    tool_scene,
)
from _central_server_fake import listed_tool, tool_result
from mcp import McpError, types
from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_attempt_state import EffectOutcome
from orchestrator.agent_protocol import ToolMethod
from orchestrator.agent_tool_link import LinkedAnswer, LinkedCall, ask
from orchestrator.agent_tool_relay import RelayedServers

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.real_mcp_session]

FM, ESC = McpServer.FUSED_MEMORY, McpServer.ESCALATION


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> AsyncIterator[ToolScene]:
    async with tool_scene(tmp_path / 'attempts.db') as opened:
        yield opened


@pytest_asyncio.fixture
async def bridge(scene: ToolScene, tmp_path: Path) -> AsyncIterator[ToolBridge]:
    async with tool_bridge(scene, tmp_path / 'workspace') as opened:
        yield opened


def _said(result: types.CallToolResult) -> str:
    """The text of a tool error."""
    [block] = result.content
    assert result.isError and isinstance(block, types.TextContent)
    return block.text


# --- What an authorised agent gets -------------------------------------------


async def test_a_client_sees_the_granted_tools_of_its_server(scene: ToolScene, bridge: ToolBridge) -> None:
    scene.memory.listed = [
        listed_tool('update_task', 'id', 'title', 'status', 'client_op_id', required=('id',)),
        listed_tool('delete_memory', 'memory_id')]
    scene.escalation.listed = [listed_tool('escalate_info', 'task_id'), listed_tool('resolve_issue', 'id')]

    async with relay(bridge, FM) as memory:
        seen = await memory.list_tools()
    async with relay(bridge, ESC) as escalation:
        also_seen = await escalation.list_tools()

    assert [(tool.name, sorted(tool.inputSchema['properties'])) for tool in seen.tools] == [
        ('update_task', ['id', 'title'])]
    assert [tool.name for tool in also_seen.tools] == ['escalate_info']


async def test_a_read_gets_the_servers_whole_result(scene: ToolScene, bridge: ToolBridge) -> None:
    result = tool_result({'results': [{'fact': 'ü'}]}, _meta={'kept': True})
    scene.memory.tool('search').answer = lambda arguments: result

    async with relay(bridge) as client:
        answer = await client.call_tool('search', {'query': 'q', 'project_id': PROJECT})

    assert answer.structuredContent == {'results': [{'fact': 'ü'}]}
    assert answer.meta == {'kept': True}
    assert answer.content == [types.TextContent(type='text', text=json.dumps({'results': [{'fact': 'ü'}]}))]
    assert not answer.isError
    assert scene.memory.calls('search') == [{
        'query': 'q', 'project_id': PROJECT, 'caller_agent_id': CALLER.agent_id, 'caller_task_id': TASK}]


async def test_calls_at_once_get_their_own_answers(scene: ToolScene, bridge: ToolBridge) -> None:
    scene.memory.tool('search').answer = lambda arguments: tool_result({'asked': arguments['query']})
    queries = [f'query-{number}' for number in range(12)]

    async with relay(bridge) as client:
        answers = await asyncio.gather(*(client.call_tool('search', {'query': query}) for query in queries))

    assert [answer.structuredContent for answer in answers] == [{'asked': query} for query in queries]


async def test_a_change_whose_first_reply_is_lost_succeeds_and_is_made_once(
    scene: ToolScene, bridge: ToolBridge,
) -> None:
    scene.memory.tool('update_task').cuts = 1

    async with relay(bridge) as client:
        answer = await client.call_tool('update_task', {'id': TASK, 'details': 'found it'})

    assert not answer.isError
    assert len(scene.memory.calls('update_task')) == 2
    assert len(scene.memory.applied_to('update_task')) == 1
    assert [effect.outcome for effect in (await scene.record()).effects] == [EffectOutcome.APPLIED]


async def test_a_call_that_is_made_again_under_its_id_is_answered_again_and_made_once(
    scene: ToolScene, bridge: ToolBridge,
) -> None:
    scene.memory.tool('submit_task').answer = lambda arguments: tool_result({'ticket': len(scene.memory.applied)})

    def filing(title: str) -> LinkedCall:
        return LinkedCall(
            call_id='the-id', server=FM, method=ToolMethod.CALL, tool='submit_task', arguments={'title': title})

    first = await ask(bridge.directory, filing('a bug'))
    again = await ask(bridge.directory, filing('a bug'))
    changed = await ask(bridge.directory, filing('another bug'))

    assert first == again == LinkedAnswer(result=tool_result({'ticket': 1}), is_error=False)
    assert changed.is_error
    assert 'other arguments' in str(changed.result)
    assert len(scene.memory.applied_to('submit_task')) == 1


# --- What is refused ---------------------------------------------------------


@pytest.mark.parametrize(('server', 'tool', 'arguments', 'why'), [
    (FM, 'search', {'query': 'q', 'project_id': 'reify'}, f'project_id must be {PROJECT}'),
    (FM, 'get_task', {'id': '7', 'project_root': '/srv/reify'}, f'project_root must be {ROOT}'),
    (FM, 'set_task_status', {'id': TASK, 'status': 'done'}, "set_task_status' is not granted"),
    (ESC, 'escalate_info', {'agent_role': 'steward', 'summary': 's'}, 'agent_role must be implementer'),
])
async def test_what_is_not_allowed_is_an_error_the_agent_can_read(
    scene: ToolScene, bridge: ToolBridge, server: McpServer, tool: str, arguments: Mapping[str, Any], why: str,
) -> None:
    async with relay(bridge, server) as client:
        answer = await client.call_tool(tool, dict(arguments))

    assert why in _said(answer)
    assert scene.asked == 0


@pytest.mark.parametrize('ends', ['expired', 'revoked'])
async def test_nothing_is_called_once_the_attempt_may_not_act(
    scene: ToolScene, bridge: ToolBridge, ends: str,
) -> None:
    async with relay(bridge) as client:
        if ends == 'expired':
            scene.clock.advance(scene.policy.transport.lease_secs)
        else:
            scene.revoked.add(binding().name)
        read = await client.call_tool('search', {'query': 'q'})
        change = await client.call_tool('update_task', {'title': 't'})

    assert 'may not act any more' in _said(read)
    assert 'may not act any more' in _said(change)
    assert scene.asked == 0


async def test_a_list_nobody_can_answer_is_a_protocol_error(scene: ToolScene, bridge: ToolBridge) -> None:
    scene.memory.go_down()

    async with relay(bridge) as client:
        with pytest.raises(McpError, match='fused-memory'):
            await client.list_tools()


async def test_an_agent_whose_conversation_is_gone_gets_an_error(scene: ToolScene, bridge: ToolBridge) -> None:
    release = scene.memory.tool('search').hold()

    async with relay(bridge) as client:
        calling = asyncio.create_task(client.call_tool('search', {'query': 'q'}))
        await scene.memory.has_applied('search')
        await bridge.hang_up()
        waiting = await calling
        later = await client.call_tool('search', {'query': 'q'})
        with pytest.raises(McpError):
            await client.list_tools()
        release.set()

    assert 'unknown' in _said(waiting)
    assert 'nothing was sent' in _said(later)


# --- The process and its configuration ---------------------------------------


async def _run(*args: str) -> tuple[int | None, str, str]:
    """Run the relay with *args* and an input that ends at once."""
    process = await asyncio.create_subprocess_exec(
        sys.executable, '-m', 'orchestrator.agent_tool_relay', *args, env=relay_environment(),
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    out, err = await process.communicate()
    return process.returncode, out.decode(), err.decode()


async def test_it_ends_with_its_client(bridge: ToolBridge) -> None:
    status, out, _ = await _run('--server', FM, '--link', str(bridge.directory))

    assert (status, out) == (0, '')


async def test_without_a_link_it_says_so_and_fails(tmp_path: Path) -> None:
    status, out, err = await _run('--server', FM, '--link', str(tmp_path))

    assert status == 1
    assert out == ''
    assert str(tmp_path) in err


async def test_the_agents_configuration_names_processes_only(tmp_path: Path) -> None:
    config = RelayedServers((FM, ESC), tmp_path).mcp_config_json(
        'http://127.0.0.1:9/mcp', escalation_identity=CALLER.agent_id)

    assert config == {'mcpServers': {
        server: {
            'command': sys.executable,
            'args': ['-m', 'orchestrator.agent_tool_relay', '--server', server, '--link', str(tmp_path)]}
        for server in ('fused-memory', 'escalation')}}
