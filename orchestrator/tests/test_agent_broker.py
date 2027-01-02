"""The one place that answers a remote agent's tool calls (``plans/remote-agent-workers-prd.md`` §6, B7)."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Mapping
from pathlib import Path
from typing import Any, Final

import pytest
import pytest_asyncio
from _agent_attempt_fakes import LOST, PROJECT, TASK, binding, result_sealed
from _agent_tool_bridge import CALLER, IDENTITY_HEADER, ROOT, ToolScene, text_of, tool_scene
from _central_server_fake import listed_tool, tool_result
from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_channel import ToolAnswer
from orchestrator.agent_protocol import RequestRef

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.real_mcp_session]

FM, ESC = McpServer.FUSED_MEMORY, McpServer.ESCALATION
SECRET: Final = 'what-the-agent-wrote'


@pytest_asyncio.fixture
async def scene(tmp_path: Path) -> AsyncIterator[ToolScene]:
    async with tool_scene(tmp_path / 'attempts.db') as opened:
        yield opened


# --- Reads -------------------------------------------------------------------


async def test_a_read_reaches_its_own_server_once_as_the_callers(scene: ToolScene) -> None:
    result = tool_result({'results': ['a fact']}, _meta={'kept': True})
    scene.memory.tool('search').answer = lambda arguments: result

    answer = await scene.broker().answer(scene.call('search', {'query': 'q'}))

    assert answer == ToolAnswer(result=result, is_error=False)
    assert scene.memory.calls() == [{
        'query': 'q', 'project_id': PROJECT, 'caller_agent_id': CALLER.agent_id, 'caller_task_id': TASK}]
    assert scene.escalation.requests == []


async def test_the_escalation_server_hears_who_asks(scene: ToolScene) -> None:
    await scene.broker().answer(scene.call('get_escalation', {'escalation_id': 'esc-1'}, server=ESC))

    assert scene.escalation.calls() == [{'escalation_id': 'esc-1', 'project_root': ROOT}]
    assert {request.headers[IDENTITY_HEADER.lower()] for request in scene.escalation.requests} == {CALLER.agent_id}
    assert scene.memory.requests == []


async def test_a_tools_own_error_is_passed_on(scene: ToolScene) -> None:
    result = tool_result({'error': 'no such task'}, is_error=True)
    scene.memory.tool('get_task').answer = lambda arguments: result

    assert await scene.broker().answer(scene.call('get_task', {'id': '7'})) == ToolAnswer(result, is_error=True)


@pytest.mark.parametrize('mishap', ['down', 'cut'])
async def test_a_read_that_gets_no_answer_is_an_error_and_ends_nothing(scene: ToolScene, mishap: str) -> None:
    if mishap == 'down':
        scene.escalation.go_down()
    scene.escalation.tool('get_escalation').cuts = 99
    broker = scene.broker()

    failed = await broker.answer(scene.call('get_escalation', {'escalation_id': 'esc-1'}, server=ESC))

    assert 'get_escalation' in text_of(failed)
    assert not (await broker.answer(scene.call('search', {'query': 'q'}))).is_error


# --- The tools an agent is shown ---------------------------------------------


async def test_a_list_shows_the_granted_tools_with_the_arguments_a_worker_may_send(scene: ToolScene) -> None:
    scene.memory.listed = [
        listed_tool('get_task', 'id', 'project_root', required=('id', 'project_root')),
        listed_tool('update_task', 'id', 'project_root', 'title', 'status', 'client_op_id', required=('id',)),
        listed_tool('get_ticket', 'ticket_id'), listed_tool('delete_memory', 'memory_id')]

    answer = await scene.broker().answer(scene.call(None))

    assert answer == ToolAnswer(is_error=False, result={'tools': [
        listed_tool('get_task', 'id', 'project_root', required=('id', 'project_root')),
        listed_tool('update_task', 'id', 'project_root', 'title', required=('id',))]})
    assert scene.escalation.requests == []


async def test_each_server_is_asked_for_its_own_tools(scene: ToolScene) -> None:
    scene.escalation.listed = [listed_tool('escalate_info', 'task_id'), listed_tool('resolve_issue', 'id')]

    answer = await scene.broker().answer(scene.call(None, server=ESC))

    assert answer.result == {'tools': [listed_tool('escalate_info', 'task_id')]}
    assert scene.memory.requests == []


async def test_a_tool_no_worker_could_call_is_left_out_and_named(
    scene: ToolScene, caplog: pytest.LogCaptureFixture,
) -> None:
    scene.memory.listed = [
        listed_tool('get_task', 'id', 'planted', required=('planted',)), listed_tool('search', 'query')]

    answer = await scene.broker().answer(scene.call(None))

    assert answer.result == {'tools': [listed_tool('search', 'query')]}
    assert 'get_task' in caplog.text


async def test_a_list_nobody_can_answer_is_an_error(scene: ToolScene) -> None:
    scene.memory.go_down()

    assert 'fused-memory' in text_of(await scene.broker().answer(scene.call(None)))


# --- Calls an agent may not make ---------------------------------------------


@pytest.mark.parametrize(('server', 'tool', 'arguments', 'why'), [
    (FM, 'set_task_status', {'id': TASK, 'status': 'done'}, 'set_task_status is not granted'),
    (FM, 'get_ticket', {'ticket_id': 'tkt_1'}, 'get_ticket is not granted'),
    (FM, 'escalate_info', {}, 'escalate_info is not granted'),
    (ESC, 'search', {'query': 'q'}, 'search is not granted'),
    ('plan-tools', 'mark_step_done', {}, 'plan-tools is not granted'),
    ('http://127.0.0.1:1/mcp', 'search', {}, 'is not granted'),
    (FM, 'search', {'query': SECRET, 'project_id': 'reify'}, f'project_id must be {PROJECT}'),
    (FM, 'get_task', {'id': '7', 'project_root': '/srv/reify'}, f'project_root must be {ROOT}'),
    (FM, 'update_task', {'id': '7', 'title': SECRET}, f'id must be {TASK}'),
    (ESC, 'escalate_info', {'agent_role': 'steward', 'summary': SECRET}, 'agent_role must be implementer'),
    (FM, 'add_memory', {'agent_id': 'claude-interactive', 'content': SECRET}, f'agent_id must be {CALLER.agent_id}'),
    (FM, 'get_task', {'id': 'reify:12'}, 'bare task ids'),
])
async def test_what_is_not_allowed_is_refused_before_anybody_is_asked(
    scene: ToolScene, server: str, tool: str, arguments: Mapping[str, Any], why: str,
) -> None:
    answer = await scene.broker().answer(scene.call(tool, arguments, server=server))

    assert why in text_of(answer)
    assert SECRET not in text_of(answer)
    assert scene.asked == 0


async def test_a_server_the_role_has_no_tools_of_is_refused(scene: ToolScene) -> None:
    broker = scene.broker(servers=(FM,))

    for call in (scene.call(None, server=ESC), scene.call('get_escalation', {'escalation_id': 'e'}, server=ESC)):
        assert 'escalation is not granted' in text_of(await broker.answer(call))
    assert scene.asked == 0


async def _expire(scene: ToolScene) -> None:
    scene.clock.advance(scene.policy.transport.lease_secs)


async def _revoke(scene: ToolScene) -> None:
    scene.revoked.add(binding().name)


async def _fence(scene: ToolScene) -> None:
    await scene.happened(LOST)


async def _seal(scene: ToolScene) -> None:
    await scene.happened(result_sealed(scene.attempt))


async def _break_the_journal(scene: ToolScene) -> None:
    for beside in scene.journal.parent.glob(f'{scene.journal.name}-*'):
        beside.unlink()
    scene.journal.write_bytes(b'this is no journal' * 100)


@pytest.mark.parametrize('ends', [_expire, _revoke, _fence, _seal, _break_the_journal])
async def test_an_attempt_that_may_not_act_any_more_reaches_no_server(scene: ToolScene, ends: Any) -> None:
    broker = scene.broker()
    assert not (await broker.answer(scene.call('search', {'query': 'q'}))).is_error
    asked = scene.asked

    await ends(scene)

    for call in (scene.call('search', {'query': 'q'}), scene.call(None)):
        assert 'this attempt' in text_of(await broker.answer(call))
    assert scene.asked == asked


async def test_another_generation_than_the_journals_reaches_no_server(scene: ToolScene) -> None:
    later = RequestRef(request_id=scene.attempt.request_id, generation=scene.attempt.generation + 1)

    assert 'this attempt' in text_of(await scene.broker(ref=later).answer(scene.call('search', {'query': 'q'})))
    assert scene.asked == 0


# --- What is told of a call --------------------------------------------------


async def test_logs_name_the_call_and_quote_nothing_of_it(
    scene: ToolScene, caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    scene.memory.tool('search').answer = lambda arguments: tool_result({'found': 'the-answer'})
    scene.memory.tool('get_entity').cuts = 99
    broker = scene.broker()

    await broker.answer(scene.call('search', {'query': SECRET}, call_id='call-ok'))
    await broker.answer(scene.call('get_entity', {'name': SECRET}, call_id='call-lost'))
    await broker.answer(scene.call('search', {'query': SECRET, 'project_id': SECRET}, call_id='call-refused'))

    for call_id, tool in (('call-ok', 'search'), ('call-lost', 'get_entity'), ('call-refused', 'search')):
        [record] = [record for record in caplog.records if call_id in record.getMessage()]
        assert f'fused-memory/{tool}' in record.getMessage()
    assert SECRET not in caplog.text
    assert 'the-answer' not in caplog.text
