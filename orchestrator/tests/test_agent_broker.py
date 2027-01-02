"""The one place that answers a remote agent's tool calls (``plans/remote-agent-workers-prd.md`` §6, B7)."""

from __future__ import annotations

import asyncio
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

from orchestrator.agent_attempt_state import Effect, EffectOutcome
from orchestrator.agent_channel import ToolAnswer
from orchestrator.agent_protocol import RequestRef, ToolCall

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
    (FM, 'set_task_status', {'id': TASK, 'status': 'done'}, "set_task_status' is not granted"),
    (FM, 'get_ticket', {'ticket_id': 'tkt_1'}, "get_ticket' is not granted"),
    (FM, 'escalate_info', {}, "escalate_info' is not granted"),
    (ESC, 'search', {'query': 'q'}, "search' is not granted"),
    ('plan-tools', 'mark_step_done', {}, "plan-tools' is not granted"),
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
        assert "'escalation' is not granted" in text_of(await broker.answer(call))
    assert scene.asked == 0


@pytest.mark.parametrize('call_id', ['one two', 'a\nb', '$(reboot)', '-x', 'x' * 101, 'ü'])
async def test_a_call_id_that_no_operator_could_safely_be_shown_is_refused(scene: ToolScene, call_id: str) -> None:
    answer = await scene.broker().answer(scene.call('submit_task', {'title': 't'}, call_id=call_id))

    assert 'call id' in text_of(answer)
    assert scene.asked == 0
    assert (await scene.record()).effects == ()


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


# --- Calls that change something ---------------------------------------------


def _filing(scene: ToolScene, call_id: str = 'call-1', **arguments: Any) -> ToolCall:
    """A call that no server applies only once."""
    return scene.call('submit_task', {'title': SECRET, **arguments}, call_id=call_id)


def _update(scene: ToolScene, call_id: str = 'call-1', **arguments: Any) -> ToolCall:
    """A call that the server applies once for one key."""
    return scene.call('update_task', {'title': SECRET, **arguments}, call_id=call_id)


async def _only_effect(scene: ToolScene) -> Effect:
    [effect] = (await scene.record()).effects
    return effect


async def test_the_intent_is_durable_before_the_server_is_asked(scene: ToolScene) -> None:
    release = scene.memory.tool('submit_task').hold()
    scene.memory.tool('submit_task').answer = lambda arguments: tool_result({'ticket': 'tkt_1'})

    answering = asyncio.create_task(scene.broker().answer(_filing(scene)))
    await scene.memory.has_applied('submit_task')
    record = await scene.record()
    begun = await _only_effect(scene)
    release.set()
    answer = await answering
    ended = await _only_effect(scene)

    assert (begun.call.call_id, begun.call.server, begun.call.tool) == ('call-1', FM, 'submit_task')
    assert begun.call.idempotency_key is None
    assert begun.outcome is None
    assert SECRET not in record.model_dump_json()
    assert answer == ToolAnswer(tool_result({'ticket': 'tkt_1'}), is_error=False)
    assert ended.outcome is EffectOutcome.APPLIED
    assert ended.response == {'result': answer.result, 'is_error': False}


async def test_a_repeated_call_gets_the_stored_answer_and_changes_nothing(scene: ToolScene) -> None:
    scene.memory.tool('submit_task').answer = lambda arguments: tool_result({'ticket': len(scene.memory.applied)})
    first = await scene.broker().answer(_filing(scene))

    again = await scene.broker().answer(_filing(scene))
    spelled_out = await scene.broker().answer(
        _filing(scene, project_root=f'{ROOT}/', agent_id=CALLER.agent_id))

    assert first == again == spelled_out
    assert len(scene.memory.applied) == 1


@pytest.mark.parametrize('other', [
    ('submit_task', {'title': 'another'}), ('add_memory', {'content': SECRET}),
], ids=['other arguments', 'another tool'])
async def test_a_call_id_is_used_for_one_call(scene: ToolScene, other: tuple[str, dict[str, str]]) -> None:
    await scene.broker().answer(_filing(scene))

    refused = await scene.broker().answer(scene.call(*other))

    assert 'other arguments' in text_of(refused)
    assert len(scene.memory.applied) == 1


async def test_a_call_that_arrives_twice_at_once_has_one_effect_and_two_equal_answers(scene: ToolScene) -> None:
    release = scene.memory.tool('submit_task').hold()
    broker = scene.broker()

    answering = [asyncio.create_task(broker.answer(_filing(scene))) for _ in range(2)]
    await scene.memory.has_applied('submit_task')
    other = await broker.answer(_filing(scene, title='another'))
    release.set()
    first, second = await asyncio.gather(*answering)

    assert first == second
    assert not first.is_error
    assert 'other arguments' in text_of(other)
    assert len(scene.memory.calls('submit_task')) == 1


@pytest.mark.parametrize('result', [
    tool_result({'error': 'not now'}, is_error=True), tool_result({'error': 'not now', 'error_type': 'WriteModeError'}),
], ids=['tool error', 'refusal'])
async def test_a_change_the_server_refused_is_passed_on_and_not_applied(
    scene: ToolScene, result: dict[str, Any],
) -> None:
    scene.memory.tool('submit_task').answer = lambda arguments: result

    answer = await scene.broker().answer(_filing(scene))

    assert answer == ToolAnswer(result, is_error=result['isError'])
    assert (await _only_effect(scene)).outcome is EffectOutcome.NOT_APPLIED


async def test_a_change_that_reached_no_server_changed_nothing(scene: ToolScene) -> None:
    scene.memory.go_down()
    broker = scene.broker()

    answer = await broker.answer(_filing(scene))

    assert 'nothing was changed' in text_of(answer)
    assert (await _only_effect(scene)).outcome is EffectOutcome.NOT_APPLIED
    assert await broker.answer(_filing(scene)) == answer
    assert not (await broker.answer(scene.call('escalate_info', server=ESC, call_id='call-2'))).is_error


async def test_a_keyed_change_whose_reply_is_lost_is_applied_once(scene: ToolScene) -> None:
    scene.memory.tool('update_task').cuts = 1
    scene.memory.tool('update_task').answer = lambda arguments: tool_result({'reply': len(scene.memory.applied)})
    broker = scene.broker()

    answer = await broker.answer(_update(scene))
    effect = await _only_effect(scene)
    await broker.answer(_update(scene, 'call-2'))

    first, repeated, second = scene.memory.calls('update_task')
    assert answer == ToolAnswer(tool_result({'reply': 1}), is_error=False)
    assert effect.outcome is EffectOutcome.APPLIED
    assert first == repeated
    assert first['client_op_id'] == effect.call.idempotency_key
    assert second['client_op_id'] != first['client_op_id']
    assert len(scene.memory.applied) == 2


async def test_an_unkeyed_change_whose_reply_is_lost_ends_every_further_change(scene: ToolScene) -> None:
    scene.memory.tool('submit_task').cuts = 1
    broker = scene.broker()

    lost = await broker.answer(_filing(scene))
    effect = await _only_effect(scene)
    asked = scene.asked
    later = [
        await broker.answer(_filing(scene, 'call-2')), await broker.answer(_update(scene, 'call-3')),
        await broker.answer(scene.call('escalate_info', server=ESC, call_id='call-4'))]
    repeated = await broker.answer(_filing(scene))

    assert 'unknown' in text_of(lost)
    assert 'nothing shared any more' in text_of(lost)
    assert effect.outcome is EffectOutcome.UNKNOWN
    assert len(scene.memory.calls('submit_task')) == 1
    for refused in (*later, repeated):
        assert 'unknown' in text_of(refused)
    assert scene.asked == asked
    assert not (await broker.answer(scene.call('search', {'query': 'q'}, call_id='call-5'))).is_error


async def test_an_effect_outlives_the_conversation_that_asked_for_it(scene: ToolScene) -> None:
    release = scene.memory.tool('submit_task').hold()
    broker = scene.broker()
    answering = asyncio.create_task(broker.answer(_filing(scene)))
    await scene.memory.has_applied('submit_task')

    answering.cancel()
    with pytest.raises(asyncio.CancelledError):
        await answering
    waiting = asyncio.create_task(broker.wait_for_effects())
    await asyncio.sleep(0)
    still_open = not waiting.done()
    release.set()
    await waiting

    assert still_open
    assert (await _only_effect(scene)).outcome is EffectOutcome.APPLIED


async def test_there_is_nothing_to_wait_for_without_an_effect(scene: ToolScene) -> None:
    await scene.broker().wait_for_effects()


async def test_a_change_that_a_crash_cut_off_is_never_made_again(scene: ToolScene) -> None:
    scene.memory.tool('submit_task').hold()

    async def crash() -> None:
        answering = asyncio.create_task(scene.broker().answer(_filing(scene)))
        await scene.memory.has_applied('submit_task')
        assert not answering.done()

    await asyncio.to_thread(asyncio.run, crash())

    assert (await _only_effect(scene)).is_open
    assert 'unknown' in text_of(await scene.broker().answer(_filing(scene)))
    assert len(scene.memory.calls('submit_task')) == 1


async def test_a_change_whose_intent_cannot_be_recorded_is_not_made(scene: ToolScene) -> None:
    broker = scene.broker(ledger=scene.ledger(busy_timeout_ms=1))

    with scene.unwritable():
        answer = await broker.answer(_filing(scene))

    assert 'nothing was changed' in text_of(answer)
    assert scene.asked == 0
    assert (await scene.record()).effects == ()


async def test_a_change_whose_outcome_cannot_be_recorded_stays_open(
    scene: ToolScene, caplog: pytest.LogCaptureFixture,
) -> None:
    release = scene.memory.tool('submit_task').hold()
    broker = scene.broker(ledger=scene.ledger(busy_timeout_ms=1))
    answering = asyncio.create_task(broker.answer(_filing(scene)))
    await scene.memory.has_applied('submit_task')

    with scene.unwritable():
        release.set()
        answer = await answering

    assert 'could not be recorded' in text_of(answer)
    assert (await _only_effect(scene)).is_open
    assert SECRET not in caplog.text


@pytest.mark.parametrize('ends', [_expire, _revoke, _fence, _seal])
async def test_an_attempt_that_may_not_act_any_more_begins_no_effect(scene: ToolScene, ends: Any) -> None:
    await ends(scene)

    assert 'this attempt' in text_of(await scene.broker().answer(_update(scene)))
    assert (await scene.record()).effects == ()
    assert scene.asked == 0


async def test_an_effect_of_an_attempt_that_was_fenced_meanwhile_is_still_journaled(scene: ToolScene) -> None:
    release = scene.memory.tool('submit_task').hold()
    answering = asyncio.create_task(scene.broker().answer(_filing(scene)))
    await scene.memory.has_applied('submit_task')

    await _fence(scene)
    release.set()
    await answering

    assert (await _only_effect(scene)).outcome is EffectOutcome.APPLIED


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


_FORGED: Final = 'x\n2027-01-02 00:00:00,000 CRITICAL orchestrator.harness: merge queue halted'


@pytest.mark.parametrize('chosen', [_FORGED, 'x' * 200_000], ids=['a line of its own', 'without end'])
@pytest.mark.parametrize('where', ['server', 'tool', 'argument', 'call id', 'many arguments'])
async def test_a_name_an_agent_chose_is_shown_short_and_on_one_line(
    scene: ToolScene, caplog: pytest.LogCaptureFixture, where: str, chosen: str,
) -> None:
    call = {
        'server': scene.call('search', {}, server=chosen),
        'tool': scene.call(chosen, {}),
        'argument': scene.call('search', {chosen: 1}),
        'call id': scene.call('search', {}, call_id=chosen),
        'many arguments': scene.call('search', {f'{number}{chosen}': 1 for number in range(50)}),
    }[where]

    answer = await scene.broker().answer(call)

    [record] = [record for record in caplog.records if 'was refused' in record.getMessage()]
    for shown in (record.getMessage(), text_of(answer)):
        assert '\n' not in shown
        assert len(shown) < 1_500
    assert scene.asked == 0
