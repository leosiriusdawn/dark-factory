"""One call to a central server, and what is known of it when the answer is lost (remote-agent-workers-prd.md §6)."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterator, Mapping
from typing import Any, Final

import pytest
from _central_server_fake import CentralServerFake, listed_tool, tool_result

from orchestrator.agent_tool_policies import Caller, Consequence
from orchestrator.agent_tool_upstream import Answered, AnswerLost, CentralServer, NeverDelivered

pytestmark = [pytest.mark.asyncio, pytest.mark.medium, pytest.mark.real_mcp_session]

CALLER: Final = Caller(project_id='dark_factory', project_root='/srv/dark-factory', task_id='42', role='implementer')
ARGUMENT, HEADER, ANSWER = 'the-argument-text', 'the-header-value', 'the-answer-text'
NO_WAIT: Final = (0.0, 0.0, 0.0)
READ, KEYED, ONCE = Consequence.NONE, Consequence.KEYED, Consequence.ONCE

Call = Callable[..., Awaitable[Answered]]


@pytest.fixture
def central() -> Iterator[CentralServerFake]:
    with CentralServerFake() as server:
        yield server


@pytest.fixture
def server(central: CentralServerFake) -> CentralServer:
    return CentralServer.from_entry(central.entry(**{'X-Identity': HEADER}), caller=CALLER, retry_backoffs=NO_WAIT)


@pytest.fixture
def call(server: CentralServer) -> Call:
    """Call *tool* with a text of the agent's."""
    async def call(tool: str, consequence: Consequence, *, within_secs: float = 30.0, **arguments: Any) -> Answered:
        return await server.call(
            tool, {'text': ARGUMENT, **arguments}, consequence=consequence, within_secs=within_secs)

    return call


# --- Who asks, and where -----------------------------------------------------


async def test_every_request_carries_the_entrys_headers_and_names_the_caller(
    central: CentralServerFake, call: Call,
) -> None:
    await call('search', READ)

    assert [request.method for request in central.requests] == [
        'initialize', 'notifications/initialized', 'tools/call']
    assert {request.headers['x-identity'] for request in central.requests} == {HEADER}
    assert central.requests[0].body['params']['clientInfo']['name'] == CALLER.agent_id


async def test_a_server_that_was_restarted_between_two_calls_is_greeted_again(
    central: CentralServerFake, call: Call,
) -> None:
    await call('search', READ)
    await call('search', READ)

    assert [request.method for request in central.requests].count('initialize') == 2


async def test_an_entry_without_headers_will_do(central: CentralServerFake) -> None:
    server = CentralServer.from_entry(central.entry(), caller=CALLER)

    assert (await server.call('search', {}, consequence=READ, within_secs=30.0)).failure is None


async def test_its_tools_are_listed_as_it_serves_them(central: CentralServerFake, server: CentralServer) -> None:
    central.listed = [listed_tool('search', 'query', required=('query',)), listed_tool('get_task', 'id')]

    assert await server.list_tools(within_secs=30.0) == central.listed


# --- Answers -----------------------------------------------------------------


@pytest.mark.parametrize('consequence', list(Consequence))
async def test_a_result_comes_back_untouched(
    central: CentralServerFake, call: Call, consequence: Consequence,
) -> None:
    result = tool_result({'found': ANSWER}, _meta={'kept': 1})
    central.tool('any').answer = lambda arguments: result

    assert await call('any', consequence) == Answered(result=result, failure=None)


@pytest.mark.parametrize('consequence', list(Consequence))
async def test_a_tool_error_is_an_answer_that_says_what_failed(
    central: CentralServerFake, call: Call, consequence: Consequence,
) -> None:
    result = {'content': [{'type': 'text', 'text': 'no such task'}], 'isError': True}
    central.tool('any').answer = lambda arguments: result

    answered = await call('any', consequence)

    assert answered.result == result
    assert answered.failure == 'no such task'


@pytest.mark.parametrize('consequence', list(Consequence))
async def test_a_json_rpc_error_is_told_as_a_tool_error(
    central: CentralServerFake, call: Call, consequence: Consequence,
) -> None:
    central.tool('any').rpc_error = 'unknown tool'

    answered = await call('any', consequence)

    assert answered.failure == 'unknown tool'
    assert answered.result == {'content': [{'type': 'text', 'text': 'unknown tool'}], 'isError': True}


@pytest.mark.parametrize('payload', [
    {'error': 'not now', 'error_type': 'WriteModeError'}, {'success': False, 'message': 'not now'},
], ids=['refusal', 'no success'])
async def test_a_refused_change_says_why(central: CentralServerFake, call: Call, payload: Mapping[str, Any]) -> None:
    result = tool_result(payload)
    central.tool('any').answer = lambda arguments: result

    answered = await call('any', ONCE)

    assert answered.result == result
    assert 'not now' in str(answered.failure)


async def test_what_a_read_found_is_not_judged(central: CentralServerFake, call: Call) -> None:
    central.tool('any').answer = lambda arguments: tool_result({'error': 'not found'})

    assert (await call('any', READ)).failure is None


# --- No answer ---------------------------------------------------------------


async def test_a_server_that_is_down_got_nothing(central: CentralServerFake, call: Call) -> None:
    central.go_down()

    with pytest.raises(NeverDelivered):
        await call('submit_task', ONCE)


async def test_a_server_that_refuses_the_handshake_got_nothing(central: CentralServerFake, call: Call) -> None:
    central.handshake_status = 500

    with pytest.raises(NeverDelivered):
        await call('submit_task', ONCE)

    assert central.calls() == []


async def test_a_rejected_request_did_nothing(central: CentralServerFake, call: Call) -> None:
    central.tool('submit_task').http_status = 406

    with pytest.raises(NeverDelivered):
        await call('submit_task', ONCE)

    assert len(central.calls('submit_task')) == 1


def _cut(central: CentralServerFake) -> None:
    central.tool('submit_task').cuts = 1


def _fail(central: CentralServerFake) -> None:
    central.tool('submit_task').http_status = 500


def _be_unavailable(central: CentralServerFake) -> None:
    central.tool('submit_task').unavailable = 1


def _garble(central: CentralServerFake) -> None:
    central.tool('submit_task').garbles = True


@pytest.mark.parametrize('mishap', [_cut, _fail, _be_unavailable, _garble])
async def test_a_change_whose_answer_is_lost_is_posted_once(
    central: CentralServerFake, call: Call, mishap: Callable[[CentralServerFake], None],
) -> None:
    mishap(central)

    with pytest.raises(AnswerLost):
        await call('submit_task', ONCE)

    assert len(central.calls('submit_task')) == 1


@pytest.mark.parametrize('consequence', list(Consequence))
async def test_an_answer_that_takes_too_long_is_lost(
    central: CentralServerFake, call: Call, consequence: Consequence, monkeypatch: pytest.MonkeyPatch,
) -> None:
    central.tool('any').hold()
    loop = asyncio.get_running_loop()
    begun, clock = loop.time(), loop.time
    waiting = asyncio.ensure_future(call('any', consequence, within_secs=1000.0))
    await central.has_applied('any')

    skipped = begun + 1000.0 - clock()
    monkeypatch.setattr(loop, 'time', lambda: clock() + skipped)

    with pytest.raises(AnswerLost):
        await waiting


# --- Calls that may be repeated ----------------------------------------------


async def test_a_keyed_change_whose_reply_was_cut_is_repeated_and_applied_once(
    central: CentralServerFake, call: Call,
) -> None:
    update = central.tool('update_task')
    update.cuts = 2
    update.answer = lambda arguments: tool_result({'reply': len(central.applied)})

    answered = await call('update_task', KEYED, client_op_id='the-key')

    assert answered.result['structuredContent'] == {'reply': 1}
    assert central.calls('update_task') == [{'text': ARGUMENT, 'client_op_id': 'the-key'}] * 3
    assert len(central.applied) == 1


async def test_a_keyed_change_that_may_have_landed_before_the_server_went_down_is_lost(
    central: CentralServerFake, call: Call,
) -> None:
    update = central.tool('update_task')
    update.cuts, update.dies = 1, True

    with pytest.raises(AnswerLost):
        await call('update_task', KEYED, client_op_id='the-key')

    assert len(central.applied) == 1


async def test_a_read_rides_out_a_short_outage(central: CentralServerFake, call: Call) -> None:
    central.tool('search').unavailable = 2

    assert (await call('search', READ)).failure is None


async def test_a_read_gives_up_in_the_end(central: CentralServerFake, call: Call) -> None:
    central.go_down()

    with pytest.raises(NeverDelivered):
        await call('search', READ)


# --- What is told of it ------------------------------------------------------


@pytest.mark.parametrize('mishap', [_cut, _fail, _garble])
async def test_no_failure_quotes_the_call_or_its_headers(
    central: CentralServerFake, call: Call, mishap: Callable[[CentralServerFake], None],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    mishap(central)

    with pytest.raises(AnswerLost) as lost:
        await call('submit_task', ONCE)

    assert _quoted(str(lost.value)) == _quoted(repr(lost.value.__cause__)) == _quoted(caplog.text) == []


@pytest.mark.parametrize('result', [
    tool_result({'found': ANSWER}), tool_result({'error': ANSWER}),
    {'content': [{'type': 'text', 'text': ANSWER}], 'isError': True}, {'content': [{'type': 'text', 'text': ANSWER}]},
    {'content': []},
], ids=['success', 'refusal', 'tool error', 'plain text', 'nothing'])
async def test_no_log_quotes_an_answer(
    central: CentralServerFake, call: Call, result: dict[str, Any], caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    central.tool('submit_task').answer = lambda arguments: result

    answered = await call('submit_task', ONCE)

    assert _quoted(caplog.text) == _quoted(repr(answered)) == []


def _quoted(text: str) -> list[str]:
    return [secret for secret in (ARGUMENT, HEADER, ANSWER) if secret in text]
