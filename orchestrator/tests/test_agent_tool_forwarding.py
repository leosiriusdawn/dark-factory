"""An agent's calls on their way from its worker to the controller (``plans/remote-agent-workers-prd.md`` §6)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from _agent_attempt_fakes import NOW, WORKER
from _agent_worker_peer import Controller, Peer, connected_streams, review_spec

from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_protocol import (
    Heartbeat,
    Prepare,
    Ready,
    Start,
    Started,
    ToolCall,
    ToolMethod,
    ToolReply,
    TransportPolicy,
)
from orchestrator.agent_tool_forwarding import ToolForwarder
from orchestrator.agent_tool_link import LinkedAnswer, LinkedCall, ask

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


def _call(call_id: str = 'call-1', **arguments: Any) -> LinkedCall:
    return LinkedCall(
        call_id=call_id, server='fused-memory', method=ToolMethod.CALL, tool='search', arguments=arguments)


@dataclass
class _Scene:
    """A forwarder whose controller the test plays; replies reach it as the worker's reader would hand them over."""

    forwarder: ToolForwarder
    controller: Controller
    worker: Peer

    def forward(self, *call_ids: str) -> list[asyncio.Task[LinkedAnswer]]:
        return [asyncio.create_task(self.forwarder.forward(_call(call_id))) for call_id in call_ids]

    async def asked(self) -> ToolCall:
        """The next call that reaches the controller."""
        return await self.controller.until(ToolCall)

    async def reply(self, call_id: str, result: Any = None, *, is_error: bool = False) -> None:
        await self.controller.send(ToolReply, call_id=call_id, result=result, is_error=is_error)
        self.forwarder.take(await self.worker.until(ToolReply))


async def _run(controller: Controller, worker: Peer, spec: AgentAttemptSpec) -> None:
    """Bring the conversation to where the agent runs."""
    await controller.prepare()
    await worker.until(Prepare)
    await worker.send(
        Ready, worker=WORKER, spec_digest=spec.content_digest(),
        input_digest=spec.pins.input_digest if spec.pins else '')
    await controller.until(Ready)
    await controller.start('a-credential')
    await worker.until(Start)
    await worker.send(Started, started_at=NOW)
    await controller.until(Started)


@contextlib.asynccontextmanager
async def _scene(*, running: bool = True, **policy: Any) -> AsyncIterator[_Scene]:
    spec = review_spec()
    async with connected_streams(TransportPolicy(**policy)) as (ours, theirs):
        controller, worker = Controller(ours, spec), Peer(theirs, spec)
        if running:
            await _run(controller, worker, spec)
        else:
            await controller.prepare()
            await worker.until(Prepare)
        yield _Scene(ToolForwarder(theirs), controller, worker)


async def test_a_call_goes_out_as_it_came_and_gets_its_reply() -> None:
    async with _scene() as scene:
        forwarding = asyncio.create_task(scene.forwarder.forward(_call(query='q')))
        sent = await scene.asked()
        await scene.reply('call-1', {'found': 1})

        assert (sent.call_id, sent.server, sent.method, sent.tool, sent.arguments) == (
            'call-1', 'fused-memory', ToolMethod.CALL, 'search', {'query': 'q'})
        assert await forwarding == LinkedAnswer(result={'found': 1}, is_error=False)


async def test_replies_may_come_in_any_order() -> None:
    async with _scene() as scene:
        first, second = scene.forward('first', 'second')
        await scene.asked()
        await scene.asked()
        await scene.reply('second', 2, is_error=True)
        await scene.reply('first', 1)

        assert await first == LinkedAnswer(result=1, is_error=False)
        assert await second == LinkedAnswer(result=2, is_error=True)


async def test_no_more_calls_are_open_than_the_controller_takes() -> None:
    async with _scene(max_tool_calls=2) as scene:
        first, second, third = scene.forward('first', 'second', 'third')
        sent = [(await scene.asked()).call_id for _ in range(2)]
        # Frames arrive in the order they were sent, so a third call sent without a slot comes before this one.
        await scene.worker.send(Heartbeat)
        await scene.controller.until(Heartbeat)
        assert scene.controller.kinds().count('tool_call') == 2

        await scene.reply('first')
        sent.append((await scene.asked()).call_id)
        await scene.reply('second')
        await scene.reply('third')

        assert sent == ['first', 'second', 'third']
        assert not any(answer.is_error for answer in await asyncio.gather(first, second, third))


async def test_a_call_that_waits_cannot_be_made_again() -> None:
    async with _scene() as scene:
        [first] = scene.forward('call-1')
        await scene.asked()
        again = await scene.forwarder.forward(_call('call-1'))
        await scene.reply('call-1', 1)

        assert again.is_error
        assert 'call-1' in str(again.result)
        assert await first == LinkedAnswer(result=1, is_error=False)


async def test_a_reply_nobody_waits_for_is_ignored() -> None:
    async with _scene() as scene:
        await scene.reply('never-made')
        [call] = scene.forward('call-1')
        await scene.asked()
        await scene.reply('call-1', 1)

        assert (await call).result == 1


async def test_hanging_up_answers_every_call_with_what_is_known_of_it() -> None:
    async with _scene(max_tool_calls=1) as scene:
        [sent] = scene.forward('sent')
        await scene.asked()
        [queued] = scene.forward('queued')
        await asyncio.sleep(0)

        scene.forwarder.hang_up('the controller is gone')
        answers = {'sent': await sent, 'queued': await queued, 'later': await scene.forwarder.forward(_call('later'))}

    assert all(answer.is_error and 'the controller is gone' in str(answer.result) for answer in answers.values())
    assert {name: 'unknown' in str(answer.result) for name, answer in answers.items()} == {
        'sent': True, 'queued': False, 'later': False}
    assert all('nothing was sent' in str(answers[name].result) for name in ('queued', 'later'))


async def test_a_call_over_a_lost_connection_ends_with_an_error() -> None:
    async with _scene() as scene:
        await scene.worker.stream.close()

        answer = await scene.forwarder.forward(_call())

    assert answer.is_error


@pytest.mark.parametrize(('scene', 'arguments'), [
    ({'running': False}, {}), ({'max_control_bytes': 100_000}, {'text': 'x' * 100_000}),
], ids=['the agent does not run', 'too large'])
async def test_a_call_this_side_may_not_send_is_not_sent(scene: dict[str, Any], arguments: dict[str, str]) -> None:
    async with _scene(**scene) as opened:
        answer = await opened.forwarder.forward(_call(**arguments))

    assert answer.is_error
    assert 'nothing was sent' in str(answer.result)


@pytest.mark.timing(reason='the time a reply may take is the behaviour under test')
async def test_a_reply_that_never_comes_is_not_waited_for_for_ever() -> None:
    async with _scene(work_secs=0.2) as scene:
        [call] = scene.forward('call-1')
        await scene.asked()

        answer = await call

    assert answer.is_error
    assert 'unknown' in str(answer.result)


async def test_it_serves_the_link_of_an_attempt(tmp_path: Path) -> None:
    async with _scene() as scene, scene.forwarder.serving(tmp_path):
        asking = asyncio.create_task(ask(tmp_path, _call('linked')))
        await scene.asked()
        await scene.reply('linked', 1)

        assert await asking == LinkedAnswer(result=1, is_error=False)
