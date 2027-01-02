"""An agent's tool calls while they wait for the controller's answer.

The worker reaches no central server. It sends each call over the connection
its controller opened, and hands the reply back to whoever asked. It knows no
role and no policy: the controller alone decides what is allowed.

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import asyncio
import contextlib
from pathlib import Path

from pydantic import ValidationError

from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_protocol import ProtocolViolation, ToolCall, ToolReply
from orchestrator.agent_tool_link import LinkedAnswer, LinkedCall, tool_link

__all__ = ['ToolForwarder']


class ToolForwarder:
    """The tool calls over one connection. Every one of them ends with an answer, whatever becomes of the connection."""

    def __init__(self, stream: FrameStream) -> None:
        self._stream = stream
        self._room = asyncio.Semaphore(stream.policy.max_tool_calls)
        """Its slots are held from the send until the reply, because the controller ends a conversation with more."""
        self._replies: dict[str, asyncio.Future[LinkedAnswer]] = {}
        """The calls that hold a slot, by call id."""
        self._queued: set[str] = set()
        self._over: str | None = None
        """Why no further call can be sent."""

    def serving(self, directory: Path) -> contextlib.AbstractAsyncContextManager[None]:
        """The link in *directory*, through which an attempt's tool servers reach ``forward``."""
        return tool_link(directory, self.forward, max_bytes=self._stream.policy.max_control_bytes)

    async def forward(self, call: LinkedCall) -> LinkedAnswer:
        """The controller's answer to *call*, or an error that says what is known of it."""
        if call.call_id in self._queued or call.call_id in self._replies:
            return _error(f'call {call.call_id} is waiting for its answer already')
        self._queued.add(call.call_id)
        try:
            await self._room.acquire()
        finally:
            self._queued.discard(call.call_id)
        if self._over is not None:
            self._room.release()
            return _error(f'nothing was sent: {self._over}')
        reply = self._replies[call.call_id] = asyncio.get_running_loop().create_future()
        try:
            await self._stream.send(
                ToolCall, call_id=call.call_id, server=call.server, method=call.method, tool=call.tool,
                arguments=call.arguments)
        except (ProtocolViolation, ValidationError) as refused:
            self._end(call.call_id, _error(f'nothing was sent: {_reason(refused)}'))
        except ConnectionError as lost:
            self._end(call.call_id, _unknown(str(lost)))
        policy = self._stream.policy
        ended, _ = await asyncio.wait([reply], timeout=policy.work_secs)
        return reply.result() if ended else _unknown(f'no reply came within {policy.work_secs} seconds')

    def take(self, reply: ToolReply) -> None:
        """Hand *reply* to the call it answers, if that is still known."""
        self._end(reply.call_id, LinkedAnswer(result=reply.result, is_error=reply.is_error))

    def hang_up(self, reason: str) -> None:
        """No reply comes any more: end every call that waits, and refuse every later one."""
        self._over = self._over or reason
        for call_id in tuple(self._replies):
            self._end(call_id, _unknown(reason))

    def _end(self, call_id: str, answer: LinkedAnswer) -> None:
        reply = self._replies.pop(call_id, None)
        if reply is None:
            return
        self._room.release()
        if not reply.done():
            reply.set_result(answer)


def _reason(refused: ProtocolViolation | ValidationError) -> str:
    return refused.detail if isinstance(refused, ProtocolViolation) else 'it is no call'


def _unknown(reason: str) -> LinkedAnswer:
    return _error(f'the answer was lost, so what the call did is unknown: {reason}')


def _error(text: str) -> LinkedAnswer:
    return LinkedAnswer(result=text, is_error=True)
