"""The controller's half of a conversation about one attempt (``plans/remote-agent-workers-prd.md`` §3, §4).

The twin of ``agent_worker.py``: it asks, waits a bounded time for each answer
and keeps the connection alive meanwhile. It journals nothing, stores nothing
and decides nothing; ``agent_transport.py`` does, between two calls.

A worker that is gone, silent or does not answer is a ``ConnectionError``, and
what became of its attempt is for a new conversation to ask. A frame that breaks
the protocol is a ``ProtocolViolation``, and an ``OwnFrameRefused`` if it is one
of this side's, which the worker then never saw.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Final, Protocol, TypeAlias, TypeVar

from pydantic import JsonValue, ValidationError

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream, PeerSilent
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_object_staging import ObjectStaging
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    Acknowledge,
    Cancel,
    Chunk,
    Collect,
    Fault,
    FaultCode,
    Frame,
    FrameBase,
    Heartbeat,
    Inspect,
    Phase,
    Prepare,
    Progress,
    ProtocolViolation,
    Ready,
    Reap,
    Received,
    Seal,
    SealedManifest,
    Side,
    Start,
    Started,
    Status,
    ToolCall,
    ToolReply,
)

__all__ = [
    'AgentChannel', 'NoAnswer', 'OwnFrameRefused', 'RunEvent', 'ToolAnswer', 'ToolService', 'WorkerHungUp',
    'conversation',
]

logger = logging.getLogger(__name__)

RunEvent: TypeAlias = Started | Heartbeat | Progress | Seal
"""What a worker reports of an attempt it was told to start."""
_F = TypeVar('_F', bound=FrameBase)


@dataclass(frozen=True)
class ToolAnswer:
    """What a tool call is answered with."""

    result: JsonValue = field(repr=False)
    is_error: bool


class ToolService(Protocol):
    """Answers the calls a running agent makes to tools its worker does not have.

    Whether the agent may make a call, and the receipt of what the call
    changed, are the service's. It can be asked again before it has answered,
    and it is cancelled when the conversation ends.
    """

    async def answer(self, call: ToolCall) -> ToolAnswer: ...


_CALL_FAILED: Final = ToolAnswer('the call failed on the workstation', is_error=True)


class WorkerHungUp(ConnectionError):
    """The worker closed the connection, or died."""


class NoAnswer(ConnectionError):
    """The worker lives, but this connection does not get what it asked for."""


class OwnFrameRefused(ProtocolViolation):
    """This side may not send what it was about to, so it did not; the worker has no part in that."""


@contextlib.asynccontextmanager
async def conversation(
    stream: FrameStream, record: AttemptRecord, *, tools: ToolService | None = None,
) -> AsyncIterator[AgentChannel]:
    """A conversation over *stream* about the attempt of *record*, whose worker hears this side live throughout.

    *tools* answers the agent's calls; without it, a call breaks the protocol.
    *stream* stays open; whoever opened it closes it.
    """
    channel = AgentChannel(stream, record, tools)
    heartbeat = asyncio.create_task(channel.keep_alive())
    try:
        yield channel
    except ProtocolViolation as violation:
        await stream.refuse(violation)
        raise
    finally:
        beside = [heartbeat, *channel.open_calls]
        for task in beside:
            task.cancel()
        await asyncio.gather(*beside, return_exceptions=True)


class AgentChannel:
    """What can be asked of the worker, one question at a time."""

    def __init__(self, stream: FrameStream, record: AttemptRecord, tools: ToolService | None) -> None:
        self._stream = stream
        self._record = record
        self._policy = stream.policy
        self._tools = tools
        self.open_calls: set[asyncio.Task[None]] = set()
        """The agent's tool calls that are being answered beside the conversation."""
        self._collecting = False
        """Whether the worker was asked for the files, which it then sends behind the manifest."""
        self._sealed: SealedManifest | None = None

    async def keep_alive(self) -> None:
        """Send a heartbeat whenever one is due. A connection that is lost, or over, is the reader's to report."""
        with contextlib.suppress(ConnectionError, ProtocolViolation):
            while self._stream.exchange.phase is not Phase.CLOSED:
                await asyncio.sleep(self._policy.heartbeat_secs)
                await self._send(Heartbeat)

    # --- Up to the start ---

    async def where_it_stands(self) -> Status:
        """How far the worker got with the attempt; ``LeaseRefused`` if another worker than the leased one says so."""
        async with self._within(self._policy.probe_secs, 'say where the attempt stands'):
            await self._send(Inspect)
            status = await self._first_status()
        self._record.require_worker(status.worker)
        return status

    async def _first_status(self) -> Status:
        """The worker's next ``Status``; the silence of one that was not heard from yet is no end, for it may be starting."""
        while True:
            try:
                return await self._until(Status)
            except PeerSilent:
                if self._stream.exchange.frames[Side.WORKER]:
                    raise

    async def prepare(self, spec: AgentAttemptSpec, inputs: AttemptInputs) -> Ready | SealedManifest:
        """Have the worker build the attempt's workspace; the manifest it sealed if it cannot run it."""
        async with self._within(self._policy.work_secs, 'prepare the attempt'):
            await self._send(Prepare, spec=spec)
            await self._send_object(inputs.manifest.content_digest(), inputs.manifest.canonical_json())
            for sha256, data in inputs.objects.items():
                await self._send_object(sha256, data)
            answer = await self._until(Ready, Seal)
        return answer.manifest if isinstance(answer, Seal) else answer

    async def _send_object(self, sha256: str, data: bytes) -> None:
        for offset in range(0, len(data), self._policy.max_chunk_bytes):
            await self._send(
                Chunk, object_sha256=sha256, offset=offset, payload=data[offset:offset + self._policy.max_chunk_bytes])

    async def start(self, credential: str) -> None:
        """Have the worker launch the attempt with *credential*; ``next`` reports what comes of it."""
        await self._send(Start, spec_digest=self._record.spec_digest, credential=credential)

    # --- The run ---

    async def next(self) -> RunEvent:
        """The worker's next report. While the attempt runs there is no bound but the lease: its own limits end it."""
        while True:
            frame = (await self._receive()).frame
            match frame:
                case Started() | Heartbeat() | Progress() | Seal():
                    return frame
                case Status(phase=phase) if phase in ONCE_SEALED:
                    raise NoAnswer(f'the attempt was {phase} on another connection before this start')

    async def tell_to_stop(self, reason: str) -> None:
        """Tell the worker to end the attempt, and wait for nothing."""
        await self._send(Cancel, reason=reason)

    async def cancel(self, reason: str) -> bool:
        """Have the worker end the attempt; False if it is not sealed within ``probe_secs``, and may still run."""
        if self._stream.exchange.phase in ONCE_SEALED:
            return True
        try:
            async with self._within(self._policy.probe_secs, 'end the attempt'):
                await self.tell_to_stop(reason)
                # A Status can be ahead of the seal that lets this connection collect.
                while self._stream.exchange.phase not in ONCE_SEALED:
                    await self._until(Status, Seal)
                return True
        except NoAnswer:
            return False

    # --- Once it is sealed ---

    async def result(self) -> SealedManifest:
        """What the worker sealed the attempt as."""
        if self._sealed is None:
            async with self._within(self._policy.work_secs, 'hand over the manifest'):
                await self._collect()
                self._sealed = (await self._until(Seal)).manifest
        return self._sealed

    async def receive_files(self, staging: ObjectStaging) -> None:
        """Have the worker send its files until *staging* misses none; one that is there already is not waited for.

        However this ends, nothing writes to *staging* any more.
        """
        async with self._within(self._policy.work_secs, 'hand over its files'):
            while await asyncio.to_thread(staging.missing):
                await self._collect()
                chunk, data = await self._next_chunk()
                await _seen_through(staging.add, chunk.object_sha256, chunk.offset, data)

    async def _collect(self) -> None:
        if not self._collecting:
            await self._send(Collect)
            self._collecting = True

    async def _next_chunk(self) -> tuple[Chunk, bytes]:
        while True:
            received = await self._receive()
            if isinstance(received.frame, Chunk):
                return received.frame, received.payload

    async def acknowledge(self, digest: str, stored_at: datetime) -> Status:
        """Tell the worker that everything the manifest *digest* names has been durable here since *stored_at*."""
        async with self._within(self._policy.work_secs, 'take the receipt'):
            await self._send(Acknowledge, manifest_digest=digest, stored_at=stored_at)
            return await self._until(Status)

    async def reap(self, digest: str) -> Status:
        """Have the worker delete its copy. It says ``REAPED`` only if it could."""
        async with self._within(self._policy.work_secs, 'delete its copy'):
            await self._send(Reap, manifest_digest=digest)
            return await self._until(Status)

    # --- The conversation itself ---

    async def _send(self, kind: type[Frame], *, payload: bytes = b'', **fields: Any) -> None:
        try:
            await self._stream.send(kind, request=self._record.ref, payload=payload, **fields)
        except ProtocolViolation as refused:
            raise OwnFrameRefused(refused.code, refused.detail) from refused

    async def _until(self, *kinds: type[_F]) -> _F:
        """The worker's next frame of one of *kinds*; what it says before that is of no use to who asks."""
        while True:
            frame = (await self._receive()).frame
            if isinstance(frame, kinds):
                return frame

    async def _receive(self) -> Received:
        """The worker's next frame that is not a tool call: those are answered beside whoever reads."""
        while (received := await self._next_frame()) is not None:
            match received.frame:
                case Fault(code=code, detail=detail):
                    raise ProtocolViolation(code, f'the worker refused: {detail}')
                case ToolCall() as call:
                    self._take_call(call)
                case _:
                    return received
        raise WorkerHungUp('the worker hung up')

    async def _next_frame(self) -> Received | None:
        try:
            return await self._stream.receive()
        except ProtocolViolation as violation:
            if violation.code is FaultCode.TRUNCATED:
                raise WorkerHungUp(f'the connection was lost: {violation.detail}') from violation
            raise

    def _take_call(self, call: ToolCall) -> None:
        if self._tools is None:
            raise ProtocolViolation(FaultCode.BAD_ORDER, f'tool call {call.call_id}, but nothing answers any here')
        if len(self.open_calls) >= self._policy.max_tool_calls:
            raise ProtocolViolation(
                FaultCode.OVERSIZE, f'tool call {call.call_id}, but {len(self.open_calls)} are open already')
        answering = asyncio.create_task(self._answer(self._tools, call))
        self.open_calls.add(answering)
        answering.add_done_callback(self.open_calls.discard)

    async def _answer(self, tools: ToolService, call: ToolCall) -> None:
        try:
            answer = await tools.answer(call)
        except Exception as failure:
            # Its text may quote the arguments.
            logger.error(
                'tool call %s to %s/%s failed: %s', call.call_id, call.server, call.tool, type(failure).__name__)
            answer = _CALL_FAILED
        for sendable in (answer, _CALL_FAILED):
            try:
                return await self._send(
                    ToolReply, call_id=call.call_id, result=sendable.result, is_error=sendable.is_error)
            except ConnectionError:
                return  # Whoever reads finds out.
            except (ProtocolViolation, ValidationError) as unsendable:
                logger.error('an answer to tool call %s cannot be sent: %s', call.call_id, unsendable)

    @contextlib.asynccontextmanager
    async def _within(self, secs: float, what: str) -> AsyncIterator[None]:
        try:
            async with asyncio.timeout(secs):
                yield
        except TimeoutError:
            raise NoAnswer(f'the worker did not {what} within {secs} seconds') from None


async def _seen_through(call: Callable[..., None], *args: object) -> None:
    """Run *call* on a worker thread; a cancellation, or several, is passed on only once *call* has ended."""
    running = asyncio.ensure_future(asyncio.to_thread(call, *args))
    try:
        await asyncio.shield(running)
    finally:
        while not running.done():
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait({running})
