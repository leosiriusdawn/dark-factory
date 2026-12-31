"""The controller's half of a conversation about one attempt (``plans/remote-agent-workers-prd.md`` §3, §4).

The twin of ``agent_worker.py``: it asks, waits a bounded time for each answer
and keeps the connection alive meanwhile. It journals nothing, stores nothing
and decides nothing; ``agent_transport.py`` does, between two calls.

A worker that is gone, silent or does not answer is a ``ConnectionError``, and
what became of its attempt is for a new conversation to ask. A frame that breaks
the protocol, on either side, is a ``ProtocolViolation``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator
from typing import Any, TypeAlias, TypeVar

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    Chunk,
    Fault,
    Frame,
    FrameBase,
    Heartbeat,
    Inspect,
    Phase,
    Prepare,
    Progress,
    ProtocolViolation,
    Ready,
    Received,
    Seal,
    SealedManifest,
    Start,
    Started,
    Status,
)

__all__ = ['AgentChannel', 'NoAnswer', 'RunEvent', 'WorkerHungUp', 'conversation']

logger = logging.getLogger(__name__)

RunEvent: TypeAlias = Started | Heartbeat | Progress | Seal
"""What a worker reports of an attempt it was told to start."""
_F = TypeVar('_F', bound=FrameBase)


class WorkerHungUp(ConnectionError):
    """The worker closed the connection, or died."""


class NoAnswer(ConnectionError):
    """The worker lives, but this connection does not get what it asked for."""


@contextlib.asynccontextmanager
async def conversation(stream: FrameStream, record: AttemptRecord) -> AsyncIterator[AgentChannel]:
    """A conversation over *stream* about the attempt of *record*, whose worker hears this side live throughout.

    *stream* stays open; whoever opened it closes it.
    """
    channel = AgentChannel(stream, record)
    heartbeat = asyncio.create_task(channel.keep_alive())
    try:
        yield channel
    except ProtocolViolation as violation:
        await stream.refuse(violation)
        raise
    finally:
        heartbeat.cancel()
        await asyncio.gather(heartbeat, return_exceptions=True)


class AgentChannel:
    """What can be asked of the worker, one question at a time."""

    def __init__(self, stream: FrameStream, record: AttemptRecord) -> None:
        self._stream = stream
        self._record = record
        self._policy = stream.policy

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
            status = await self._until(Status)
        self._record.require_worker(status.worker)
        return status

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

    # --- The conversation itself ---

    async def _send(self, kind: type[Frame], *, payload: bytes = b'', **fields: Any) -> None:
        await self._stream.send(kind, request=self._record.ref, payload=payload, **fields)

    async def _until(self, *kinds: type[_F]) -> _F:
        """The worker's next frame of one of *kinds*; what it says before that is of no use to who asks."""
        while True:
            frame = (await self._receive()).frame
            if isinstance(frame, kinds):
                return frame

    async def _receive(self) -> Received:
        received = await self._stream.receive()
        if received is None:
            raise WorkerHungUp('the worker hung up')
        if isinstance(received.frame, Fault):
            raise ProtocolViolation(received.frame.code, f'the worker refused: {received.frame.detail}')
        return received

    @contextlib.asynccontextmanager
    async def _within(self, secs: float, what: str) -> AsyncIterator[None]:
        try:
            async with asyncio.timeout(secs):
                yield
        except TimeoutError:
            raise NoAnswer(f'the worker did not {what} within {secs} seconds') from None
