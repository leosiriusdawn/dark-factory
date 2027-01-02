"""One peer's end of a connection about one attempt: frames in, frames out, in the order both may rely on.

``FrameStream`` joins the sans-IO protocol (``agent_protocol.py``) to a pair of
asyncio streams. Every frame, sent or received, passes the one ``Exchange`` it
holds, so an illegal frame is refused where it is made and never reaches the
peer. It knows neither side's purpose, and it never logs a frame or a payload:
one of them is a credential.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from orchestrator.agent_protocol import (
    Chunk,
    Exchange,
    Fault,
    Frame,
    FrameDecoder,
    Phase,
    ProtocolViolation,
    Received,
    RequestRef,
    Side,
    TransportPolicy,
    encode_frame,
)

__all__ = ['FrameStream', 'PeerSilent', 'close_writer', 'open_pipes']

_READ_BYTES = 2**16


class PeerSilent(ConnectionError):
    """The peer is still connected, but for a whole lease it sent nothing, or took nothing of what it was sent."""


class FrameStream:
    """The only writer of its direction, and the only reader of the other.

    Senders wait their turn on one lock, and each waits for its own frame to
    drain, so what is buffered is bounded by the number of senders.
    """

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, side: Side, policy: TransportPolicy,
        read_transport: asyncio.BaseTransport | None = None,
    ) -> None:
        """*read_transport* is the reader's own transport, when it does not share the writer's."""
        self._reader = reader
        self._writer = writer
        self._read_transport = read_transport
        self._side = side
        self._peer = Side.WORKER if side is Side.CONTROLLER else Side.CONTROLLER
        self.policy = policy
        self._decoder = FrameDecoder(policy)
        self._arrived: Iterator[Received] = iter(())
        self._exchange = Exchange()
        self._turn = asyncio.Lock()

    @property
    def exchange(self) -> Exchange:
        return self._exchange

    async def receive(self) -> Received | None:
        """The peer's next frame, or None once it closed the connection between two frames.

        Raises ``ProtocolViolation`` for a frame or an end this side refuses,
        and ``PeerSilent`` when no byte arrives for ``lease_secs``.
        """
        while (received := next(self._arrived, None)) is None:
            data = await self._read()
            if not data:
                self._decoder.finish()
                return None
            self._arrived = self._decoder.feed(data)
        self._exchange = self._exchange.after(received.frame, sender=self._peer)
        return received

    async def _read(self) -> bytes:
        try:
            return await asyncio.wait_for(self._reader.read(_READ_BYTES), self.policy.lease_secs)
        except TimeoutError:
            raise PeerSilent(f'no byte from the {self._peer} for {self.policy.lease_secs} seconds') from None

    async def send(
        self, kind: type[Frame], *, request: RequestRef | None = None, payload: bytes = b'', **fields: Any,
    ) -> None:
        """Send one *kind* frame about *request*, by default the attempt this conversation is about.

        A ``ProtocolViolation`` means nothing was sent and the conversation is
        as it was. A ``ConnectionError`` means the peer is gone or silent.
        """
        async with self._turn:
            about = request or self._exchange.request
            if about is None:
                raise ValueError(f'a {kind.__name__} needs a request: no frame has named one yet')
            frame = kind(request=about, sequence=self._exchange.frames[self._side] + 1, **fields)
            after = self._exchange.after(frame, sender=self._side)
            encoded = encode_frame(frame, self.policy, payload)
            self._writer.write(encoded)
            self._exchange = after
            await self._drained()

    async def _drained(self) -> None:
        transport = self._writer.transport
        while True:
            untaken = transport.get_write_buffer_size()
            try:
                return await asyncio.wait_for(self._writer.drain(), self.policy.lease_secs)
            except TimeoutError:
                if transport.get_write_buffer_size() >= untaken:
                    raise PeerSilent(
                        f'the {self._peer} took no byte for {self.policy.lease_secs} seconds') from None

    async def send_object(self, sha256: str, path: Path) -> None:
        """Send the file at *path* as the object *sha256*, in chunks; an empty file needs none."""
        offset = 0
        with await asyncio.to_thread(path.open, 'rb') as source:
            while data := await asyncio.to_thread(source.read, self.policy.max_chunk_bytes):
                await self.send(Chunk, object_sha256=sha256, offset=offset, payload=data)
                offset += len(data)

    async def refuse(self, violation: ProtocolViolation) -> None:
        """Tell the peer what was wrong, once, if the conversation has a request and the peer is there to hear it."""
        if self._exchange.request is None or self._exchange.phase is Phase.CLOSED:
            return
        with contextlib.suppress(ConnectionError):
            await self.send(Fault, code=violation.code, detail=violation.detail)

    async def close(self) -> None:
        """Send what is buffered and close; what a silent peer does not take within a lease is dropped."""
        if self._read_transport is not None:
            self._read_transport.close()
        await close_writer(self._writer, within=self.policy.lease_secs)


async def close_writer(writer: asyncio.StreamWriter, *, within: float) -> None:
    """Send what is buffered and close; what the peer does not take *within* seconds is dropped.

    Waiting also takes note of how the connection ended, which asyncio would
    otherwise report when its garbage is collected.
    """
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), within)
    except TimeoutError:
        writer.transport.abort()
    except ConnectionError:
        pass


async def open_pipes(read_fd: int, write_fd: int, *, side: Side, policy: TransportPolicy) -> FrameStream:
    """A stream that reads *read_fd* and writes *write_fd*, and owns both from here on."""
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    read_transport, _ = await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), os.fdopen(read_fd, 'rb', buffering=0))
    transport, protocol = await loop.connect_write_pipe(
        lambda: asyncio.StreamReaderProtocol(asyncio.StreamReader()), os.fdopen(write_fd, 'wb', buffering=0))
    return FrameStream(
        reader, asyncio.StreamWriter(transport, protocol, None, loop),
        side=side, policy=policy, read_transport=read_transport,
    )
