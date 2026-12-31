"""A relay between a controller and a worker that loses, garbles or repeats a chosen frame.

It passes on what ``encode_frame`` would write for each frame it reads, so a
connection without faults carries the same bytes as one without a relay.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import NamedTuple, TypeAlias

from orchestrator.agent_protocol import (
    Frame,
    FrameDecoder,
    Received,
    Side,
    TransportPolicy,
    encode_frame,
)

__all__ = ['Fate', 'FrameFault', 'FrameRelay', 'Ends']


class Fate(StrEnum):
    """What becomes of a frame."""

    CUT_BEFORE = 'cut_before'
    """The connection ends, and the frame is lost."""
    CUT_WITHIN = 'cut_within'
    """The connection ends in the middle of the frame."""
    CUT_AFTER = 'cut_after'
    """The frame is the last one that arrives."""
    GARBLED = 'garbled'
    """One byte of its payload is another."""
    REPEATED = 'repeated'


@dataclass(frozen=True)
class FrameFault:
    """*fate* befalls the *nth* frame of *kind* that *sender* sends over one connection."""

    sender: Side
    kind: str
    fate: Fate
    nth: int = 1


class Ends(NamedTuple):
    """One peer's connection to the relay."""

    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter


Observe: TypeAlias = Callable[[Side, Frame], Awaitable[None]]


class _Cut(Exception):
    pass


async def _nobody_looks(_sender: Side, _frame: Frame) -> None:
    pass


class FrameRelay:
    """One connection, relayed; *observe* sees each frame before its receiver does."""

    def __init__(self, faults: Sequence[FrameFault] = (), *, observe: Observe = _nobody_looks) -> None:
        self._faults = {(fault.sender, fault.kind, fault.nth): fault.fate for fault in faults}
        self._observe = observe
        self._sent: Counter[tuple[Side, str]] = Counter()
        self._policy = TransportPolicy()

    async def run(self, controller: Ends, worker: Ends) -> None:
        """Relay until both have hung up, or a fault cuts the connection for both."""
        pumps = {
            asyncio.create_task(self._pump(Side.CONTROLLER, controller.reader, worker.writer)),
            asyncio.create_task(self._pump(Side.WORKER, worker.reader, controller.writer)),
        }
        try:
            done, _ = await asyncio.wait(pumps, return_when=asyncio.FIRST_EXCEPTION)
            for pump in done:
                with contextlib.suppress(_Cut):
                    pump.result()
        finally:
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)
            for ends in (controller, worker):
                ends.writer.close()

    async def _pump(self, sender: Side, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        decoder = FrameDecoder(self._policy)
        with contextlib.suppress(ConnectionError):
            while data := await reader.read(2**16):
                for received in decoder.feed(data):
                    await self._observe(sender, received.frame)
                    self._pass_on(sender, received, writer)
                    await writer.drain()
        writer.close()

    def _pass_on(self, sender: Side, received: Received, writer: asyncio.StreamWriter) -> None:
        frame, payload = received
        self._sent[sender, frame.kind] += 1
        encoded = encode_frame(frame, self._policy, payload)
        match self._faults.get((sender, frame.kind, self._sent[sender, frame.kind])):
            case None:
                writer.write(encoded)
            case Fate.REPEATED:
                writer.write(encoded * 2)
            case Fate.GARBLED:
                writer.write(encode_frame(frame, self._policy, bytes([payload[0] ^ 1]) + payload[1:]))
            case cut:
                end = {Fate.CUT_BEFORE: 0, Fate.CUT_WITHIN: len(encoded) // 2, Fate.CUT_AFTER: len(encoded)}[cut]
                writer.write(encoded[:end])
                raise _Cut
