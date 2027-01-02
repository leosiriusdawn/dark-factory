"""A relay between a controller and a worker that loses, garbles or repeats a chosen frame.

It passes on what ``encode_frame`` would write for each frame it reads, so a
connection without faults carries the same bytes as one without a relay.

Run as a program it is the far end of a fake ssh: it starts the worker and
relays its own stdin and stdout to it. ``RelayedWorkers`` is what a test tells
it, and what it tells the test.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import subprocess
import sys
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import asdict, dataclass
from enum import StrEnum
from pathlib import Path
from typing import NamedTuple, TypeAlias

from orchestrator.agent_frame_stream import close_writer
from orchestrator.agent_protocol import (
    Frame,
    FrameDecoder,
    Received,
    Side,
    TransportPolicy,
    encode_frame,
)

__all__ = ['Ends', 'Fate', 'FrameFault', 'FrameRelay', 'RelayedWorkers']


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

    async def run(self, controller: Ends, worker: Ends) -> bool:
        """Relay until both have hung up, or a fault cuts the connection for both, which returns False."""
        pumps = {
            asyncio.create_task(self._pump(Side.CONTROLLER, controller.reader, worker.writer)),
            asyncio.create_task(self._pump(Side.WORKER, worker.reader, controller.writer)),
        }
        try:
            done, _ = await asyncio.wait(pumps, return_when=asyncio.FIRST_EXCEPTION)
            for pump in done:
                pump.result()
            return True
        except _Cut:
            return False
        finally:
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)
            await asyncio.gather(*(
                close_writer(ends.writer, within=self._policy.lease_secs) for ends in (controller, worker)))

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


@dataclass(frozen=True)
class RelayedWorkers:
    """The connections of one host: the faults each one meets, and the processes behind it."""

    state: Path

    def plan(self, *faults: Sequence[FrameFault]) -> None:
        """What goes wrong on the first connection, on the second and so on."""
        self.state.mkdir(exist_ok=True)
        (self.state / 'faults.json').write_text(json.dumps([[asdict(fault) for fault in each] for each in faults]))

    def workers(self) -> list[int]:
        return self._pids('worker')

    def relays(self) -> list[int]:
        """The process that stands for ssh on each connection."""
        return self._pids('relay')

    def stderr(self) -> str:
        """What every worker wrote to its stderr."""
        return ''.join(log.read_text() for log in sorted(self.state.glob('*.stderr')))

    def _pids(self, kind: str) -> list[int]:
        return [int(recorded.read_text()) for recorded in sorted(self.state.glob(f'*.{kind}'))]

    async def connect(self, command: Sequence[str]) -> int:
        """Relay this process's stdin and stdout to *command*, and return the exit status ssh would have.

        The worker leads a session of its own, so it outlives this process as
        a remote one outlives the ssh client.
        """
        self.state.mkdir(exist_ok=True)
        number = len(self.workers())
        planned = self.state / 'faults.json'
        plan = json.loads(planned.read_text()) if planned.exists() else []
        faults = [
            FrameFault(Side(each['sender']), each['kind'], Fate(each['fate']), each['nth'])
            for each in (plan[number] if number < len(plan) else [])]
        to_worker, from_worker = os.pipe(), os.pipe()
        with (self.state / f'{number}.stderr').open('wb') as stderr:
            worker = subprocess.Popen(
                command, stdin=to_worker[0], stdout=from_worker[1], stderr=stderr, start_new_session=True)
        os.close(to_worker[0])
        os.close(from_worker[1])
        (self.state / f'{number}.relay').write_text(str(os.getpid()))
        (self.state / f'{number}.worker').write_text(str(worker.pid))
        ended = await FrameRelay(faults).run(
            await _over_pipes(read_fd=0, write_fd=1), await _over_pipes(read_fd=from_worker[0], write_fd=to_worker[1]))
        return await asyncio.to_thread(worker.wait) if ended else 255


async def _over_pipes(*, read_fd: int, write_fd: int) -> Ends:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), os.fdopen(read_fd, 'rb', buffering=0))
    transport, protocol = await loop.connect_write_pipe(
        lambda: asyncio.StreamReaderProtocol(asyncio.StreamReader()), os.fdopen(write_fd, 'wb', buffering=0))
    return Ends(reader, asyncio.StreamWriter(transport, protocol, None, loop))


if __name__ == '__main__':
    sys.exit(asyncio.run(RelayedWorkers(Path(sys.argv[1])).connect(sys.argv[2:])))
