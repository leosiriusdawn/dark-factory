"""What the relay between a controller and a worker leaves behind for the tests after it."""

from __future__ import annotations

import asyncio
import gc
import socket
import uuid
from typing import Any

import pytest
from _agent_frame_relay import Ends, FrameRelay

from orchestrator.agent_protocol import (
    Frame,
    Heartbeat,
    RequestRef,
    Side,
    TransportPolicy,
    encode_frame,
)

pytestmark = pytest.mark.asyncio


class _LeavesItsEndUnread(asyncio.StreamReaderProtocol):
    """asyncio's own reads how its connection ended when it is finalized, which garbage collection may do too late."""

    def __del__(self) -> None:
        pass


async def _ends(sock: socket.socket) -> Ends:
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    transport, protocol = await loop.create_connection(lambda: _LeavesItsEndUnread(reader), sock=sock)
    return Ends(reader, asyncio.StreamWriter(transport, protocol, reader, loop))


async def _relay_to_a_worker_that_hangs_up() -> None:
    near, near_relay = socket.socketpair()
    far_relay, far = socket.socketpair()

    async def hang_up(_sender: Side, _frame: Frame) -> None:
        far.close()

    heartbeat = Heartbeat(request=RequestRef(request_id=uuid.uuid4(), generation=1), sequence=1)
    with near, far:
        near.sendall(encode_frame(heartbeat, TransportPolicy()))
        near.shutdown(socket.SHUT_WR)
        await FrameRelay(observe=hang_up).run(await _ends(near_relay), await _ends(far_relay))


async def test_a_connection_that_broke_is_not_reported_once_the_relay_is_done() -> None:
    reported: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda _loop, context: reported.append(context))

    await _relay_to_a_worker_that_hangs_up()
    gc.collect()

    assert reported == []
