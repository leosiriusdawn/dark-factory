"""One peer's end of a connection about one attempt (plans/remote-agent-workers-prd.md §3)."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import os
import socket
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _agent_worker_peer import NO_INPUTS, connected_streams, review_spec

from orchestrator.agent_frame_stream import FrameStream, PeerSilent, open_pipes
from orchestrator.agent_protocol import (
    Cancel,
    Chunk,
    ExitEvidence,
    ExitProof,
    Fault,
    FaultCode,
    Heartbeat,
    Inspect,
    NotLaunched,
    Phase,
    Prepare,
    ProtocolViolation,
    Ready,
    RequestRef,
    Seal,
    SealedManifest,
    Side,
    Start,
    Started,
    TransportPolicy,
    WorkerIdentity,
    encode_frame,
)

pytestmark = pytest.mark.asyncio

_SPEC = review_spec()
_REQUEST = RequestRef.of(_SPEC)
_WORKER = WorkerIdentity(machine_id='m-1', principal='df-agent', boot_id='boot-1', factory_sha='a' * 40)
_NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)


async def _prepared(controller: FrameStream, worker: FrameStream) -> None:
    await controller.send(Prepare, request=_REQUEST, spec=_SPEC)
    await worker.receive()


async def _received(stream: FrameStream) -> object:
    received = await stream.receive()
    assert received is not None
    return received.frame


@contextlib.asynccontextmanager
async def _worker_of(raw: socket.socket, policy: TransportPolicy | None = None) -> AsyncIterator[FrameStream]:
    stream = FrameStream(
        *await asyncio.open_connection(sock=raw), side=Side.WORKER, policy=policy or TransportPolicy())
    try:
        yield stream
    finally:
        await stream.close()


class TestBothEndsHoldOneConversation:
    async def test_the_phases_advance_together_and_each_side_counts_its_frames(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)
            await worker.send(
                Ready, worker=_WORKER, spec_digest=_SPEC.content_digest(), input_digest=NO_INPUTS.content_digest())
            await controller.receive()
            await controller.send(Start, spec_digest=_SPEC.content_digest(), credential='a-credential')
            await worker.receive()
            await worker.send(Started, started_at=_NOW)

            started = await controller.receive()

            assert started is not None
            assert isinstance(started.frame, Started) and started.frame.request == _REQUEST
            assert controller.exchange == worker.exchange
            assert controller.exchange.phase is Phase.RUNNING
            assert dict(controller.exchange.frames) == {Side.CONTROLLER: 2, Side.WORKER: 2}

    async def test_frames_sent_at_once_arrive_whole_and_in_order(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)
            reasons = [f'{n}' * 100_000 for n in range(10, 30)]

            sending = asyncio.gather(*(controller.send(Cancel, reason=reason) for reason in reasons))
            arrived = [await _received(worker) for _ in reasons]
            await sending

            assert [frame.sequence for frame in arrived if isinstance(frame, Cancel)] == list(range(2, 22))
            assert sorted(frame.reason for frame in arrived if isinstance(frame, Cancel)) == reasons

    async def test_a_frame_out_of_order_never_leaves_its_sender(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)
            before = controller.exchange

            with pytest.raises(ProtocolViolation) as refused:
                await controller.send(Start, spec_digest=_SPEC.content_digest(), credential='a-credential')
            await controller.send(Inspect)

            assert refused.value.code is FaultCode.BAD_ORDER
            assert before.phase is Phase.PREPARING
            assert await _received(worker) == Inspect(request=_REQUEST, sequence=2)

    async def test_a_frame_that_cannot_be_encoded_leaves_the_conversation_as_it_was(self) -> None:
        async with connected_streams(TransportPolicy(max_control_bytes=20_000)) as (controller, worker):
            await controller.send(Inspect, request=_REQUEST)

            with pytest.raises(ProtocolViolation) as refused:
                await controller.send(Cancel, reason='x' * 20_000)
            await controller.send(Cancel, reason='x')

            assert refused.value.code is FaultCode.OVERSIZE
            await worker.receive()
            assert await _received(worker) == Cancel(request=_REQUEST, sequence=2, reason='x')


class TestHowAConnectionEnds:
    async def test_a_peer_that_closed_between_frames_is_done(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)
            await controller.close()

            assert await worker.receive() is None

    async def test_a_peer_that_closed_inside_a_frame_is_refused(self) -> None:
        ours, theirs = socket.socketpair()
        async with _worker_of(theirs) as worker:
            ours.sendall(encode_frame(Inspect(request=_REQUEST, sequence=1), TransportPolicy())[:-1])
            ours.close()

            with pytest.raises(ProtocolViolation) as refused:
                await worker.receive()

            assert refused.value.code is FaultCode.TRUNCATED

    async def test_sending_to_a_peer_that_is_gone_says_so(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)
            await controller.close()

            with pytest.raises(ConnectionError):
                await worker.send(Heartbeat)

    @pytest.mark.timing(reason='the lease running out is the behaviour under test')
    async def test_a_peer_that_says_nothing_for_a_whole_lease_is_silent(self) -> None:
        async with connected_streams(TransportPolicy(heartbeat_secs=0.05, lease_secs=0.2)) as (controller, worker):
            await _prepared(controller, worker)

            with pytest.raises(PeerSilent):
                await worker.receive()

    @pytest.mark.timing(reason='the lease running out is the behaviour under test')
    async def test_a_peer_that_takes_nothing_for_a_whole_lease_is_silent(self) -> None:
        ours, theirs = socket.socketpair()
        async with _worker_of(theirs, TransportPolicy(heartbeat_secs=0.05, lease_secs=0.2)) as worker:
            ours.sendall(encode_frame(Prepare(request=_REQUEST, sequence=1, spec=_SPEC), TransportPolicy()))
            await worker.receive()

            with pytest.raises(PeerSilent):
                await worker.send(Seal, manifest=_sealed(reason='x' * 4_000_000))
            ours.close()


class TestARefusalIsSentWhenItCanBe:
    _VIOLATION = ProtocolViolation(FaultCode.OVERSIZE, 'a chunk of 9 bytes, over the limit of 8')

    async def test_the_peer_is_told_once_what_was_wrong(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)

            await worker.refuse(self._VIOLATION)
            await worker.refuse(self._VIOLATION)
            await worker.close()

            assert await _received(controller) == Fault(
                request=_REQUEST, sequence=1, code=FaultCode.OVERSIZE, detail=self._VIOLATION.detail)
            assert await controller.receive() is None

    async def test_nobody_is_told_before_a_request_is_named(self) -> None:
        async with connected_streams() as (controller, worker):
            await worker.refuse(self._VIOLATION)
            await worker.close()

            assert await controller.receive() is None

    async def test_a_peer_that_is_gone_is_not_an_error(self) -> None:
        async with connected_streams() as (controller, worker):
            await _prepared(controller, worker)
            await controller.close()

            await worker.refuse(self._VIOLATION)


class TestAFileTravelsInChunks:
    @pytest.mark.parametrize('size', [0, 1, 1000, 1001, 5000])
    async def test_its_chunks_rebuild_it(self, tmp_path: Path, size: int) -> None:
        data = os.urandom(size)
        path = tmp_path / 'object'
        path.write_bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        async with connected_streams(TransportPolicy(max_chunk_bytes=1000)) as (controller, worker):
            await _prepared(controller, worker)
            await worker.send(Seal, manifest=_sealed())
            await controller.receive()

            await worker.send_object(digest, path)
            await worker.close()
            rebuilt = bytearray()
            while (received := await controller.receive()) is not None:
                assert isinstance(received.frame, Chunk)
                assert (received.frame.object_sha256, received.frame.offset) == (digest, len(rebuilt))
                assert len(received.payload) <= 1000
                rebuilt += received.payload

            assert bytes(rebuilt) == data


def _sealed(reason: str = 'no sandbox') -> SealedManifest:
    return SealedManifest(
        request=_REQUEST, input_digest=NO_INPUTS.content_digest(), base_sha='b' * 40, head_sha='c' * 40,
        outcome=NotLaunched(reason=reason), outputs=(), covered=(), omissions=(),
        exit_proof=ExitProof(evidence=ExitEvidence.NEVER_STARTED, observed_at=_NOW, boot_id='boot-1'),
    )


async def test_two_pipes_make_a_stream() -> None:
    to_worker, to_controller = os.pipe(), os.pipe()
    policy = TransportPolicy()
    worker = await open_pipes(to_worker[0], to_controller[1], side=Side.WORKER, policy=policy)
    controller = await open_pipes(to_controller[0], to_worker[1], side=Side.CONTROLLER, policy=policy)

    await controller.send(Inspect, request=_REQUEST)
    received = await worker.receive()
    await worker.send(Heartbeat)
    answered = await controller.receive()
    await controller.close()
    ended = await worker.receive()
    with pytest.raises(ConnectionError):
        await worker.send(Heartbeat)
    await worker.close()

    assert received is not None and isinstance(received.frame, Inspect)
    assert answered is not None and isinstance(answered.frame, Heartbeat)
    assert ended is None
