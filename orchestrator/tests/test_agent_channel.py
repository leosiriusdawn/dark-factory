"""The controller's half of a conversation about one attempt (plans/remote-agent-workers-prd.md §3).

Its peer is the real ``AgentWorker`` over a spool of its own, or a worker's
end that the test plays when it has to misbehave.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any, TypeVar

import pytest
from _agent_attempt_fakes import NOW, WORKER, binding, manifest
from _agent_worker_peer import (
    NO_INPUTS,
    InProcessWorker,
    Peer,
    WorkerHost,
    connected_streams,
    input_objects,
    review_spec,
    worker_host,
)

from orchestrator.agent_attempt_state import AttemptRecord, LeasePolicy, LeaseRefused, Refusal
from orchestrator.agent_channel import AgentChannel, NoAnswer, WorkerHungUp, conversation
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream, PeerSilent
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_protocol import (
    Cancel,
    Chunk,
    Fault,
    FaultCode,
    Frame,
    FrameDecoder,
    Heartbeat,
    Inspect,
    NotLaunched,
    Phase,
    Prepare,
    ProcessState,
    Progress,
    ProtocolViolation,
    Ready,
    RequestRef,
    Seal,
    SealedManifest,
    Side,
    Start,
    Started,
    Status,
    TransportPolicy,
    encode_frame,
)

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

host = worker_host

_NOTHING = AttemptInputs(NO_INPUTS, {})
_FILES = AttemptInputs(*input_objects())
_CREDENTIAL = 'a-credential'
_SPEC = review_spec()
_T = TypeVar('_T')


def _leased(spec: AgentAttemptSpec) -> AttemptRecord:
    return AttemptRecord.reserved(spec, binding(), at=NOW, policy=LeasePolicy())


@pytest.fixture
def worker(host: WorkerHost) -> InProcessWorker:
    return InProcessWorker(host)


@contextlib.asynccontextmanager
async def _talking(
    worker: InProcessWorker, spec: AgentAttemptSpec, policy: TransportPolicy | None = None,
) -> AsyncIterator[AgentChannel]:
    async with worker.stream(policy) as ours, conversation(ours, _leased(spec)) as channel:
        yield channel


@contextlib.asynccontextmanager
async def _played(
    spec: AgentAttemptSpec, policy: TransportPolicy | None = None,
) -> AsyncIterator[tuple[AgentChannel, Peer]]:
    """A conversation, and the worker's end of it, which the test plays."""
    async with connected_streams(policy) as (ours, theirs), conversation(ours, _leased(spec)) as channel:
        yield channel, Peer(theirs, spec)


def _standing(spec: AgentAttemptSpec, phase: Phase, **overrides: Any) -> dict[str, Any]:
    """The fields of the ``Status`` of an attempt that is at *phase*."""
    return {
        'worker': WORKER, 'spec_digest': None if phase is Phase.NEW else spec.content_digest(),
        'manifest_digest': None, 'phase': phase, 'process': ProcessState.NOT_STARTED, 'observed_at': NOW, **overrides,
    }


async def _while_answered(asking: Awaitable[_T], answer: Awaitable[Any]) -> _T:
    result, _ = await asyncio.gather(asking, answer)
    return result


async def _reply(peer: Peer, to: type[Frame], kind: type[Frame], **fields: Any) -> None:
    await peer.until(to)
    await peer.send(kind, **fields)


async def _make_ready(channel: AgentChannel, peer: Peer) -> None:
    spec = peer.spec
    ready = {'worker': WORKER, 'spec_digest': spec.content_digest(), 'input_digest': NO_INPUTS.content_digest()}
    await _while_answered(channel.prepare(spec, _NOTHING), _reply(peer, Chunk, Ready, **ready))


async def _start(channel: AgentChannel, peer: Peer) -> None:
    await _make_ready(channel, peer)
    await channel.start(_CREDENTIAL)
    await peer.until(Start)


class TestWhereAnAttemptStands:
    async def test_one_the_worker_never_heard_of_is_new(self, worker: InProcessWorker) -> None:
        async with _talking(worker, worker.host.checkouts.spec()) as channel:
            status = await channel.where_it_stands()

        assert (status.phase, status.worker) == (Phase.NEW, WORKER)

    @pytest.mark.security_invariant
    @pytest.mark.parametrize('other', [
        {'machine_id': 'm-2'}, {'principal': 'another-login'}, {'factory_sha': 'e' * 40},
    ], ids=lambda other: next(iter(other)))
    async def test_a_worker_other_than_the_leased_one_is_told_nothing_more(self, other: dict[str, str]) -> None:
        spec = review_spec()
        async with connected_streams() as (ours, theirs):
            peer = Peer(theirs, spec)
            impostor = WORKER.model_copy(update=other)
            with pytest.raises(LeaseRefused) as refused:
                async with conversation(ours, _leased(spec)) as channel:
                    await _while_answered(
                        channel.where_it_stands(),
                        _reply(peer, Inspect, Status, **_standing(spec, Phase.NEW, worker=impostor)))
            await ours.close()
            with pytest.raises(AssertionError, match='hung up'):
                await peer.until(Prepare)

        assert refused.value.code is Refusal.MISMATCH
        assert next(iter(other)) in refused.value.detail
        assert [received.frame.kind for received in peer.received] == ['inspect']


class TestPreparing:
    async def test_the_inputs_arrive_at_a_real_worker(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec(inputs=_FILES.manifest)
        async with _talking(worker, spec) as channel:
            ready = await channel.prepare(spec, _FILES)

        assert isinstance(ready, Ready)
        assert (ready.spec_digest, ready.input_digest) == (spec.content_digest(), _FILES.manifest.content_digest())
        assert worker.held(spec) is Phase.READY

    async def test_the_manifest_goes_first_and_whole_then_each_file_in_pieces(self) -> None:
        plan = json.dumps({'steps': ['x' * 900]})
        inputs = AttemptInputs(*input_objects(plan))
        spec = review_spec(inputs=inputs.manifest)
        input_digest = inputs.manifest.content_digest()

        async def take_everything(peer: Peer) -> None:
            await peer.until(Prepare)
            arrived = 0
            while arrived < len(plan):
                chunk = await peer.until(Chunk)
                arrived += len(peer.received[-1].payload) if chunk.object_sha256 != input_digest else 0
            await peer.send(
                Ready, worker=WORKER, spec_digest=spec.content_digest(), input_digest=input_digest)

        async with _played(spec, TransportPolicy(max_chunk_bytes=500)) as (channel, peer):
            await _while_answered(channel.prepare(spec, inputs), take_everything(peer))

        chunks = [(r.frame, r.payload) for r in peer.received if isinstance(r.frame, Chunk)]
        assert chunks[0][1] == inputs.manifest.canonical_json()
        assert [(chunk.object_sha256, chunk.offset, len(payload)) for chunk, payload in chunks[1:]] == [
            (inputs.manifest.entries[0].sha256, 0, 500),
            (inputs.manifest.entries[0].sha256, 500, len(plan) - 500),
        ]

    async def test_an_attempt_the_worker_cannot_run_comes_back_sealed(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec(allowed_tools=('Read',))
        async with _talking(worker, spec) as channel:
            sealed = await channel.prepare(spec, _NOTHING)

        assert isinstance(sealed, SealedManifest)
        assert isinstance(sealed.outcome, NotLaunched) and 'allowed_tools' in sealed.outcome.reason


class TestTheRun:
    async def test_what_the_worker_reports_comes_in_the_order_it_was_sent(self) -> None:
        spec = review_spec()
        sealed = manifest(RequestRef.of(spec), input_digest=NO_INPUTS.content_digest())
        async with _played(spec) as (channel, peer):
            await _start(channel, peer)
            await peer.send(Started, started_at=NOW)
            await peer.send(Heartbeat)
            await peer.send(Progress, process=ProcessState.RUNNING, transcript_turns=3, transcript_at=NOW)
            await peer.send(Seal, manifest=sealed)
            heard = [await channel.next() for _ in range(4)]

        assert [type(frame) for frame in heard] == [Started, Heartbeat, Progress, Seal]
        assert isinstance(heard[-1], Seal) and heard[-1].manifest == sealed

    async def test_an_attempt_that_was_ended_before_its_start_reports_its_seal(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        async with _talking(worker, spec) as channel:
            await channel.prepare(spec, _NOTHING)
            async with worker.connection(spec) as another:
                await another.send(Cancel, reason='changed my mind')
                await another.until(Seal)
            await channel.start(_CREDENTIAL)
            ended = await channel.next()

        assert isinstance(ended, Seal)
        assert ended.manifest.outcome == NotLaunched(reason='changed my mind')

    @pytest.mark.security_invariant
    async def test_the_credential_goes_out_once_and_into_no_text(self) -> None:
        spec = review_spec()
        with pytest.raises(WorkerHungUp) as lost:
            async with _played(spec) as (channel, peer):
                with pytest.raises(ProtocolViolation) as too_early:
                    await channel.start(_CREDENTIAL)
                await _make_ready(channel, peer)
                await channel.start(_CREDENTIAL)
                start = await peer.until(Start)
                texts = [repr(channel), str(channel)]
                await peer.stream.close()
                await channel.next()

        assert start.credential.get_secret_value() == _CREDENTIAL
        assert [r.frame.kind for r in peer.received].count('start') == 1
        texts += [repr(lost.value), str(lost.value), repr(too_early.value), str(too_early.value)]
        assert not any(_CREDENTIAL in text for text in texts)

    @pytest.mark.parametrize('sequences', [(1, 1), (2,)], ids=['repeated', 'out-of-order'])
    async def test_a_frame_out_of_its_place_ends_it_and_the_worker_is_told(self, sequences: tuple[int, ...]) -> None:
        spec, policy = review_spec(), TransportPolicy()
        near, raw = socket.socketpair()
        ours = FrameStream(*await asyncio.open_connection(sock=near), side=Side.CONTROLLER, policy=policy)
        raw.sendall(b''.join(
            encode_frame(Heartbeat(request=RequestRef.of(spec), sequence=sequence), policy) for sequence in sequences))

        with pytest.raises(ProtocolViolation) as refused:
            async with conversation(ours, _leased(spec)) as channel:
                await channel.where_it_stands()
        await ours.close()
        told = [received.frame for received in FrameDecoder(policy).feed(_read_all(raw))]

        assert refused.value.code is FaultCode.BAD_ORDER
        assert [frame.kind for frame in told] == ['inspect', 'fault']
        assert isinstance(told[-1], Fault) and told[-1].code is FaultCode.BAD_ORDER

    async def test_a_worker_that_refuses_is_quoted(self) -> None:
        spec = review_spec()
        async with _played(spec) as (channel, peer):
            with pytest.raises(ProtocolViolation, match='schema_drift: .*schema 1234'):
                await _while_answered(channel.where_it_stands(), _reply(
                    peer, Inspect, Fault, code=FaultCode.SCHEMA_DRIFT, detail='schema 1234'))


def _read_all(raw: socket.socket) -> bytes:
    with raw:
        return b''.join(iter(lambda: raw.recv(2**16), b''))


async def _live_on(peer: Peer) -> None:
    while True:
        await peer.send(Heartbeat)
        await asyncio.sleep(0.02)


class TestAConnectionThatIsLost:
    @pytest.mark.timing(reason='the heartbeat interval is the behaviour under test')
    async def test_the_worker_hears_a_heartbeat_while_the_caller_only_waits(self) -> None:
        async with _played(review_spec(), TransportPolicy(heartbeat_secs=0.02)) as (_, peer):
            for _ in range(3):
                await peer.until(Heartbeat)

    async def test_a_worker_that_hung_up_is_told_apart(self) -> None:
        async with _played(review_spec()) as (channel, peer):
            await peer.stream.close()
            with pytest.raises(WorkerHungUp, match='hung up') as lost:
                await channel.next()

        assert isinstance(lost.value, ConnectionError)

    @pytest.mark.timing(reason='the lease running out is the behaviour under test')
    async def test_a_worker_that_fell_silent_is_told_apart(self) -> None:
        async with _played(review_spec(), TransportPolicy(heartbeat_secs=0.05, lease_secs=0.2)) as (channel, _):
            with pytest.raises(PeerSilent, match='no byte'):
                await channel.next()

    @pytest.mark.timing(reason='the time a worker has to answer is the behaviour under test')
    @pytest.mark.parametrize(('ask', 'bound'), [
        (AgentChannel.where_it_stands, {'probe_secs': 0.2}),
        (lambda channel: channel.prepare(_SPEC, _NOTHING), {'work_secs': 0.2}),
    ], ids=['probe', 'work'])
    async def test_a_worker_that_lives_but_does_not_answer_is_told_apart(
        self, ask: Callable[[AgentChannel], Awaitable[object]], bound: dict[str, float],
    ) -> None:
        async with _played(_SPEC, TransportPolicy(**bound)) as (channel, peer):
            living = asyncio.create_task(_live_on(peer))
            try:
                with pytest.raises(NoAnswer, match=r'within 0\.2 seconds') as lost:
                    await ask(channel)
            finally:
                living.cancel()
                await asyncio.gather(living, return_exceptions=True)

        assert isinstance(lost.value, ConnectionError)
