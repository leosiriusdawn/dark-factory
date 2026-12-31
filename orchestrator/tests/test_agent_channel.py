"""The controller's half of a conversation about one attempt (plans/remote-agent-workers-prd.md §3).

Its peer is the real ``AgentWorker`` over a spool of its own, or a worker's
end that the test plays when it has to misbehave.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from datetime import timedelta
from pathlib import Path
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
    review_manifest,
    review_spec,
    seal_review,
    worker_host,
)
from _poll_responsive import poll_responsive

from orchestrator.agent_attempt_state import AttemptRecord, LeasePolicy, LeaseRefused, Refusal
from orchestrator.agent_channel import (
    AgentChannel,
    NoAnswer,
    OwnFrameRefused,
    ToolAnswer,
    ToolService,
    WorkerHungUp,
    conversation,
)
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream, PeerSilent
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_object_staging import ObjectStaging
from orchestrator.agent_protocol import (
    Acknowledge,
    Cancel,
    Chunk,
    Collect,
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
    ToolCall,
    ToolMethod,
    ToolReply,
    TransportPolicy,
    encode_frame,
)
from orchestrator.agent_worker_store import StoredAttempt, WorkerStore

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
    spec: AgentAttemptSpec, policy: TransportPolicy | None = None, *, tools: ToolService | None = None,
) -> AsyncIterator[tuple[AgentChannel, Peer]]:
    """A conversation, and the worker's end of it, which the test plays."""
    async with (
        connected_streams(policy) as (ours, theirs), conversation(ours, _leased(spec), tools=tools) as channel,
    ):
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

    async def test_an_attempt_that_was_ended_before_its_start_is_not_waited_for(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        async with _talking(worker, spec) as channel:
            await channel.prepare(spec, _NOTHING)
            async with worker.connection(spec) as another:
                await another.send(Cancel, reason='changed my mind')
                await another.until(Seal)
            await channel.start(_CREDENTIAL)
            with pytest.raises(NoAnswer, match='another connection'):
                await channel.next()

    @pytest.mark.security_invariant
    async def test_the_credential_goes_out_once_and_into_no_text(self) -> None:
        async with _played(review_spec()) as (channel, peer):
            with pytest.raises(OwnFrameRefused) as too_early:
                await channel.start(_CREDENTIAL)
            await _make_ready(channel, peer)
            await channel.start(_CREDENTIAL)
            start = await peer.until(Start)
            await peer.stream.close()
            with pytest.raises(WorkerHungUp) as lost:
                await channel.next()

        assert start.credential.get_secret_value() == _CREDENTIAL
        assert [r.frame.kind for r in peer.received].count('start') == 1
        texts = [text for told in (channel, too_early.value, lost.value) for text in (repr(told), str(told))]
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
            with pytest.raises(ProtocolViolation, match='schema_drift: .*schema 1234') as refused:
                await _while_answered(channel.where_it_stands(), _reply(
                    peer, Inspect, Fault, code=FaultCode.SCHEMA_DRIFT, detail='schema 1234'))

        assert not isinstance(refused.value, OwnFrameRefused)


def _read_all(raw: socket.socket) -> bytes:
    with raw:
        return b''.join(iter(lambda: raw.recv(2**16), b''))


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

    async def test_one_that_was_lost_within_a_frame_is_one_that_hung_up(self) -> None:
        policy = TransportPolicy()
        near, raw = socket.socketpair()
        ours = FrameStream(*await asyncio.open_connection(sock=near), side=Side.CONTROLLER, policy=policy)
        raw.sendall(encode_frame(Heartbeat(request=RequestRef.of(_SPEC), sequence=1), policy)[:-1])
        raw.close()

        async with conversation(ours, _leased(_SPEC)) as channel:
            with pytest.raises(WorkerHungUp, match='into a frame'):
                await channel.next()
        await ours.close()

    @pytest.mark.timing(reason='the lease running out is the behaviour under test')
    async def test_a_worker_that_fell_silent_is_told_apart(self) -> None:
        async with _played(review_spec(), TransportPolicy(heartbeat_secs=0.05, lease_secs=0.2)) as (channel, _):
            with pytest.raises(PeerSilent, match='no byte'):
                await channel.next()

    @pytest.mark.timing(reason='a start that outlasts a lease is the behaviour under test')
    async def test_a_worker_may_take_longer_than_a_lease_to_start_but_not_to_speak_again(self) -> None:
        policy = TransportPolicy(heartbeat_secs=0.05, lease_secs=0.2, probe_secs=60.0)
        async with _played(_SPEC, policy) as (channel, peer):
            async def answer_late() -> None:
                await asyncio.sleep(0.7)
                await _reply(peer, Inspect, Status, **_standing(_SPEC, Phase.NEW))

            status = await _while_answered(channel.where_it_stands(), answer_late())
            with pytest.raises(PeerSilent, match='no byte'):
                await channel.where_it_stands()

        assert status.phase is Phase.NEW

    @pytest.mark.timing(reason='the time a worker has to answer is the behaviour under test')
    async def test_a_worker_that_never_says_a_word_is_waited_for_no_longer_than_that(self) -> None:
        policy = TransportPolicy(heartbeat_secs=0.05, lease_secs=0.1, probe_secs=0.5)
        async with _played(_SPEC, policy) as (channel, _):
            with pytest.raises(NoAnswer, match=r'within 0\.5 seconds'):
                await channel.where_it_stands()

    @pytest.mark.timing(reason='the time a worker has to answer is the behaviour under test')
    @pytest.mark.parametrize(('ask', 'policy'), [
        (AgentChannel.where_it_stands, TransportPolicy(probe_secs=0.2)),
        (lambda channel: channel.prepare(_SPEC, _NOTHING), TransportPolicy(work_secs=0.2)),
    ], ids=['probe', 'work'])
    async def test_a_worker_that_lives_but_does_not_answer_is_told_apart(
        self, ask: Callable[[AgentChannel], Awaitable[object]], policy: TransportPolicy,
    ) -> None:
        async def live_on(peer: Peer) -> None:
            while True:
                await peer.send(Heartbeat)
                await asyncio.sleep(0.02)

        async with _played(_SPEC, policy) as (channel, peer):
            living = asyncio.create_task(live_on(peer))
            try:
                with pytest.raises(NoAnswer, match=r'within 0\.2 seconds') as lost:
                    await ask(channel)
            finally:
                living.cancel()
                await asyncio.gather(living, return_exceptions=True)

        assert isinstance(lost.value, ConnectionError)


@contextlib.contextmanager
def _under_way(worker: InProcessWorker, spec: AgentAttemptSpec) -> Iterator[StoredAttempt]:
    """*spec*'s attempt while a live process, which is this test, runs it."""
    attempt = WorkerStore(worker.root).admit(spec)
    for phase in (Phase.READY, Phase.STARTING, Phase.RUNNING):
        attempt.advance(phase)
    with attempt.supervision():
        yield attempt


class TestEnding:
    async def test_an_attempt_that_only_waits_for_its_start_is_ended_at_once(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        async with _talking(worker, spec) as channel:
            await channel.prepare(spec, _NOTHING)
            ended = await channel.cancel('the operator revoked the grant')
            sealed = await channel.result()

        assert ended is True
        assert sealed.outcome == NotLaunched(reason='the operator revoked the grant')

    async def test_one_that_is_sealed_already_counts_as_ended(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        sealed = worker.sealed(spec, {})
        async with _talking(worker, spec) as channel:
            await channel.where_it_stands()
            ended = await channel.cancel('too late')

            assert (ended, await channel.result()) == (True, sealed)

    async def test_one_that_is_sealed_just_now_can_be_collected_at_once(self) -> None:
        """The worker's answer already says sealed, and the seal itself is still on its way."""
        sealed = review_manifest(_SPEC, {})
        async with _played(_SPEC) as (channel, peer):
            await _while_answered(channel.where_it_stands(), _reply(
                peer, Inspect, Status, **_standing(_SPEC, Phase.RUNNING, process=ProcessState.RUNNING)))

            async def seal_meanwhile() -> None:
                await _reply(peer, Cancel, Status, **_standing(
                    _SPEC, Phase.SEALED, process=ProcessState.EXITED, manifest_digest=sealed.content_digest()))
                await peer.send(Seal, manifest=sealed)

            assert await _while_answered(channel.cancel('the link was lost'), seal_meanwhile()) is True
            result = await _while_answered(channel.result(), _reply(peer, Collect, Seal, manifest=sealed))

        assert result == sealed

    async def test_one_that_stops_in_time_is_ended(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        with _under_way(worker, spec) as attempt:
            async with _talking(worker, spec) as channel:
                await channel.where_it_stands()
                ending = asyncio.create_task(channel.cancel('the link was lost'))
                await poll_responsive(lambda: attempt.record().cancel_reason, label='the cancel reaches the spool')
                seal_review(attempt, {})

                assert await ending is True

    @pytest.mark.timing(reason='the time a worker has to end an attempt is the behaviour under test')
    async def test_one_that_still_runs_when_the_time_is_up_is_not(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        with _under_way(worker, spec) as attempt:
            async with _talking(worker, spec, TransportPolicy(probe_secs=0.5)) as channel:
                ended = await channel.cancel('the link was lost')

                assert (ended, attempt.record().cancel_reason) == (False, 'the link was lost')


_VERDICT = 'verdict/reviewer_comprehensive.json'
_LEFT = {_VERDICT: b'{"verdict": "PASS"}', 'transcript/s.jsonl': b'{}\n' * 400, 'pytest_record/1/empty.jsonl': b''}


class _SlowDisk(ObjectStaging):
    """Takes no byte before the test lets it."""

    def __init__(self, directory: Path) -> None:
        super().__init__(directory)
        self.writing, self.may_finish = threading.Event(), threading.Event()

    def add(self, sha256: str, offset: int, data: bytes) -> None:
        self.writing.set()
        self.may_finish.wait()
        super().add(sha256, offset, data)


_Staging = TypeVar('_Staging', bound=ObjectStaging)


def _expecting(
    directory: Path, sealed: SealedManifest, kind: type[_Staging] = ObjectStaging,
) -> _Staging:
    directory.mkdir(exist_ok=True)
    staging = kind(directory)
    staging.expect({entry.sha256: entry.size for entry in sealed.outputs})
    return staging


def _contents(staging: ObjectStaging, sealed: SealedManifest) -> dict[str, bytes]:
    return {entry.path: staging.path_of(entry.sha256).read_bytes() for entry in sealed.outputs}


@contextlib.asynccontextmanager
async def _played_once_sealed(sealed: SealedManifest) -> AsyncIterator[tuple[AgentChannel, Peer]]:
    """``_played``, once the worker has said that the attempt is sealed as *sealed*."""
    async with _played(_SPEC) as (channel, peer):
        standing = _standing(
            _SPEC, Phase.SEALED, process=ProcessState.EXITED, manifest_digest=sealed.content_digest())
        await _while_answered(channel.where_it_stands(), _reply(peer, Inspect, Status, **standing))
        yield channel, peer


async def _hand_over(peer: Peer, sealed: SealedManifest, *chunks: tuple[str, int, bytes]) -> None:
    """Answer a ``Collect`` with *sealed* and *chunks*, each an object, an offset and its bytes."""
    await _reply(peer, Collect, Seal, manifest=sealed)
    for sha256, offset, data in chunks:
        await peer.send(Chunk, object_sha256=sha256, offset=offset, payload=data)


class TestCollecting:
    async def test_every_file_arrives(self, worker: InProcessWorker, tmp_path: Path) -> None:
        spec = worker.host.checkouts.spec()
        sealed = worker.sealed(spec, _LEFT)
        staging = _expecting(tmp_path / 'staging', sealed)
        async with _talking(worker, spec, TransportPolicy(max_chunk_bytes=500)) as channel:
            await channel.where_it_stands()
            answered = await channel.result()
            await channel.receive_files(staging)

        assert answered == sealed
        assert _contents(staging, sealed) == _LEFT

    async def test_the_files_are_asked_for_once_and_equal_ones_come_once(self, tmp_path: Path) -> None:
        left = {'markup_outbox/a': b'twice', 'markup_outbox/b': b'twice', _VERDICT: b'once'}
        sealed = review_manifest(_SPEC, left)
        staging = _expecting(tmp_path / 'staging', sealed)
        async with _played_once_sealed(sealed) as (channel, peer):
            result = await _while_answered(channel.result(), _hand_over(
                peer, sealed, *((sha256, 0, data) for data, sha256 in {
                    left[entry.path]: entry.sha256 for entry in sealed.outputs}.items())))
            await channel.receive_files(staging)
            assert await channel.result() == result == sealed
        with pytest.raises(AssertionError, match='hung up'):
            await peer.until(Acknowledge)

        assert _contents(staging, sealed) == left
        assert peer.kinds() == ['inspect', 'collect']

    async def test_a_file_an_earlier_connection_finished_is_not_waited_for(self, tmp_path: Path) -> None:
        sealed = review_manifest(_SPEC, {'markup_outbox/a': b'first', 'markup_outbox/b': b'second'})
        first, second = (entry.sha256 for entry in sealed.outputs)
        _expecting(tmp_path / 'staging', sealed).add(first, 0, b'first')
        staging = _expecting(tmp_path / 'staging', sealed)
        async with _played_once_sealed(sealed) as (channel, peer):
            await _while_answered(channel.result(), _hand_over(peer, sealed, (second, 0, b'second')))
            await channel.receive_files(staging)

        assert staging.missing() == frozenset()

    async def test_an_attempt_without_files_is_complete_unasked(self, tmp_path: Path) -> None:
        sealed = review_manifest(_SPEC, {})
        staging = _expecting(tmp_path / 'staging', sealed)
        async with _played_once_sealed(sealed) as (channel, _):
            await channel.receive_files(staging)

        assert staging.missing() == frozenset()

    @pytest.mark.parametrize(('chunks', 'code'), [
        (lambda sha256: [(sha256, 0, b'FIVE!')], FaultCode.MISMATCHED_IDENTITY),
        (lambda sha256: [(sha256, 0, b'five'), (sha256, 4, b'!!')], FaultCode.OVERSIZE),
        (lambda sha256: [('9' * 64, 0, b'five!')], FaultCode.MISMATCHED_IDENTITY),
    ], ids=['other-bytes', 'past-its-size', 'unknown-object'])
    async def test_a_chunk_that_is_not_what_was_sealed_is_refused(
        self, tmp_path: Path, chunks: Callable[[str], list[tuple[str, int, bytes]]], code: FaultCode,
    ) -> None:
        sealed = review_manifest(_SPEC, {'markup_outbox/a': b'five!'})
        [entry] = sealed.outputs
        staging = _expecting(tmp_path / 'staging', sealed)
        async with _played_once_sealed(sealed) as (channel, peer):
            with pytest.raises(ProtocolViolation) as refused:
                await _while_answered(
                    channel.receive_files(staging), _hand_over(peer, sealed, *chunks(entry.sha256)))

        assert refused.value.code is code
        with pytest.raises(LookupError):
            staging.path_of(entry.sha256)

    async def test_a_slow_disk_does_not_stop_the_loop(self, tmp_path: Path) -> None:
        sealed = review_manifest(_SPEC, {'markup_outbox/a': b'five!'})
        staging = _expecting(tmp_path / 'staging', sealed, _SlowDisk)
        async with _played_once_sealed(sealed) as (channel, peer):
            receiving = asyncio.create_task(channel.receive_files(staging))
            await _hand_over(peer, sealed, (sealed.outputs[0].sha256, 0, b'five!'))
            try:
                await poll_responsive(staging.writing.is_set, label='the first write')
                assert not receiving.done()
            finally:
                staging.may_finish.set()  # Only a loop that still runs gets here.
            await receiving

    @pytest.mark.parametrize('cancellations', [1, 2])
    async def test_a_write_under_way_is_over_when_a_cancelled_caller_gets_the_word(
        self, tmp_path: Path, cancellations: int,
    ) -> None:
        sealed = review_manifest(_SPEC, {'markup_outbox/a': b'five!'})
        staging = _expecting(tmp_path / 'staging', sealed, _SlowDisk)
        async with _played_once_sealed(sealed) as (channel, peer):
            receiving = asyncio.create_task(channel.receive_files(staging))
            await _hand_over(peer, sealed, (sealed.outputs[0].sha256, 0, b'five!'))
            try:
                await poll_responsive(staging.writing.is_set, label='the first write')
                for _ in range(cancellations):
                    receiving.cancel()
                    for _ in range(20):  # Many more turns of the loop than a cancellation takes to arrive.
                        await asyncio.sleep(0)
                heard_early = receiving.done()
            finally:
                staging.may_finish.set()
            with pytest.raises(asyncio.CancelledError):
                await receiving

        assert not heard_early
        assert staging.missing() == frozenset()


class TestReleasing:
    async def test_the_receipt_and_the_reap_can_be_repeated_on_another_connection(
        self, worker: InProcessWorker,
    ) -> None:
        spec = worker.host.checkouts.spec()
        digest = worker.sealed(spec, _LEFT).content_digest()
        phases = []
        for _ in range(2):
            async with _talking(worker, spec) as channel:
                phases.append((await channel.where_it_stands()).phase)
                if phases[-1] is not Phase.REAPED:
                    phases.append((await channel.acknowledge(digest, NOW)).phase)
                phases.append((await channel.reap(digest)).phase)
        async with _talking(worker, spec) as channel:
            await channel.where_it_stands()
            with pytest.raises(ProtocolViolation, match='manifest_digest'):
                await channel.reap('9' * 64)

        assert phases == [Phase.SEALED, Phase.ACKNOWLEDGED, Phase.REAPED, Phase.REAPED, Phase.REAPED]

    async def test_a_repeated_receipt_changes_nothing(self, worker: InProcessWorker) -> None:
        spec = worker.host.checkouts.spec()
        digest = worker.sealed(spec, _LEFT).content_digest()
        for stored_at in (NOW, NOW + timedelta(hours=1)):
            async with _talking(worker, spec) as channel:
                await channel.where_it_stands()
                assert (await channel.acknowledge(digest, stored_at)).phase is Phase.ACKNOWLEDGED

        attempt = worker.attempt(spec)
        assert attempt is not None and attempt.record().acknowledged_at == NOW


class _Tools:
    """A tool service whose answers a test releases, one call at a time."""

    def __init__(self, *failing: str) -> None:
        self.asked: list[ToolCall] = []
        self.cancelled: list[str] = []
        self._failing = failing
        self._released: dict[str, asyncio.Event] = {}

    def release(self, call_id: str) -> None:
        self._released.setdefault(call_id, asyncio.Event()).set()

    async def answer(self, call: ToolCall) -> ToolAnswer:
        self.asked.append(call)
        try:
            await self._released.setdefault(call.call_id, asyncio.Event()).wait()
        except asyncio.CancelledError:
            self.cancelled.append(call.call_id)
            raise
        if call.call_id in self._failing:
            raise ConnectionRefusedError(f'no route for {call.arguments}')
        return ToolAnswer({'answers': call.call_id}, is_error=False)


async def _call(peer: Peer, call_id: str) -> None:
    await peer.send(
        ToolCall, call_id=call_id, server='fused-memory', method=ToolMethod.CALL, tool='search',
        arguments={'query': 'a-private-query'})


@contextlib.asynccontextmanager
async def _running(
    tools: ToolService | None, policy: TransportPolicy | None = None,
) -> AsyncIterator[tuple[AgentChannel, Peer]]:
    async with _played(_SPEC, policy, tools=tools) as (channel, peer):
        await _start(channel, peer)
        await peer.send(Started, started_at=NOW)
        await channel.next()
        yield channel, peer


class TestTheAgentsToolCalls:
    async def test_each_is_answered_under_its_own_id_while_the_run_goes_on(self) -> None:
        tools = _Tools()
        async with _running(tools) as (channel, peer):
            await _call(peer, 'slow')
            await _call(peer, 'quick')
            await peer.send(Heartbeat)
            await peer.send(Progress, process=ProcessState.RUNNING, transcript_turns=1, transcript_at=NOW)
            heard = [type(await channel.next()) for _ in range(2)]
            replies = []
            for call_id in ('quick', 'slow'):
                tools.release(call_id)
                replies.append(await peer.until(ToolReply))

        assert heard == [Heartbeat, Progress]
        assert [(call.call_id, call.tool, call.arguments) for call in tools.asked] == [
            ('slow', 'search', {'query': 'a-private-query'}), ('quick', 'search', {'query': 'a-private-query'})]
        assert [(reply.call_id, reply.result, reply.is_error) for reply in replies] == [
            ('quick', {'answers': 'quick'}, False), ('slow', {'answers': 'slow'}, False)]

    async def test_a_service_that_fails_is_an_error_to_the_agent_and_logs_no_argument(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        tools = _Tools('c-1')
        tools.release('c-1')
        async with _running(tools) as (channel, peer):
            await _call(peer, 'c-1')
            await peer.send(Heartbeat)
            await channel.next()
            reply = await peer.until(ToolReply)

        assert (reply.call_id, reply.is_error) == ('c-1', True)
        assert 'c-1' in caplog.text and 'ConnectionRefusedError' in caplog.text
        assert 'a-private-query' not in caplog.text and 'a-private-query' not in str(reply.result)

    async def test_an_answer_that_cannot_be_sent_is_an_error_to_the_agent(self) -> None:
        class _TooMuch:
            async def answer(self, call: ToolCall) -> ToolAnswer:
                return ToolAnswer('x' * 100_000, is_error=False)

        async with _running(_TooMuch(), TransportPolicy(max_control_bytes=60_000)) as (channel, peer):
            await _call(peer, 'c-1')
            await peer.send(Heartbeat)
            await channel.next()
            reply = await peer.until(ToolReply)

        assert (reply.call_id, reply.is_error) == ('c-1', True)

    @pytest.mark.parametrize(('tools', 'most'), [(_Tools(), 2), (None, 0)], ids=['too-many', 'no-service'])
    async def test_a_call_nobody_may_make_ends_the_conversation(self, tools: _Tools | None, most: int) -> None:
        with pytest.raises(ProtocolViolation, match='tool call'):
            async with _running(tools, TransportPolicy(max_tool_calls=max(most, 1))) as (channel, peer):
                for number in range(most + 1):
                    await _call(peer, f'c-{number}')
                await channel.next()

        assert tools is None or tools.cancelled == [call.call_id for call in tools.asked]

    async def test_leaving_the_conversation_cancels_the_open_calls(self) -> None:
        tools = _Tools()
        async with _running(tools) as (channel, peer):
            await _call(peer, 'c-1')
            await peer.send(Heartbeat)
            await channel.next()
            await poll_responsive(lambda: tools.asked, label='the call reaches the service')

        assert tools.cancelled == ['c-1']
