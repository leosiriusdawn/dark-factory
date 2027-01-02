"""An ``AgentTransport`` with everything around it in this process, for the cases real processes are too slow for.

The journal, the result store, the project's two repositories and git's ssh
transport are real. A worker's first connection is played by
``ScriptedWorker``, which keeps the attempt in a real spool and only makes the
agent's run up; every later connection is served by the real ``AgentWorker``
over that spool. All connections pass a ``FrameRelay``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import subprocess
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, TypeAlias

import pytest
import pytest_asyncio
from _agent_attempt_fakes import CHARGE, WORKER, workspace_ready
from _agent_frame_relay import Ends, FrameFault, FrameRelay
from _agent_worker_peer import (
    WorkerHost,
    input_objects,
    receive_files,
    review_manifest,
    seal_review,
    worker_host,
)
from _fake_ssh import FakeSsh, install_fake_ssh
from _markup_records import declared_residue_record
from _poll_responsive import poll_responsive

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    EffectBegun,
    EffectReported,
    HostBinding,
    Owner,
    ResultSealed,
    ResultStored,
    StartConfirmed,
    StartIntended,
)
from orchestrator.agent_bootstrap import AgentHostProof, AgentHostRefused
from orchestrator.agent_collection import ResultStore
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_host_readiness import AgentHostReport, Finding, Requirement
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_hosts import AgentHost, AgentHostTarget
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    Acknowledge,
    Cancel,
    Chunk,
    Collect,
    Frame,
    Heartbeat,
    InputManifest,
    Inspect,
    Phase,
    Prepare,
    ProcessState,
    Progress,
    ProtocolViolation,
    Ready,
    Received,
    RequestRef,
    Seal,
    Side,
    Start,
    Started,
    Status,
    ToolCall,
    ToolMethod,
    ToolReply,
    TransportPolicy,
    pins_of,
    protocol_identity,
)
from orchestrator.agent_supervision import seal_unlaunched
from orchestrator.agent_transcripts import transcript_output
from orchestrator.agent_transport import AgentTransport, RemoteWork
from orchestrator.agent_worker import AgentWorker
from orchestrator.agent_worker_profiles import WorkerProfile, profile_named
from orchestrator.agent_worker_ssh import WorkerLost
from orchestrator.agent_worker_store import StoredAttempt, WorkerStore
from orchestrator.deployed_sha import DeployedSha
from orchestrator.gate_deployment import run_captured
from orchestrator.mcp.markup_outbox import OutboxEntry

__all__ = [
    'CREDENTIAL', 'OUTBOX_ENTRY', 'VERDICT', 'WORKER_IDENTITY', 'ScriptedWorker', 'TransportRig', 'review_files',
    'review_left_stored', 'rig', 'worker_host',
]

Preflight: TypeAlias = Callable[[AgentHostTarget], Awaitable[AgentHostProof]]

CREDENTIAL = 'sk-ant-oat01-the-credential-of-this-run'
VERDICT = b'{"role": "reviewer_comprehensive", "verdict": "PASS"}'
OUTBOX_ENTRY = 'markup_outbox/verdict-tools/1.json'
WORKER_IDENTITY = WORKER.model_copy(update={'machine_id': 'a' * 32})


def review_files(spec: AgentAttemptSpec) -> dict[str, bytes]:
    """What a review that called a tool, submitted a verdict and leaked markup leaves, by output path."""
    turn = {'type': 'assistant', 'message': {
        'role': 'assistant', 'content': [{'type': 'tool_use', 'id': 't', 'name': 'Read', 'input': {}}]}}
    leaked = OutboxEntry(
        Path('/srv/work/lane'), spec.identity.task_id, declared_residue_record('the leaked payload', 'parameter'))
    return {
        'verdict/reviewer_comprehensive.json': VERDICT,
        transcript_output(str(spec.launch.session_id)): (json.dumps(turn).encode() + b'\n') * 8,
        OUTBOX_ENTRY: leaked.to_json().encode(),
    }


async def review_left_stored(
    ledger: AgentLedger, results: Path, spec: AgentAttemptSpec, host: HostBinding,
    *effects: EffectBegun | EffectReported,
) -> AttemptRecord:
    """*spec*'s review on *host*, whose result arrived in *results* before its workflow died.

    *effects* is what its tool calls did, as far as the journal was told.
    """
    store, files = ResultStore(results), review_files(spec)
    record = await ledger.acquire(spec, host, slots=99, charge=CHARGE)
    worker = WORKER.model_copy(update={'machine_id': host.machine_id, 'principal': host.principal})
    sealed = review_manifest(spec, files)
    for event in (
        workspace_ready(record, worker=worker, input_digest=record.pins.input_digest), StartIntended(),
        StartConfirmed(), *effects, ResultSealed.of(sealed),
    ):
        record = (await ledger.apply(record.ref, event, by=Owner.WORKFLOW)).record
    receive_files(store.accept(record, sealed), sealed, files)
    stored = ResultStored(manifest_digest=sealed.content_digest(), location=str(store.finish(record).directory))
    return (await ledger.apply(record.ref, stored, by=Owner.WORKFLOW)).record


class ScriptedWorker:
    """Serves an attempt's first connection as a worker whose agent does what the test says.

    What it runs goes on when the connection is lost, as a real worker's does.
    """

    def __init__(self, spool: Path) -> None:
        self.identity = WORKER_IDENTITY
        self.refuses: str | None = None
        """Why it cannot run the attempt, which it says instead of getting ready."""
        self.refuses_start: str | None = None
        self.leaves: Callable[[AgentAttemptSpec], Mapping[str, bytes]] = review_files
        """The files the agent leaves, by output path."""
        self.sealed_as: Mapping[str, Any] = {}
        """What the seal says instead of a clean success, e.g. ``outcome``, ``head_sha`` or ``omissions``."""
        self.tool_calls: Sequence[tuple[str, str, Mapping[str, Any]]] = ()
        """The server, tool and arguments of each call the agent makes, as ``call-1`` and so on."""
        self.calls_at_once = False
        """Whether the agent makes its calls together and waits for no reply, instead of one after another."""
        self.replies: dict[str, ToolReply] = {}
        """What the controller answered, by call id."""
        self.finishes = asyncio.Event()
        """The agent ends once this is set; it is, unless the test clears it."""
        self.finishes.set()
        self.heeds_cancel = True
        self.credential: str | None = None
        self.attempt: StoredAttempt | None = None
        self._store = WorkerStore(spool)
        self._stream: FrameStream | None = None
        self._run: asyncio.Task[None] | None = None
        self._heard = asyncio.Condition()
        """Notified of every reply, and of the end of the connection."""
        self._is_connected = False

    async def serve(self, stream: FrameStream) -> None:
        self._stream, self._is_connected = stream, True
        with contextlib.suppress(ConnectionError, ProtocolViolation):
            while (received := await stream.receive()) is not None:
                await self._act_on(received)
        async with self._heard:
            self._is_connected = False
            self._heard.notify_all()

    async def say(self, kind: type[Frame], **fields: Any) -> None:
        """Send a frame, if the connection is still there."""
        assert self._stream is not None
        with contextlib.suppress(ConnectionError, ProtocolViolation):
            await self._stream.send(kind, **fields)

    async def end(self) -> None:
        self.finishes.set()
        if self._run is not None:
            await self._run

    async def _act_on(self, received: Received) -> None:
        match received.frame:
            case Prepare(spec=spec):
                self.attempt = self._store.admit(spec)
            case Inspect():
                await self._report(received.frame.request)
            case Chunk() as chunk if self.attempt is not None:
                await self._take_input(self.attempt, chunk, received.payload)
            case Start(credential=credential) if self.attempt is not None:
                self.credential = credential.get_secret_value()
                self._run = asyncio.create_task(self._run_agent(self.attempt))
            case Cancel(reason=reason) if self.attempt is not None:
                self.attempt.request_cancel(reason)
            case Collect() if self.attempt is not None:
                await self._hand_over(self.attempt)
            case Acknowledge(manifest_digest=digest, stored_at=stored_at) if self.attempt is not None:
                self.attempt.acknowledge(digest, stored_at)
                await self._report(received.frame.request)
            case ToolReply() as reply:
                async with self._heard:
                    self.replies[reply.call_id] = reply
                    self._heard.notify_all()

    async def _take_input(self, attempt: StoredAttempt, chunk: Chunk, data: bytes) -> None:
        pins = pins_of(attempt.spec())
        if chunk.object_sha256 == pins.input_digest:
            attempt.expect_inputs(InputManifest.from_object(data, chunk.object_sha256, TransportPolicy()))
        else:
            attempt.inputs.add(chunk.object_sha256, chunk.offset, data)
        if attempt.inputs.missing():
            return
        if self.refuses is not None:
            return await self._seal_unlaunched(attempt, self.refuses)
        attempt.advance(Phase.READY)
        await self.say(
            Ready, worker=self.identity, spec_digest=attempt.spec().content_digest(), input_digest=pins.input_digest)

    async def _run_agent(self, attempt: StoredAttempt) -> None:
        if self.refuses_start is not None:
            return await self._seal_unlaunched(attempt, self.refuses_start)
        with attempt.supervision():
            attempt.advance(Phase.STARTING)
            attempt.advance(Phase.RUNNING)
            await self.say(Started, started_at=datetime.now(UTC))
            await self.say(Heartbeat)
            await self.say(
                Progress, process=ProcessState.RUNNING, transcript_turns=2, transcript_at=datetime.now(UTC))
            await self._call_tools()
            await poll_responsive(
                lambda: self.finishes.is_set() or self.heeds_cancel and attempt.record().cancel_reason,
                label='the agent to end')
            sealed = seal_review(attempt, self.leaves(attempt.spec()), **self.sealed_as)
        await self.say(Seal, manifest=sealed)

    async def _call_tools(self) -> None:
        for number, (server, tool, arguments) in enumerate(self.tool_calls, start=1):
            call_id = f'call-{number}'
            await self.say(
                ToolCall, call_id=call_id, server=server, method=ToolMethod.CALL, tool=tool, arguments=dict(arguments))
            if not self.calls_at_once:
                async with self._heard:
                    await self._heard.wait_for(lambda awaited=call_id: awaited in self.replies or not self._is_connected)

    async def _seal_unlaunched(self, attempt: StoredAttempt, reason: str) -> None:
        seal_unlaunched(attempt, reason, boot_id=self.identity.boot_id)
        await self.say(Seal, manifest=attempt.manifest())

    async def _hand_over(self, attempt: StoredAttempt) -> None:
        manifest = attempt.manifest()
        await self.say(Seal, manifest=manifest)
        assert self._stream is not None
        with contextlib.suppress(ConnectionError, ProtocolViolation):
            for sha256, path in {entry.sha256: entry.path for entry in manifest.outputs}.items():
                await self._stream.send_object(sha256, attempt.outputs_dir / path)

    async def _report(self, request: RequestRef) -> None:
        attempt = self._store.find(request)
        held = None if attempt is None else attempt.record()
        phase = Phase.NEW if held is None else held.phase
        await self.say(
            Status, worker=self.identity, phase=phase, observed_at=datetime.now(UTC),
            process=ProcessState.EXITED if phase in ONCE_SEALED else ProcessState.NOT_STARTED,
            spec_digest=held and held.spec_digest, manifest_digest=held and held.manifest_digest)


@dataclass
class TransportRig:
    host: WorkerHost
    ssh: FakeSsh
    repository: Path
    """The bare repository of the project on the host."""
    ledger: AgentLedger
    refuses_preflight: bool = False
    unreachable: str | None = None
    """What ssh says instead of connecting."""
    last_words: str = ''
    """What ssh adds when a connection is lost."""
    faults: dict[int, tuple[FrameFault, ...]] = field(default_factory=dict)
    """What goes wrong on the first connection (0), the second and so on."""
    seen: list[tuple[str, AttemptState]] = field(default_factory=list)
    """What left this workstation, in order, with the state the journal had when it did; no heartbeats."""
    connections: int = 0
    arrived: list[dict[Path, int]] = field(default_factory=list)
    """What ``objects`` held when each connection was opened."""
    spec: AgentAttemptSpec = field(init=False)

    def __post_init__(self) -> None:
        self.worker = ScriptedWorker(self.spool)

    @property
    def spool(self) -> Path:
        return self.host.root / 'spool'

    @property
    def results(self) -> Path:
        return self.host.root / 'results'

    def objects(self) -> dict[Path, int]:
        """The files of the results on this workstation, without the manifests, each with its inode."""
        return {
            path: path.stat().st_ino for path in self.results.rglob('*')
            if path.is_file() and path.name != 'manifest.json'}

    @property
    def ref(self) -> RequestRef:
        return RequestRef.of(self.spec)

    @property
    def target(self) -> AgentHostTarget:
        host = AgentHost.model_validate({
            'ssh_host': 'box', 'host_key': 'ssh-ed25519 AAAA', 'machine_id': WORKER_IDENTITY.machine_id,
            'principal': WORKER_IDENTITY.principal, 'worker_root': '/srv/work', 'gate_root': '/srv/gate',
            'min_free_disk_gib': 1, 'approved_files': '/srv/approved',
            'projects': {'dark_factory': {
                'git_target': str(self.repository), 'roles': ['reviewer_comprehensive'], 'slots': 1,
            }},
        })
        return AgentHostTarget(name='box', host=host, project_id='dark_factory', grant=host.projects['dark_factory'])

    async def leased(self, **spec: Any) -> RemoteWork:
        """A review that holds a fresh lease on the host."""
        inputs = AttemptInputs(*input_objects())
        self.spec = self.host.checkouts.spec(inputs=inputs.manifest, **spec)
        await self.ledger.acquire(self.spec, host_binding(self.target), slots=1, charge=CHARGE)
        return RemoteWork(spec=self.spec, inputs=inputs, target=self.target)

    def transport(
        self, *, preflight: Preflight | None = None, find_profile: Callable[[str], WorkerProfile] = profile_named,
        knows_its_commit: bool = True,
    ) -> AgentTransport:
        """A new one over the same files, as after a restart."""
        return AgentTransport(
            self.ledger, ResultStore(self.results, find_profile=find_profile),
            project_root=self.host.checkouts.controller,
            preflight=(preflight or self._preflight) if knows_its_commit else None, connect=self._connect, run_command=self._run_command)

    async def record(self) -> AttemptRecord:
        return await self.ledger.attempt(self.ref)

    async def journaled(self, holds: Callable[[AttemptRecord], object]) -> AttemptRecord:
        """The attempt's record once *holds* is true of it."""
        reading: asyncio.Task[AttemptRecord] | None = None

        def look() -> AttemptRecord | None:
            """The journal is read off the loop, so one look starts a reading and a later one takes it."""
            nonlocal reading
            if reading is None:
                reading = asyncio.create_task(self.record())
            if not reading.done():
                return None
            record, reading = reading.result(), None
            return record if holds(record) else None

        record = await poll_responsive(look, label='the journal to say so')
        assert record is not None
        return record

    def spooled(self) -> StoredAttempt | None:
        return WorkerStore(self.spool).find(self.ref)

    def phase(self) -> Phase | None:
        attempt = self.spooled()
        return None if attempt is None else attempt.record().phase

    def host_refs(self) -> list[str]:
        """The private refs on the host."""
        listed = subprocess.run(
            ['git', '--git-dir', str(self.repository), 'for-each-ref', '--format=%(refname)', 'refs/df-agent'],
            capture_output=True, text=True, check=True)
        return listed.stdout.split()

    def kinds(self) -> list[str]:
        return [what for what, _ in self.seen]

    async def host_failures(self) -> int:
        """How many failures in a row the journal holds against the host."""
        return sum(health.failures for health in (await self.ledger.snapshot()).hosts)

    async def _note(self, what: str) -> None:
        self.seen.append((what, (await self.record()).state))

    async def _preflight(self, target: AgentHostTarget) -> AgentHostProof:
        await self._note('preflight')
        report = AgentHostReport(
            target=target, deployed=DeployedSha(WORKER_IDENTITY.factory_sha, indeterminate=False, dirty_wire_path=False),
            gate_checkout='/srv/gate/a', gate_built=False, own_protocol=protocol_identity(),
            host_protocol=protocol_identity(), observed_at=datetime.now(UTC),
            findings=tuple(
                Finding(requirement, met=not self.refuses_preflight, observed='as observed', required='as required')
                for requirement in Requirement))
        if self.refuses_preflight:
            raise AgentHostRefused(report)
        return AgentHostProof(
            report=report, worker=WORKER_IDENTITY, protocol=protocol_identity(), gate_python='/srv/gate/a/python')

    async def _run_command(self, argv: list[str], *, cwd: str | Path | None = None) -> tuple[int, str, str]:
        if 'push' in argv or argv[0] == 'ssh':
            await self._note('refs' if 'push' in argv else 'ssh')
        return await run_captured(argv, cwd=cwd)

    async def _observe(self, sender: Side, frame: Frame) -> None:
        if sender is Side.CONTROLLER and not isinstance(frame, Heartbeat):
            await self._note(frame.kind)

    @contextlib.asynccontextmanager
    async def _connect(
        self, host: HostBinding, factory_sha: str, policy: TransportPolicy,
    ) -> AsyncIterator[FrameStream]:
        assert (host, factory_sha) == (host_binding(self.target), WORKER_IDENTITY.factory_sha)
        number, self.connections = self.connections, self.connections + 1
        self.arrived.append(self.objects())
        if self.unreachable is not None:
            raise WorkerLost(self.unreachable)
        near, near_relay = socket.socketpair()
        far_relay, far = socket.socketpair()
        ours = FrameStream(*await asyncio.open_connection(sock=near), side=Side.CONTROLLER, policy=policy)
        theirs = FrameStream(*await asyncio.open_connection(sock=far), side=Side.WORKER, policy=policy)
        relaying = asyncio.create_task(FrameRelay(self.faults.get(number, ()), observe=self._observe).run(
            Ends(*await asyncio.open_connection(sock=near_relay)), Ends(*await asyncio.open_connection(sock=far_relay))))
        serving = asyncio.create_task(self._serve(number, theirs))
        try:
            yield ours
        except ConnectionError as lost:
            raise WorkerLost(f'{lost}; {self.last_words}') from lost
        finally:
            await ours.close()
            await asyncio.gather(relaying, serving)

    async def _serve(self, number: int, stream: FrameStream) -> None:
        if number == 0:
            await self.worker.serve(stream)
            await stream.close()
        else:
            await AgentWorker(
                stream, WorkerStore(self.spool), repository=self.repository, identity=self.worker.identity).serve()


@pytest_asyncio.fixture
async def rig(worker_host: WorkerHost, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[TransportRig]:
    root = worker_host.root
    repository = root / 'host-project.git'
    subprocess.run(['git', 'init', '-q', '--bare', str(repository)], check=True)
    built = TransportRig(
        host=worker_host, ssh=install_fake_ssh(root / 'ssh', monkeypatch),
        repository=repository,
        ledger=AgentLedger(root / 'agent_attempts.db'))
    yield built
    await built.worker.end()
