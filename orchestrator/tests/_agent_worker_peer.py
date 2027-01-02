"""What an agent worker's tests put around it: the controller's half of the conversation, and the worker's machine."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import hashlib
import socket
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, TypeVar

import pytest
from _agent_attempt_fakes import WORKER, manifest, sealed_as, stored_in
from _git_fixtures import RepoSeed, seed_repo
from _scene_git import git
from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.testing_sandbox import fake_sandbox_probes

from orchestrator.agent_attempt_state import AttemptRecord
from orchestrator.agent_collection import CollectedAttempt, ResultStore
from orchestrator.agent_execution import AgentAttemptSpec, AttemptIdentity, LaunchInputs, RemotePins
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_object_staging import ObjectStaging
from orchestrator.agent_protocol import (
    Chunk,
    Collect,
    Frame,
    FrameBase,
    Heartbeat,
    InputEntry,
    InputKind,
    InputManifest,
    Inspect,
    Omission,
    OutputEntry,
    OutputKind,
    Phase,
    Prepare,
    Received,
    RequestRef,
    Seal,
    SealedManifest,
    Side,
    Start,
    Status,
    TransportPolicy,
    pins_of,
    protocol_identity,
)
from orchestrator.agent_supervision import HostProcesses
from orchestrator.agent_worker import AgentWorker
from orchestrator.agent_worker_profiles import WorkerProfile, profile_for, profile_named
from orchestrator.agent_worker_store import StoredAttempt, WorkerStore
from orchestrator.agent_workspace import AgentWorkspace
from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.codex_login import CodexAuth
from orchestrator.agents.roles import REVIEWER_COMPREHENSIVE, AgentRole
from orchestrator.session_mcp_registration import required_session_servers

__all__ = [
    'NO_INPUTS', 'PLAN_TEXT', 'RELAYING_REVIEWER', 'Checkouts', 'Controller', 'InProcessWorker', 'Peer', 'WorkerHost', 'connected_streams',
    'input_objects', 'receive_files', 'relaying_profile_for', 'review_manifest', 'review_spec', 'seal_review',
    'stored_review', 'worker_host',
]

NO_INPUTS = InputManifest(entries=())
NO_OBJECTS: Mapping[str, bytes] = MappingProxyType({})
PLAN_TEXT = '{"steps": []}'

RELAYING_REVIEWER = dataclasses.replace(profile_named('reviewer'), role=dataclasses.replace(
    REVIEWER_COMPREHENSIVE, mcp_families=REVIEWER_COMPREHENSIVE.mcp_families | {'orchestrator'},
    allowed_tools=[
        *REVIEWER_COMPREHENSIVE.allowed_tools, 'mcp__fused-memory__search', 'mcp__fused-memory__update_task',
        'mcp__fused-memory__submit_task', 'mcp__escalation__escalate_info',
    ]))
"""A reviewer that also uses central tools, so whole attempts with a tool bridge can be run and delivered."""

_F = TypeVar('_F', bound=FrameBase)


def relaying_profile_for(spec: AgentAttemptSpec) -> WorkerProfile:
    """``profile_for`` of a worker that knows only ``RELAYING_REVIEWER``."""
    RELAYING_REVIEWER.check(spec)
    return RELAYING_REVIEWER


def review_spec(
    *,
    request_id: uuid.UUID | None = None,
    generation: int = 1,
    task_id: str = '42',
    role: str = REVIEWER_COMPREHENSIVE.name,
    role_policy: AgentRole = REVIEWER_COMPREHENSIVE,
    profile: str = 'reviewer',
    factory_sha: str = 'a' * 40,
    base_sha: str = 'b' * 40,
    tip_sha: str = 'c' * 40,
    inputs: InputManifest = NO_INPUTS,
    sandboxed: bool = True,
    billing: BillingMode | None = BillingMode.POOL,
    **launch: Any,
) -> AgentAttemptSpec:
    """The pinned spec of one review, as ``TaskWorkflow._invoke_session`` launches *role_policy*."""
    return AgentAttemptSpec(
        identity=AttemptIdentity(
            request_id=request_id or uuid.uuid4(), project_id='dark_factory', task_id=task_id,
            claimant=f'run-1/{task_id}-abcd1234/pid=7', role=role,
        ),
        launch=LaunchInputs(**{
            'prompt': 'Review this diff.', 'system_prompt': role_policy.system_prompt, 'output_schema': None,
            'claude_md_in_system_prompt': False, 'backend': Backend.CLAUDE, 'model': role_policy.default_model,
            'effort': 'high', 'codex_auth': CodexAuth.ANY, 'max_turns': role_policy.default_max_turns,
            'max_budget_usd': role_policy.default_budget, 'timeout_seconds': 600.0, 'startup_grace_secs': 120.0,
            'server_error_startup_grace_secs': 600.0, 'working_idle_secs': 900.0, 'absolute_cap_secs': 3600.0,
            'session_id': str(uuid.uuid4()), 'resume_session_id': None,
            'allowed_tools': tuple(role_policy.allowed_tools),
            'disallowed_tools': tuple(role_policy.disallowed_tools),
            'strict_mcp_config': True,
            'required_mcp_servers': required_session_servers(role_policy),
            'spawn_env': {'CLAUDE_SPAWN_ROLE': role_policy.name, 'CLAUDE_SPAWN_TASK_ID': task_id},
            **launch,
        }),
        sandboxed=sandboxed, billing=billing,
        pins=RemotePins(
            protocol=protocol_identity(), profile=profile, generation=generation, factory_sha=factory_sha,
            base_sha=base_sha, tip_sha=tip_sha, input_digest=inputs.content_digest(),
        ),
    )


@contextlib.asynccontextmanager
async def connected_streams(policy: TransportPolicy | None = None) -> AsyncIterator[tuple[FrameStream, FrameStream]]:
    """A controller's stream and a worker's stream, each the other's peer."""
    policy = policy or TransportPolicy()
    ours, theirs = socket.socketpair()
    controller = FrameStream(*await asyncio.open_connection(sock=ours), side=Side.CONTROLLER, policy=policy)
    worker = FrameStream(*await asyncio.open_connection(sock=theirs), side=Side.WORKER, policy=policy)
    try:
        yield controller, worker
    finally:
        await controller.close()
        await worker.close()


def input_objects(plan: str = PLAN_TEXT, iterations: str = '') -> tuple[InputManifest, dict[str, bytes]]:
    """The manifest of a task's two files, and their bytes by digest."""
    texts = {InputKind.PLAN: plan.encode(), InputKind.ITERATIONS: iterations.encode()}
    entries = tuple(
        InputEntry(kind=kind, size=len(data), sha256=hashlib.sha256(data).hexdigest()) for kind, data in texts.items())
    return InputManifest(entries=entries), {hashlib.sha256(data).hexdigest(): data for data in texts.values()}


class Peer:
    """One side of a conversation about *spec*, played by a test, and every frame the other side sent it."""

    def __init__(self, stream: FrameStream, spec: AgentAttemptSpec) -> None:
        self.stream = stream
        self.spec = spec
        self.request = RequestRef.of(spec)
        self.received: list[Received] = []

    async def send(self, kind: type[Frame], *, payload: bytes = b'', **fields: Any) -> None:
        await self.stream.send(kind, request=self.request, payload=payload, **fields)

    async def until(self, kind: type[_F]) -> _F:
        """The other side's next *kind* frame; the frames before it are kept in ``received``."""
        while (received := await self.stream.receive()) is not None:
            self.received.append(received)
            if isinstance(received.frame, kind):
                return received.frame
        raise AssertionError(f'the peer hung up after {self.kinds()} without a {kind.__name__}')

    def kinds(self) -> list[str]:
        """What the other side said, in order, without its heartbeats."""
        return [r.frame.kind for r in self.received if not isinstance(r.frame, Heartbeat)]


class Controller(Peer):
    """The controller's moves on one connection."""

    async def prepare(self, manifest: InputManifest = NO_INPUTS, objects: Mapping[str, bytes] = NO_OBJECTS) -> None:
        await self.send(Prepare, spec=self.spec)
        await self.send_inputs(manifest, objects)

    async def send_inputs(self, manifest: InputManifest, objects: Mapping[str, bytes]) -> None:
        await self.send(
            Chunk, object_sha256=manifest.content_digest(), offset=0, payload=manifest.canonical_json())
        for sha256, data in objects.items():
            if data:
                await self.send(Chunk, object_sha256=sha256, offset=0, payload=data)

    async def ask(self) -> Status:
        await self.send(Inspect)
        return await self.until(Status)

    async def start(self, credential: str) -> None:
        await self.send(Start, spec_digest=self.spec.content_digest(), credential=credential)

    async def collect(self) -> tuple[SealedManifest, dict[str, bytes]]:
        """The sealed manifest and the bytes of every file it names, each checked against its digest."""
        await self.send(Collect)
        manifest = (await self.until(Seal)).manifest
        sizes = {entry.sha256: entry.size for entry in manifest.outputs}
        objects = {sha256: bytearray() for sha256 in sizes}
        while any(len(objects[sha256]) < size for sha256, size in sizes.items()):
            chunk = await self.until(Chunk)
            assert chunk.offset == len(objects[chunk.object_sha256])
            objects[chunk.object_sha256] += self.received[-1].payload
        for sha256, data in objects.items():
            assert hashlib.sha256(data).hexdigest() == sha256
        return manifest, {entry.path: bytes(objects[entry.sha256]) for entry in manifest.outputs}


def review_manifest(
    spec: AgentAttemptSpec, files: Mapping[str, bytes], *, omissions: tuple[Omission, ...] = (), **overrides: Any,
) -> SealedManifest:
    """What *spec*'s review is sealed as when it leaves *files*, by an output path that starts with its kind."""
    pins = pins_of(spec)
    omitted = {omission.kind for omission in omissions}
    return manifest(RequestRef.of(spec), **{
        'input_digest': pins.input_digest, 'base_sha': pins.base_sha, 'head_sha': pins.tip_sha,
        'outputs': tuple(
            OutputEntry(
                kind=OutputKind(path.split('/')[0]), path=path, size=len(data),
                sha256=hashlib.sha256(data).hexdigest(), mode=0o600)
            for path, data in files.items()),
        'covered': tuple(sorted(profile_for(review_spec()).outputs - omitted)), 'omissions': omissions, **overrides,
    })


def seal_review(attempt: StoredAttempt, files: Mapping[str, bytes], **overrides: Any) -> SealedManifest:
    """Seal *attempt* in its spool as a review that left *files*; see ``review_manifest``."""
    for path, data in files.items():
        copy = attempt.outputs_dir / path
        copy.parent.mkdir(parents=True, exist_ok=True)
        copy.write_bytes(data)
    sealed = review_manifest(attempt.spec(), files, **overrides)
    attempt.seal(sealed)
    return sealed


def receive_files(staging: ObjectStaging, sealed: SealedManifest, files: Mapping[str, bytes]) -> None:
    """Put those of *sealed*'s outputs that *files* holds, by path, into *staging*."""
    for entry in sealed.outputs:
        if entry.size and entry.path in files:
            staging.add(entry.sha256, 0, files[entry.path])


def stored_review(
    root: Path, spec: AgentAttemptSpec, files: Mapping[str, bytes], **overrides: Any,
) -> tuple[AttemptRecord, CollectedAttempt]:
    """The record and the result of *spec*'s review, stored under *root*; see ``review_manifest``."""
    store, sealed = ResultStore(root), review_manifest(spec, files, **overrides)
    record = sealed_as(sealed, spec)
    receive_files(store.accept(record, sealed), sealed, files)
    result = store.finish(record)
    return stored_in(result.directory, record), result


@dataclass(frozen=True)
class Checkouts:
    """The controller's repository and the clone a worker owns, with the two commits a review is about."""

    controller: Path
    worker: Path
    base: str
    tip: str

    @classmethod
    def seed(cls, root: Path) -> Checkouts:
        controller = seed_repo(root / 'controller', RepoSeed(files=(('lib.py', 'x = 1\n'),), message='base'))
        base = git(controller, 'rev-parse', 'HEAD')
        (controller / 'lib.py').write_text('x = 2\n')
        git(controller, 'commit', '-qam', 'the change under review')
        worker = root / 'worker-repository'
        git(controller, 'clone', '-q', str(controller), str(worker))
        return cls(controller, worker, base=base, tip=git(controller, 'rev-parse', 'HEAD'))

    def spec(self, **overrides: Any) -> AgentAttemptSpec:
        return review_spec(**{'base_sha': self.base, 'tip_sha': self.tip, **overrides})


@dataclass(frozen=True)
class WorkerHost:
    """A worker's machine: its repository, a spool directory per attempt, and a sandbox that is always there."""

    root: Path
    checkouts: Checkouts

    def workspace(self, spec: AgentAttemptSpec, *, repository: Path | None = None) -> AgentWorkspace:
        directory = self.root / 'attempts' / str(spec.identity.request_id)
        directory.mkdir(parents=True, exist_ok=True)
        return AgentWorkspace(directory, repository or self.checkouts.worker, spec, profile_for(spec))

    async def created(self, **overrides: Any) -> AgentWorkspace:
        workspace = self.workspace(self.checkouts.spec(**overrides))
        await workspace.create(self.inputs())
        return workspace

    def inputs(self) -> dict[InputKind, Path]:
        plan, iterations = self.root / 'plan-object', self.root / 'iterations-object'
        plan.write_text(PLAN_TEXT)
        iterations.write_text('')
        return {InputKind.PLAN: plan, InputKind.ITERATIONS: iterations}

    def worktrees(self) -> list[str]:
        listed = git(self.checkouts.worker, 'worktree', 'list', '--porcelain')
        return [line.removeprefix('worktree ') for line in listed.splitlines() if line.startswith('worktree ')]

    def task_branches(self) -> list[str]:
        return git(
            self.checkouts.worker, 'for-each-ref', '--format=%(refname:short)', 'refs/heads/task').split()

    def in_lane(self, workspace: AgentWorkspace, *args: str) -> str:
        return git(self.checkouts.worker, '-C', str(workspace.worktree), *args)


@pytest.fixture
def worker_host(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> WorkerHost:
    home = tmp_path / 'home'
    home.mkdir()
    monkeypatch.setenv('HOME', str(home))
    sandbox_dispatch.set_backend('auto')
    fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
    return WorkerHost(tmp_path, Checkouts.seed(tmp_path))


class InProcessWorker:
    """A worker's machine whose real ``AgentWorker`` takes one connection after another over one spool."""

    def __init__(self, host: WorkerHost) -> None:
        self.host = host
        self.root = host.root / 'spool'
        self.find_profile: Callable[[AgentAttemptSpec], WorkerProfile] = profile_for
        self.processes = HostProcesses()
        self.served: bool | None = None
        """What the worker of the last connection to end answered for its part."""

    def attempt(self, spec: AgentAttemptSpec) -> StoredAttempt | None:
        return WorkerStore(self.root).find(RequestRef.of(spec))

    def sealed(self, spec: AgentAttemptSpec, files: Mapping[str, bytes], **overrides: Any) -> SealedManifest:
        """Have *spec*'s review in the spool, sealed with *files*, without running it."""
        return seal_review(WorkerStore(self.root).admit(spec), files, **overrides)

    def held(self, spec: AgentAttemptSpec) -> Phase | None:
        attempt = self.attempt(spec)
        return None if attempt is None else attempt.record().phase

    @contextlib.asynccontextmanager
    async def stream(self, policy: TransportPolicy | None = None) -> AsyncIterator[FrameStream]:
        """The controller's end of a new connection."""
        async with connected_streams(policy) as (ours, theirs):
            worker = AgentWorker(
                theirs, WorkerStore(self.root), repository=self.host.checkouts.worker, identity=WORKER,
                find_profile=self.find_profile, processes=self.processes)
            serving = asyncio.create_task(worker.serve())
            try:
                yield ours
            finally:
                await ours.close()
                self.served = await serving

    @contextlib.asynccontextmanager
    async def connection(
        self, spec: AgentAttemptSpec, policy: TransportPolicy | None = None,
    ) -> AsyncIterator[Controller]:
        async with self.stream(policy) as ours:
            yield Controller(ours, spec)
