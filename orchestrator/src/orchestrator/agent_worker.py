"""The worker's half of a conversation about one attempt (``plans/remote-agent-workers-prd.md`` §3, §4).

One process serves one connection. It acts on the attempt only through the
spool (``agent_worker_store.py``), so any later process can carry on with it,
and it keeps no second copy of how far the attempt has got.

A frame this side cannot accept ends the connection with a ``Fault``. An
attempt it understands but cannot run is sealed as ``NotLaunched`` instead,
which tells the controller it may run it elsewhere.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import functools
import logging
import os
import pwd
import signal
import sys
from collections.abc import Awaitable, Callable, Coroutine, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Final

from shared.cgroup_placement import CgroupPlacement
from shared.proc_group import unified_cgroup_path
from shared.process_identity import capture

from orchestrator.agent_cgroups import worker_placement
from orchestrator.agent_execution import AgentAttemptSpec, AttemptUnresolved
from orchestrator.agent_frame_stream import FrameStream, open_pipes
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    Acknowledge,
    Cancel,
    Chunk,
    Collect,
    FaultCode,
    Heartbeat,
    InputManifest,
    Inspect,
    Phase,
    Prepare,
    ProcessState,
    Progress,
    ProtocolViolation,
    Ready,
    Reap,
    Received,
    Seal,
    SealedManifest,
    Side,
    Start,
    Started,
    Status,
    TransportPolicy,
    WorkerIdentity,
    pins_of,
)
from orchestrator.agent_supervision import (
    AttemptSupervisor,
    HostProcesses,
    seal_unlaunched,
    settle_abandoned,
)
from orchestrator.agent_worker_profiles import ProfileRefused, WorkerProfile, profile_for
from orchestrator.agent_worker_store import (
    StoredAttempt,
    SupervisedElsewhere,
    WorkerStore,
    WrongPhase,
)
from orchestrator.agent_workspace import AgentWorkspace, WorkspaceRefused
from orchestrator.deployed_sha import checkout_head, resolve_code_checkout

__all__ = ['AgentWorker', 'main', 'worker_identity']

logger = logging.getLogger(__name__)

_PROCESS_IN: Final[Mapping[Phase, ProcessState]] = MappingProxyType({
    **dict.fromkeys((Phase.NEW, Phase.PREPARING, Phase.READY, Phase.STARTING), ProcessState.NOT_STARTED),
    Phase.RUNNING: ProcessState.RUNNING,
    **dict.fromkeys(ONCE_SEALED, ProcessState.EXITED),
})
"""What a phase says about the provider process. The sealed manifest says whether there ever was one."""
_UNDER_WAY: Final = (Phase.STARTING, Phase.RUNNING)
_SEAL_POLL_SECS: Final = 1.0


class AgentWorker:
    """Serves one connection, over *stream*, about one attempt in *store*."""

    def __init__(
        self, stream: FrameStream, store: WorkerStore, *, repository: Path, identity: WorkerIdentity,
        find_profile: Callable[[AgentAttemptSpec], WorkerProfile] = profile_for,
        processes: HostProcesses | None = None,
    ) -> None:
        """*find_profile* returns the profile a spec asks for, or raises ``ProfileRefused``."""
        self._stream = stream
        self._store = store
        self._repository = repository
        self._identity = identity
        self._find_profile = find_profile
        self._processes = processes or HostProcesses()
        self._attempt: StoredAttempt | None = None
        self._supervisor: AttemptSupervisor | None = None
        """What runs the attempt, if the start that counted came over this connection."""
        self._run: asyncio.Task[None] | None = None
        self._watch: asyncio.Task[None] | None = None
        """The look-out for the seal of an attempt that another process runs."""
        self._heard = True
        """Whether anybody still takes what this side says."""
        self._ended = asyncio.Event()
        self._failed = False
        """Whether this worker could not do its part, or cannot say what became of the attempt."""

    async def serve(self) -> bool:
        """Answer the peer until it is gone, then see an attempt started here to its seal.

        False if this side refused the peer, or cannot say what became of the attempt.
        """
        heartbeat = asyncio.create_task(self._or_hang_up(self._keep_alive()))
        try:
            try:
                accepted = await self._converse()
            finally:
                self._heard = False
                if self._run is not None:
                    await self._run
            return accepted and not self._failed
        finally:
            beside = [task for task in (heartbeat, self._watch) if task is not None]
            for task in beside:
                task.cancel()
            await asyncio.gather(*beside, return_exceptions=True)
            await self._stream.close()

    async def terminate(self, reason: str) -> None:
        """Stop what runs here, and end the conversation once its seal was sent."""
        if self._supervisor is not None:
            self._supervisor.stop(reason)
        if self._run is not None:
            await asyncio.wait({self._run})
        self._ended.set()

    async def _or_hang_up(self, work: Coroutine[Any, Any, None]) -> None:
        """Do *work* beside the conversation. If it fails, hang up: whoever asks again gets a new worker."""
        try:
            await work
        except Exception:
            logger.exception('this worker cannot go on')
            self._failed = True
            self._ended.set()

    async def _converse(self) -> bool:
        try:
            while (received := await self._next()) is not None:
                if self._supervisor is not None:
                    self._supervisor.renew_lease()
                await self._act_on(received)
        except ProtocolViolation as violation:
            logger.warning('the conversation is over: %s', violation)
            self._heard = False
            await self._stream.refuse(violation)
            return False
        except ConnectionError as lost:
            logger.warning('the controller is gone: %s', lost)
        return True

    async def _next(self) -> Received | None:
        """The peer's next frame, or None once either side has ended the conversation."""
        receiving = asyncio.create_task(self._stream.receive())
        ending = asyncio.create_task(self._ended.wait())
        try:
            await asyncio.wait({receiving, ending}, return_when=asyncio.FIRST_COMPLETED)
            return receiving.result() if receiving.done() else None
        finally:
            receiving.cancel()
            ending.cancel()
            await asyncio.gather(receiving, ending, return_exceptions=True)

    async def _keep_alive(self) -> None:
        while True:
            await asyncio.sleep(self._stream.policy.heartbeat_secs)
            if self._stream.exchange.request is not None:
                await self._tell(self._stream.send, Heartbeat)
            if self._stream.exchange.phase is Phase.RUNNING:
                await self._report_progress()

    async def _tell(self, send: Callable[..., Awaitable[None]], *args: Any, **fields: Any) -> None:
        """Say something, if anybody still listens: a peer that is gone is not this attempt's problem."""
        if not self._heard or self._stream.exchange.phase is Phase.CLOSED:
            return
        try:
            await send(*args, **fields)
        except ConnectionError as lost:
            logger.warning('the controller no longer listens: %s', lost)
            self._heard = False

    async def _act_on(self, received: Received) -> None:
        match received.frame:
            case Prepare(spec=spec):
                await self._prepare(spec)
            case Chunk() as chunk:
                await self._take_input(chunk, received.payload)
            case Start(credential=credential):
                await self._start(credential.get_secret_value())
            case Cancel(reason=reason):
                await self._cancel(reason)
            case Inspect():
                await self._report_status()
            case Collect():
                await self._hand_over()
            case Acknowledge(manifest_digest=digest, stored_at=stored_at):
                await self._acknowledge(digest, stored_at)
            case Reap(manifest_digest=digest):
                await self._reap(digest)
            case _:
                pass  # A heartbeat, a fault, or a reply to a tool call this worker never makes.

    # --- Before a start ---

    async def _prepare(self, spec: AgentAttemptSpec) -> None:
        wanted = pins_of(spec).factory_sha
        if wanted != self._identity.factory_sha:
            raise ProtocolViolation(
                FaultCode.MISMATCHED_IDENTITY,
                f'factory_sha is {wanted}, but this worker runs {self._identity.factory_sha}')
        self._attempt = attempt = await asyncio.to_thread(self._store.admit, spec)
        try:
            self._workspace_of(attempt, spec)
        except (ProfileRefused, WorkspaceRefused) as refused:
            await self._refuse_launch(attempt, str(refused))

    def _workspace_of(self, attempt: StoredAttempt, spec: AgentAttemptSpec) -> AgentWorkspace:
        return AgentWorkspace(attempt.workspace_dir, self._repository, spec, self._find_profile(spec))

    async def _take_input(self, chunk: Chunk, data: bytes) -> None:
        attempt = await self._held()
        if attempt is None or (await asyncio.to_thread(attempt.record)).phase is not Phase.PREPARING:
            return  # It crossed the seal, or the Ready, of an attempt that no longer waits for it.
        spec = await asyncio.to_thread(attempt.spec)
        try:
            manifest = await asyncio.to_thread(self._keep_input, attempt, spec, chunk, data)
            if manifest is not None:
                await self._make_ready(attempt, spec, manifest)
        except ProfileRefused as refused:
            await self._refuse_launch(attempt, str(refused))
        except WrongPhase:
            # The same inputs on another connection came first.
            await self._report_status()

    def _keep_input(
        self, attempt: StoredAttempt, spec: AgentAttemptSpec, chunk: Chunk, data: bytes,
    ) -> InputManifest | None:
        """Keep *data*, and return the attempt's manifest once every object it names is there."""
        if chunk.object_sha256 == pins_of(spec).input_digest:
            manifest = InputManifest.from_object(data, chunk.object_sha256, self._stream.policy)
            self._find_profile(spec).check_inputs(manifest)
            attempt.expect_inputs(manifest)
        else:
            attempt.inputs.add(chunk.object_sha256, chunk.offset, data)
        return None if attempt.inputs.missing() else attempt.input_manifest()

    async def _make_ready(self, attempt: StoredAttempt, spec: AgentAttemptSpec, manifest: InputManifest) -> None:
        """Build the workspace and prove a launch could start in it, or seal the attempt as never launched.

        ``WrongPhase`` if it no longer waits for that, and then its workspace is not touched.
        """
        with attempt.supervision():
            if (phase := (await asyncio.to_thread(attempt.record)).phase) is not Phase.PREPARING:
                raise WrongPhase(phase, Phase.READY)
            try:
                await self._build_workspace(attempt, spec, manifest)
            except (ProfileRefused, WorkspaceRefused) as refused:
                return await self._refuse_launch(attempt, str(refused))
            await asyncio.to_thread(attempt.advance, Phase.READY)
        if (reason := (await asyncio.to_thread(attempt.record)).cancel_reason) is not None:
            return await self._cancel(reason)
        await self._tell(
            self._stream.send, Ready, worker=self._identity, spec_digest=spec.content_digest(),
            input_digest=manifest.content_digest())

    async def _build_workspace(self, attempt: StoredAttempt, spec: AgentAttemptSpec, manifest: InputManifest) -> None:
        """Make the workspace anew and try its launch, leaving out of it what an earlier try left."""
        workspace = self._workspace_of(attempt, spec)
        await workspace.remove()
        await workspace.create({
            entry.kind: await asyncio.to_thread(attempt.inputs.path_of, entry.sha256)
            for entry in manifest.entries
        })
        await workspace.prepare_launch()

    async def _refuse_launch(self, attempt: StoredAttempt, reason: str) -> None:
        await asyncio.to_thread(seal_unlaunched, attempt, reason, boot_id=self._identity.boot_id)
        await self._send_seal(attempt)

    # --- The run ---

    async def _start(self, credential: str) -> None:
        """Run the attempt beside this conversation, unless it was started before."""
        attempt = await self._held()
        if attempt is None or self._supervisor is not None:
            return await self._report_status()
        if (await asyncio.to_thread(attempt.record)).phase is not Phase.READY:
            return await self._report_status()
        spec = await asyncio.to_thread(attempt.spec)
        placement = await asyncio.to_thread(_own_placement, spec)
        if self._ended.is_set():
            return
        self._supervisor = AttemptSupervisor(
            attempt, self._workspace_of(attempt, spec), policy=self._stream.policy,
            placement=placement, boot_id=self._identity.boot_id, processes=self._processes,
        )
        self._run = asyncio.create_task(self._or_hang_up(self._supervise(self._supervisor, attempt, credential)))

    async def _supervise(self, supervisor: AttemptSupervisor, attempt: StoredAttempt, credential: str) -> None:
        try:
            await supervisor.run(credential, on_started=self._report_start)
        except (SupervisedElsewhere, WrongPhase):
            # A start on another connection came first.
            self._supervisor = None
            await self._report_status()
        else:
            await self._send_seal(attempt)

    async def _await_seal(self, attempt: StoredAttempt) -> None:
        """Send the seal of an attempt that another process runs, when it appears in the spool."""
        while (await asyncio.to_thread(attempt.record)).phase not in ONCE_SEALED:
            await asyncio.sleep(_SEAL_POLL_SECS)
            await self._settle_if_abandoned(attempt)
        await self._send_seal(attempt)

    async def _settle_if_abandoned(self, attempt: StoredAttempt) -> None:
        """Seal an attempt whose worker died; one that cannot be settled stays as far as it got."""
        if self._supervisor is not None:
            return
        if (await asyncio.to_thread(attempt.record)).phase not in _UNDER_WAY:
            return
        if await asyncio.to_thread(attempt.is_supervised):
            return
        spec = await asyncio.to_thread(attempt.spec)
        try:
            await settle_abandoned(
                attempt, self._workspace_of(attempt, spec), policy=self._stream.policy,
                boot_id=self._identity.boot_id, processes=self._processes)
        except SupervisedElsewhere:
            pass  # Another connection asked at the same moment, and settles it.
        except AttemptUnresolved as unresolved:
            logger.error('%s', unresolved)
            self._failed = True

    async def _report_start(self) -> None:
        await self._tell(self._stream.send, Started, started_at=datetime.now(UTC))

    async def _report_progress(self) -> None:
        attempt = await self._held()
        if attempt is None:
            return
        workspace = self._workspace_of(attempt, await asyncio.to_thread(attempt.spec))
        turns, written_at = await asyncio.to_thread(workspace.transcript_progress)
        with contextlib.suppress(ProtocolViolation):  # It was sealed while its transcript was read.
            await self._tell(
                self._stream.send, Progress, process=ProcessState.RUNNING, transcript_turns=turns,
                transcript_at=written_at)

    # --- After the seal ---

    async def _hand_over(self) -> None:
        """Send the sealed manifest and each file it names, once per distinct content."""
        attempt = await self._held()
        if attempt is None:
            return await self._report_status()
        manifest = await self._send_seal(attempt)
        for sha256, path in {entry.sha256: entry.path for entry in manifest.outputs}.items():
            await self._tell(self._stream.send_object, sha256, attempt.outputs_dir / path)

    async def _acknowledge(self, digest: str, stored_at: datetime) -> None:
        if (attempt := await self._held()) is not None:
            await asyncio.to_thread(attempt.acknowledge, digest, stored_at)
        await self._report_status()

    async def _reap(self, digest: str) -> None:
        if (attempt := await self._held()) is not None:
            try:
                await attempt.reap(digest, release=functools.partial(self._release, attempt))
            except (WorkspaceRefused, OSError) as failure:
                logger.error('attempt %s could not be reaped: %s', attempt.request.request_id, failure)
        await self._report_status()

    async def _release(self, attempt: StoredAttempt) -> None:
        """Drop what the attempt's workspace holds in the worker's repository."""
        try:
            workspace = self._workspace_of(attempt, await asyncio.to_thread(attempt.spec))
        except (ProfileRefused, WorkspaceRefused):
            return  # An attempt refused for its spec never had one.
        await workspace.remove()

    # --- At any time ---

    async def _cancel(self, reason: str) -> None:
        attempt = await self._held()
        if attempt is None:
            return await self._report_status()
        await asyncio.to_thread(attempt.request_cancel, reason)
        if self._supervisor is not None:
            self._supervisor.stop(reason)
        try:
            with attempt.supervision():
                held = await asyncio.to_thread(attempt.record)
                if held.phase in (Phase.PREPARING, Phase.READY):
                    return await self._refuse_launch(attempt, held.cancel_reason or reason)
        except SupervisedElsewhere:
            pass  # Whoever holds it looks for a request to cancel after this, and acts on it.
        await self._report_status()

    async def _held(self) -> StoredAttempt | None:
        """The attempt this conversation is about, once the spool has it."""
        request = self._stream.exchange.request
        if self._attempt is None and request is not None:
            self._attempt = await asyncio.to_thread(self._store.find, request)
        return self._attempt

    async def _report_status(self) -> None:
        """Tell where the attempt stands: the one place that says so, from what the spool holds now.

        One whose worker died is settled first, so nobody is told it runs when nothing runs it.
        """
        attempt = await self._held()
        if attempt is not None:
            await self._settle_if_abandoned(attempt)
        held = None if attempt is None else await asyncio.to_thread(attempt.record)
        phase = Phase.NEW if held is None else held.phase
        await self._tell(
            self._stream.send, Status, worker=self._identity, phase=phase, process=_PROCESS_IN[phase],
            observed_at=datetime.now(UTC),
            spec_digest=None if held is None else held.spec_digest,
            manifest_digest=None if held is None else held.manifest_digest,
        )
        if attempt is not None and phase in _UNDER_WAY and self._supervisor is None and self._watch is None:
            self._watch = asyncio.create_task(self._or_hang_up(self._await_seal(attempt)))

    async def _send_seal(self, attempt: StoredAttempt) -> SealedManifest:
        """Send the seal; a connection hears where the attempt stands before it hears its seal."""
        if self._stream.exchange.phase is Phase.NEW:
            await self._report_status()
        manifest = await asyncio.to_thread(attempt.manifest)
        await self._tell(self._stream.send, Seal, manifest=manifest)
        return manifest


def _own_placement(spec: AgentAttemptSpec) -> CgroupPlacement:
    """Where this process may measure *spec*'s attempt; the placement itself says so if that is nowhere."""
    own = unified_cgroup_path(Path('/proc/self/cgroup').read_text(encoding='utf-8'))
    return worker_placement(own or '', task_id=spec.identity.task_id, role=spec.identity.role)


def worker_identity(checkout: Path | None = None) -> WorkerIdentity:
    """This machine, login and boot, and the commit of *checkout*, by default the one this code is in.

    What cannot be read is an error, never a blank.
    """
    checkout = checkout or resolve_code_checkout()
    own = capture(os.getpid())
    if checkout is None or own is None:
        raise RuntimeError(f'cannot say who this worker is: checkout={checkout}, process={own}')
    return WorkerIdentity(
        machine_id=Path('/etc/machine-id').read_text(encoding='utf-8').strip(),
        principal=pwd.getpwuid(os.geteuid()).pw_name,
        boot_id=own.boot_id,
        factory_sha=checkout_head(checkout),
    )


async def _serve_stdio(
    args: argparse.Namespace, policy: TransportPolicy, checkout: Path | None, read_fd: int, write_fd: int,
) -> bool:
    stream = await open_pipes(read_fd, write_fd, side=Side.WORKER, policy=policy)
    worker = AgentWorker(
        stream, WorkerStore(args.root), repository=args.repository,
        identity=await asyncio.to_thread(worker_identity, checkout),
    )
    terminating: set[asyncio.Task[None]] = set()
    loop = asyncio.get_running_loop()
    # Handlers, not SIG_IGN, which every child would inherit.
    loop.add_signal_handler(signal.SIGTERM, lambda: terminating.add(
        loop.create_task(worker.terminate('the worker was ended with SIGTERM'))))
    loop.add_signal_handler(signal.SIGHUP, lambda: None)
    return await worker.serve()


def _claim_stdio() -> tuple[int, int]:
    """Keep the frame stream to this process: no child, and no stray print, can read or write it."""
    read_fd, write_fd = os.dup(0), os.dup(1)
    nothing = os.open(os.devnull, os.O_RDONLY)
    os.dup2(nothing, 0)
    os.close(nothing)
    os.dup2(2, 1)
    return read_fd, write_fd


def _absolute(path: str) -> Path:
    """*path* from this process's directory: git would read a relative one from its own repository."""
    return Path(path).resolve()


def main(argv: Sequence[str] | None = None, *, checkout: Path | None = None) -> int:
    """Serve one controller on stdin and stdout: 0 if all it asked for was settled, 1 if not."""
    parser = argparse.ArgumentParser(prog='orchestrator.agent_worker', description=main.__doc__)
    parser.add_argument('--root', type=_absolute, required=True, help='the private spool of this worker')
    parser.add_argument('--repository', type=_absolute, required=True, help="this worker's own clone of the project")
    parser.add_argument('--heartbeat-secs', type=float, default=TransportPolicy.heartbeat_secs)
    parser.add_argument('--lease-secs', type=float, default=TransportPolicy.lease_secs)
    args = parser.parse_args(argv)
    policy = TransportPolicy(heartbeat_secs=args.heartbeat_secs, lease_secs=args.lease_secs)
    # At INFO, claude_runner.py logs whole CLI outputs.
    logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
    return 0 if asyncio.run(_serve_stdio(args, policy, checkout, *_claim_stdio())) else 1


if __name__ == '__main__':
    sys.exit(main())
