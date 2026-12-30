"""The worker's half of a conversation about one attempt (``plans/remote-agent-workers-prd.md`` §3, §4).

One process serves one connection. It acts on the attempt only through the
spool (``agent_worker_store.py``), so any later process can carry on with it,
and it keeps no second copy of how far the attempt has got.

A frame this side cannot accept ends the connection with a ``Fault``. An
attempt it understands but cannot run is sealed as ``NotLaunched`` instead,
which tells the controller it may run it elsewhere.
"""

from __future__ import annotations

import asyncio
import logging
import os
import pwd
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Final

from shared.process_identity import capture

from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    Cancel,
    Chunk,
    FaultCode,
    Heartbeat,
    InputManifest,
    Inspect,
    Phase,
    Prepare,
    ProcessState,
    ProtocolViolation,
    Ready,
    Received,
    Seal,
    Start,
    Status,
    WorkerIdentity,
    pins_of,
)
from orchestrator.agent_supervision import seal_unlaunched
from orchestrator.agent_worker_profiles import ProfileRefused, profile_for
from orchestrator.agent_worker_store import StoredAttempt, SupervisedElsewhere, WorkerStore
from orchestrator.agent_workspace import AgentWorkspace, WorkspaceRefused
from orchestrator.deployed_sha import checkout_head, resolve_code_checkout

__all__ = ['AgentWorker', 'worker_identity']

logger = logging.getLogger(__name__)

_PROCESS_IN: Final[Mapping[Phase, ProcessState]] = MappingProxyType({
    **dict.fromkeys((Phase.NEW, Phase.PREPARING, Phase.READY, Phase.STARTING), ProcessState.NOT_STARTED),
    Phase.RUNNING: ProcessState.RUNNING,
    **dict.fromkeys(ONCE_SEALED, ProcessState.EXITED),
})
"""What a phase says about the provider process. The sealed manifest says whether there ever was one."""


class AgentWorker:
    """Serves one connection, over *stream*, about one attempt in *store*."""

    def __init__(
        self, stream: FrameStream, store: WorkerStore, *, repository: Path, identity: WorkerIdentity,
    ) -> None:
        self._stream = stream
        self._store = store
        self._repository = repository
        self._identity = identity
        self._attempt: StoredAttempt | None = None

    async def serve(self) -> bool:
        """Answer the peer until it is gone. False if one side had to refuse the other."""
        heartbeat = asyncio.create_task(self._keep_alive())
        try:
            return await self._converse()
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)
            await self._stream.close()

    async def _converse(self) -> bool:
        try:
            while (received := await self._stream.receive()) is not None:
                await self._act_on(received)
        except ProtocolViolation as violation:
            logger.warning('the conversation is over: %s', violation)
            await self._stream.refuse(violation)
            return False
        except ConnectionError as lost:
            logger.warning('the controller is gone: %s', lost)
        return True

    async def _keep_alive(self) -> None:
        while True:
            await asyncio.sleep(self._stream.policy.heartbeat_secs)
            if self._stream.exchange.request is not None:
                await self._stream.send(Heartbeat)

    async def _act_on(self, received: Received) -> None:
        match received.frame:
            case Prepare(spec=spec):
                await self._prepare(spec)
            case Chunk() as chunk:
                await self._take_input(chunk, received.payload)
            case Start():
                await self._report_status()
            case Cancel(reason=reason):
                await self._cancel(reason)
            case Inspect():
                await self._report_status()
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
        return AgentWorkspace(attempt.workspace_dir, self._repository, spec, profile_for(spec))

    async def _take_input(self, chunk: Chunk, data: bytes) -> None:
        attempt = await self._held()
        if attempt is None or (await asyncio.to_thread(attempt.record)).phase is not Phase.PREPARING:
            return  # It crossed the seal, or the Ready, of an attempt that no longer waits for it.
        spec = await asyncio.to_thread(attempt.spec)
        try:
            manifest = await asyncio.to_thread(self._keep_input, attempt, spec, chunk, data)
            if manifest is not None:
                await self._make_ready(attempt, spec, manifest)
        except (ProfileRefused, WorkspaceRefused) as refused:
            await self._refuse_launch(attempt, str(refused))

    def _keep_input(
        self, attempt: StoredAttempt, spec: AgentAttemptSpec, chunk: Chunk, data: bytes,
    ) -> InputManifest | None:
        """Keep *data*, and return the attempt's manifest once every object it names is there."""
        if chunk.object_sha256 == pins_of(spec).input_digest:
            manifest = InputManifest.from_object(data, chunk.object_sha256, self._stream.policy)
            profile_for(spec).check_inputs(manifest)
            attempt.expect_inputs(manifest)
        else:
            attempt.inputs.add(chunk.object_sha256, chunk.offset, data)
        return None if attempt.inputs.missing() else attempt.input_manifest()

    async def _make_ready(self, attempt: StoredAttempt, spec: AgentAttemptSpec, manifest: InputManifest) -> None:
        """Build the workspace and prove a launch could start in it, leaving out of it what an earlier try left."""
        workspace = self._workspace_of(attempt, spec)
        with attempt.supervision():
            await workspace.remove()
            await workspace.create({
                entry.kind: await asyncio.to_thread(attempt.inputs.path_of, entry.sha256)
                for entry in manifest.entries
            })
            await workspace.prepare_launch()
            await asyncio.to_thread(attempt.advance, Phase.READY)
        if (reason := (await asyncio.to_thread(attempt.record)).cancel_reason) is not None:
            return await self._cancel(reason)
        await self._stream.send(
            Ready, worker=self._identity, spec_digest=spec.content_digest(), input_digest=manifest.content_digest())

    async def _refuse_launch(self, attempt: StoredAttempt, reason: str) -> None:
        await asyncio.to_thread(seal_unlaunched, attempt, reason, boot_id=self._identity.boot_id)
        await self._send_seal(attempt)

    # --- At any time ---

    async def _cancel(self, reason: str) -> None:
        attempt = await self._held()
        if attempt is None:
            return await self._report_status()
        await asyncio.to_thread(attempt.request_cancel, reason)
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
        """Tell where the attempt stands. Every such answer is made here, from what the spool says now."""
        attempt = await self._held()
        held = None if attempt is None else await asyncio.to_thread(attempt.record)
        phase = Phase.NEW if held is None else held.phase
        await self._stream.send(
            Status, worker=self._identity, phase=phase, process=_PROCESS_IN[phase], observed_at=datetime.now(UTC),
            spec_digest=None if held is None else held.spec_digest,
            manifest_digest=None if held is None else held.manifest_digest,
        )

    async def _send_seal(self, attempt: StoredAttempt) -> None:
        await self._stream.send(Seal, manifest=await asyncio.to_thread(attempt.manifest))


def worker_identity() -> WorkerIdentity:
    """This machine, login, boot and factory checkout. What cannot be read is an error, never a blank."""
    checkout = resolve_code_checkout()
    own = capture(os.getpid())
    if checkout is None or own is None:
        raise RuntimeError(f'cannot say who this worker is: checkout={checkout}, process={own}')
    return WorkerIdentity(
        machine_id=Path('/etc/machine-id').read_text(encoding='utf-8').strip(),
        principal=pwd.getpwuid(os.geteuid()).pw_name,
        boot_id=own.boot_id,
        factory_sha=checkout_head(checkout),
    )
