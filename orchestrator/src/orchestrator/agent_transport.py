"""One remote attempt, from its lease to its result on this machine (``plans/remote-agent-workers-prd.md`` §3, §4).

``AgentTransport`` puts the steps in order and makes each of them durable in
the journal before the side effect it licenses: the prompt leaves only for the
leased machine, login and factory commit, the credential only after the start
intent, and the receipt only after the stored result. What the parts do is
theirs: the conversation (``agent_channel.py``), the ssh process
(``agent_worker_ssh.py``), the request's refs (``agent_request_refs.py``) and
the stored result (``agent_collection.py``).

It decides no permission. Whoever calls ``run`` chose the host, checked its
grant and took the lease.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import json
import logging
import traceback
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final, Self, TypeAlias

from shared.project_layout import agent_results_dir
from shared.secret_env import AGENT_CREDENTIAL_VAR
from shared.secret_redaction import redact_json, redaction_needles

from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    Fenced,
    FenceReason,
    HostBinding,
    LeaseRefused,
    LeaseRenewed,
    Owner,
    Probed,
    ProgressObserved,
    Refusal,
    Released,
    RemoteCopy,
    RemoteCopyReaped,
    ResultSealed,
    ResultStored,
    StartConfirmed,
    StartIntended,
    WorkspaceReady,
)
from orchestrator.agent_bootstrap import AgentHostProof, AgentHostRefused, ensure_agent_host
from orchestrator.agent_channel import AgentChannel, OwnFrameRefused, ToolService, conversation
from orchestrator.agent_collection import (
    CollectedAttempt,
    ResultRefused,
    ResultStore,
    ResultUnreadable,
)
from orchestrator.agent_execution import (
    AgentAttemptSpec,
    AttemptRefused,
    AttemptUnresolved,
    RemotePins,
)
from orchestrator.agent_frame_stream import FrameStream
from orchestrator.agent_host_health import HostFailed, HostObservation, HostSucceeded
from orchestrator.agent_host_ssh import bound_host_link, host_binding
from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_inputs import AttemptInputs
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
from orchestrator.agent_protocol import (
    ONCE_SEALED,
    Heartbeat,
    NotLaunched,
    Phase,
    Progress,
    ProtocolViolation,
    RequestRef,
    Seal,
    SealedManifest,
    Started,
    Status,
    TransportPolicy,
)
from orchestrator.agent_request_refs import RequestRefs
from orchestrator.agent_worker_ssh import ssh_worker
from orchestrator.deployed_sha import DeployedSha
from orchestrator.gate_deployment import GateUnavailable, Run, run_captured

__all__ = ['AgentTransport', 'RemoteCopyKept', 'RemoteWork']

logger = logging.getLogger(__name__)

Connect: TypeAlias = Callable[[HostBinding, str, TransportPolicy], AbstractAsyncContextManager[FrameStream]]
"""A connection to a new worker process of one factory commit on one host."""


@dataclass(frozen=True)
class RemoteWork:
    """What one attempt is to do, and where."""

    spec: AgentAttemptSpec
    inputs: AttemptInputs = field(repr=False)
    target: AgentHostTarget


class RemoteCopyKept(Exception):
    """The host still holds something of the attempt; the message says why, and the reap can be repeated."""


class _CannotGoOn(Exception):
    """This attempt gets no further here, for a reason that is neither the host's nor the connection's."""


_FORESEEN: Final = (
    _CannotGoOn, LeaseRefused, LedgerUnavailable, AgentHostRefused, GateUnavailable, ProtocolViolation, ResultRefused,
    ResultUnreadable, OSError, asyncio.CancelledError,
)
"""How an attempt can fail although this code does what it should; a ``ConnectionError`` is an ``OSError``."""


class AgentTransport:
    """Runs leased attempts on their hosts.

    Restart disposition (INV-15): it keeps nothing between two calls. What it
    knows is in the journal, the result store and the worker's spool, so a new
    instance over the same files carries on where another one stopped.
    """

    def __init__(
        self, ledger: AgentLedger, results: ResultStore, *, project_root: Path,
        preflight: Callable[[AgentHostTarget], Awaitable[AgentHostProof]] | None,
        connect: Connect = ssh_worker, run_command: Run = run_captured,
    ) -> None:
        """*preflight* proves a host ready or raises ``AgentHostRefused``; *run_command* runs git and ssh here.

        Without a *preflight* nothing can be run, but what was run can still
        be retrieved and reaped.

        *ledger*'s own ``LeasePolicy.transport`` bounds every connection, so a
        connection waits for the next heartbeat as long as the journal does.
        """
        self._ledger = ledger
        self._results = results
        self._project_root = project_root
        self._preflight = preflight
        self._connect = connect
        self._run_command = run_command

    @classmethod
    def for_project(
        cls, project_root: Path, *, ledger: AgentLedger, deployed_sha: DeployedSha | None, code_checkout: Path | None,
        push_from: Path | None = None,
    ) -> Self:
        """The transport of the project at *project_root*, over real ssh.

        Every host is first made to hold *deployed_sha*, the factory commit
        this orchestrator runs, which is pushed from *code_checkout*. A process
        that knows only one of them, or neither, can run nothing. *push_from*
        is the checkout that has the attempts' commits, by default the project's.
        """
        preflight = None if deployed_sha is None or code_checkout is None else functools.partial(
            ensure_agent_host, deployed_sha=deployed_sha, code_checkout=code_checkout)
        return cls(
            ledger, ResultStore(agent_results_dir(project_root)), project_root=push_from or project_root,
            preflight=preflight)

    async def run(
        self, work: RemoteWork, credential: str, *, tools: ToolService | None = None,
    ) -> CollectedAttempt:
        """Run *work*, whose lease the caller holds, and return its result once that is durable here.

        Raises ``AttemptRefused`` when the journal shows that nothing was
        launched, so it may run on this machine, and ``AttemptUnresolved`` in
        every other failure.
        """
        ref = RequestRef.of(work.spec)
        try:
            record = await self._ledger.attempt(ref)
        except (LeaseRefused, LedgerUnavailable) as unknown:
            raise AttemptUnresolved(ref.request_id, str(unknown)) from unknown
        if record.state is not AttemptState.RESERVED:
            raise AttemptUnresolved(ref.request_id, f'it is {record.state}, and only a fresh lease can be run')
        try:
            return await self._run(record, work, credential, tools)
        except (Exception, asyncio.CancelledError) as failure:
            given_up = await self._given_up(ref, Owner.WORKFLOW, failure, {AGENT_CREDENTIAL_VAR: credential})
            if isinstance(failure, asyncio.CancelledError):
                raise
            # Its cause may quote the credential.
            raise given_up from None

    async def retrieve(self, ref: RequestRef, *, by: Owner, reason: str) -> CollectedAttempt:
        """End *ref*'s attempt if it still runs, for *reason*, and return its result once that is durable here.

        One bounded conversation, which goes as far as the worker lets it; the
        journal shows how far, and a repeat carries on from there.
        ``LeaseRefused``, before the worker is asked, if *by* does not own the
        attempt. Otherwise it raises what ``run`` does.
        """
        try:
            record = await self._ledger.attempt(ref)
        except LedgerUnavailable as unavailable:
            raise AttemptUnresolved(ref.request_id, str(unavailable)) from unavailable
        if record.release is not None:
            raise AttemptRefused(record.release.event.reason)
        if record.stored is None and record.owner is not by:
            raise record.refusal(Refusal.NOT_OWNER, f'{by} may not retrieve its result')
        try:
            if record.stored is not None:
                return await asyncio.to_thread(self._results.load, record)
            return await self._retrieve(record, by, reason)
        except (Exception, asyncio.CancelledError) as failure:
            given_up = await self._given_up(ref, by, failure, {})
            if isinstance(failure, asyncio.CancelledError):
                raise
            raise given_up from failure

    async def reap(self, ref: RequestRef, *, discarded_by: str | None = None) -> None:
        """Have the host delete what it holds of *ref*'s attempt, its private refs included.

        ``LeaseRefused``, before the host is asked, while that may be the only
        copy of the work, unless the attempt was abandoned and the operator
        *discarded_by* gives the copy up. ``RemoteCopyKept`` if the host could
        not do all of it.
        """
        record = await self._ledger.attempt(ref)
        if record.remote_copy is RemoteCopy.REAPED:
            return
        record.require_releasable(discarded_by)
        try:
            async with self._talking_about(record) as channel:
                await _have_deleted(channel, record)
            await self._refs_of(record).delete()
        except (_CannotGoOn, ConnectionError, ProtocolViolation, LeaseRefused, GateUnavailable) as failure:
            raise RemoteCopyKept(f'attempt {ref.request_id}: {_told(failure, {})}') from failure
        by = Owner.RECOVERY if discarded_by is None else Owner.OPERATOR
        await self._ledger.apply(ref, RemoteCopyReaped(discarded_by=discarded_by), by=by)

    # --- The steps of a run ---

    async def _run(
        self, record: AttemptRecord, work: RemoteWork, credential: str, tools: ToolService | None,
    ) -> CollectedAttempt:
        _require_leased(record, work)
        if self._preflight is None:
            raise _CannotGoOn('the factory commit this process runs is unknown, so no host can be made to match it')
        await self._require_commits_here(record.pins)
        proof = await self._preflight(work.target)
        if (proof.worker.factory_sha, proof.protocol) != (record.pins.factory_sha, record.pins.protocol):
            raise _CannotGoOn(
                f'the attempt is pinned to factory_sha {record.pins.factory_sha} and its protocol, '
                f'but the host was prepared with {proof.worker.factory_sha}')
        await self._refs_of(record).publish(record.pins, project_root=self._project_root)
        try:
            async with self._talking_about(record, tools) as channel:
                await self._have_prepared(channel, record, work)
                manifest = await self._have_run(channel, record.ref, credential)
                return await self._take_in(channel, record.ref, manifest, Owner.WORKFLOW)
        except ConnectionError as lost:
            record = await self._ledger.attempt(record.ref)
            if record.sealed is None:
                raise
            logger.warning(
                'attempt %s is sealed, but its connection was lost: %s', record.ref.request_id,
                _told(lost, {AGENT_CREDENTIAL_VAR: credential}))
        # Its processes are gone, so asking once more only copies what they left.
        return await self._retrieve(record, Owner.WORKFLOW, 'the connection was lost')

    async def _require_commits_here(self, pins: RemotePins) -> None:
        """Refuse commits the project does not have here, whose push would fail as if its host had refused it."""
        for name, sha in (('base_sha', pins.base_sha), ('tip_sha', pins.tip_sha)):
            code, _, said = await self._run_command(
                ['git', 'cat-file', '-e', f'{sha}^{{commit}}'], cwd=self._project_root)
            if code != 0:
                raise _CannotGoOn(f'{self._project_root} does not have the {name} {sha}: {said}')

    async def _have_prepared(self, channel: AgentChannel, record: AttemptRecord, work: RemoteWork) -> None:
        status = await channel.where_it_stands()
        if status.phase is not Phase.NEW:
            raise _CannotGoOn(f'the worker holds this attempt already, and it is {status.phase}')
        ready = await channel.prepare(work.spec, work.inputs)
        if isinstance(ready, SealedManifest):
            raise _never_launched(ready)
        await self._apply(
            record.ref,
            WorkspaceReady(worker=ready.worker, spec_digest=ready.spec_digest, input_digest=ready.input_digest),
            Owner.WORKFLOW)

    async def _have_run(self, channel: AgentChannel, ref: RequestRef, credential: str) -> SealedManifest:
        """Start the attempt and see it to its seal; a worker this side no longer waits for is told to stop."""
        try:
            await self._apply(ref, StartIntended(), Owner.WORKFLOW)
            await channel.start(credential)
            return await self._until_sealed(channel, ref)
        except (LeaseRefused, LedgerUnavailable, asyncio.CancelledError):
            with contextlib.suppress(ConnectionError, ProtocolViolation):
                await channel.tell_to_stop('its workflow gave it up')
            raise

    async def _until_sealed(self, channel: AgentChannel, ref: RequestRef) -> SealedManifest:
        """Journal what the worker reports until it seals the attempt."""
        while True:
            match await channel.next():
                case Started():
                    await self._apply(ref, StartConfirmed(), Owner.WORKFLOW)
                case Heartbeat():
                    await self._apply(ref, LeaseRenewed(), Owner.WORKFLOW)
                case Progress() as progress:
                    observed = ProgressObserved(
                        process=progress.process, transcript_turns=progress.transcript_turns,
                        transcript_at=progress.transcript_at)
                    await self._apply(ref, observed, Owner.WORKFLOW)
                case Seal(manifest=manifest):
                    return manifest

    async def _take_in(
        self, channel: AgentChannel, ref: RequestRef, manifest: SealedManifest, by: Owner,
    ) -> CollectedAttempt:
        """Store the sealed result *manifest* names, and only then tell the worker that it is stored."""
        record = await self._apply(ref, ResultSealed.of(manifest), by)
        if record.never_launched:
            raise _never_launched(manifest)
        staging = await asyncio.to_thread(self._results.accept, record, manifest)
        try:
            await channel.receive_files(staging)
        finally:
            await asyncio.to_thread(staging.discard_unfinished)
        result = await asyncio.to_thread(self._results.finish, record)
        digest = manifest.content_digest()
        record = await self._apply(ref, ResultStored(manifest_digest=digest, location=str(result.directory)), by)
        try:
            await channel.acknowledge(digest, record.updated_at)
        except (ConnectionError, ProtocolViolation) as unheard:
            # The result is safe, and a reap repeats the receipt.
            logger.warning('attempt %s is stored, but its worker may not know: %s', ref.request_id, unheard)
        await self._observe_host(record, HostSucceeded())
        return result

    async def _retrieve(self, record: AttemptRecord, by: Owner, reason: str) -> CollectedAttempt:
        answered = False
        try:
            async with self._talking_about(record) as channel:
                status = await channel.where_it_stands()
                answered = True
                record.require_same_seal(status.manifest_digest)
                if record.sealed is None:
                    await self._see_it_ended(channel, record.ref, status, by, reason)
                return await self._take_in(channel, record.ref, await channel.result(), by)
        except (ConnectionError, ProtocolViolation, LeaseRefused) as failure:
            if not answered and record.sealed is None:
                await self._apply(record.ref, Probed(worker=None, process=None, detail=_told(failure, {})), by)
            raise

    async def _see_it_ended(
        self, channel: AgentChannel, ref: RequestRef, status: Status, by: Owner, reason: str,
    ) -> None:
        """Journal what the worker answered, and return once the attempt is sealed."""
        await self._apply(ref, Probed(worker=status.worker, process=status.process, detail=str(status.phase)), by)
        if status.phase is Phase.NEW:
            raise _CannotGoOn('the worker does not know the attempt')
        if status.phase not in ONCE_SEALED and not await channel.cancel(reason):
            raise _CannotGoOn('it was told to stop, but it still runs')

    # --- The end of an attempt that got no result ---

    async def _given_up(
        self, ref: RequestRef, by: Owner, failure: BaseException, secrets: Mapping[str, str],
    ) -> AttemptRefused | AttemptUnresolved:
        """Journal that *failure* ended the attempt for *by*, and return what its caller has to hear."""
        reason = _told(failure, secrets)
        if not isinstance(failure, _FORESEEN):
            logger.error(
                'attempt %s met an error in this code: %s', ref.request_id,
                _without(secrets, ''.join(traceback.format_exception(failure))))
        try:
            record = await self._ledger.attempt(ref)
            if _is_the_hosts(failure):
                await self._observe_host(record, HostFailed(reason=reason))
            if record.never_launched:
                await self._ledger.apply(ref, Released(reason=reason), by=by)
                return AttemptRefused(reason)
            if by is Owner.WORKFLOW:
                await self._ledger.apply(ref, Fenced(reason=_fence_reason(failure), detail=reason), by=by)
        except (LeaseRefused, LedgerUnavailable) as unjournaled:
            logger.error(
                'attempt %s failed (%s), and the journal could not take it: %s', ref.request_id, reason, unjournaled)
        return AttemptUnresolved(ref.request_id, reason)

    async def _observe_host(self, record: AttemptRecord, observation: HostObservation) -> None:
        try:
            await self._ledger.record_host(record.host.name, observation)
        except LedgerUnavailable as unavailable:
            logger.error('what is known of host %s is not journaled: %s', record.host.name, unavailable)

    # --- Reaching the parts ---

    async def _apply(self, ref: RequestRef, event: AttemptEvent, by: Owner) -> AttemptRecord:
        """Make *event* durable for *by*, who must own the attempt even if the journal holds *event* already."""
        record = (await self._ledger.apply(ref, event, by=by)).record
        if record.owner is not by:
            raise record.refusal(Refusal.NOT_OWNER, f'{type(event).__name__} came from {by}')
        return record

    @contextlib.asynccontextmanager
    async def _talking_about(
        self, record: AttemptRecord, tools: ToolService | None = None,
    ) -> AsyncIterator[AgentChannel]:
        async with (
            self._connect(record.host, record.pins.factory_sha, self._ledger.policy.transport) as stream,
            conversation(stream, record, tools=tools) as channel,
        ):
            yield channel

    def _refs_of(self, record: AttemptRecord) -> RequestRefs:
        return RequestRefs(bound_host_link(record.host, self._run_command), record.host.git_target, record.ref)


async def _have_deleted(channel: AgentChannel, record: AttemptRecord) -> None:
    """Have the worker delete its copy of an attempt that nobody needs from it any more."""
    status = await channel.where_it_stands()
    if status.phase is Phase.NEW:
        return
    if status.phase not in ONCE_SEALED:
        if not await channel.cancel('its result is no longer needed'):
            raise _CannotGoOn('it was told to stop, but it still runs')
        status = await channel.where_it_stands()
    record.require_same_seal(status.manifest_digest)
    digest = str(status.manifest_digest)
    if status.phase is Phase.SEALED:
        await channel.acknowledge(digest, record.updated_at)
    status = await channel.reap(digest)
    if status.phase is not Phase.REAPED:
        raise _CannotGoOn(f'the worker could not delete its copy, which is still {status.phase}')


def _require_leased(record: AttemptRecord, work: RemoteWork) -> None:
    """Refuse *work* unless it is, in every part, what *record*'s lease was taken for."""
    parts: dict[str, tuple[object, object]] = {
        'spec_digest': (work.spec.content_digest(), record.spec_digest),
        'input_digest': (work.inputs.manifest.content_digest(), record.pins.input_digest),
        'project': (work.target.project_id, record.identity.project_id),
        'host': (host_binding(work.target), record.host),
    }
    if differing := [name for name, (given, leased) in parts.items() if given != leased]:
        raise _CannotGoOn(f'{", ".join(differing)} is not what the lease was taken for')


def _never_launched(manifest: SealedManifest) -> _CannotGoOn:
    outcome = manifest.outcome
    return _CannotGoOn(outcome.reason if isinstance(outcome, NotLaunched) else f'sealed as {outcome.kind} unasked')


def _fence_reason(failure: BaseException) -> FenceReason:
    match failure:
        case asyncio.CancelledError():
            return FenceReason.CANCELLED
        case LeaseRefused(code=Refusal.EXPIRED):
            return FenceReason.LEASE_EXPIRED
        case LeaseRefused(code=Refusal.MISMATCH):
            return FenceReason.WORKER_MISMATCH
        case ConnectionError():  # Before OSError, which it is too.
            return FenceReason.CHANNEL_LOST
        case ProtocolViolation():
            return FenceReason.PROTOCOL_VIOLATION
        case ResultRefused() | ResultUnreadable() | OSError():
            return FenceReason.DELIVERY_FAILED
        case _:
            return FenceReason.UNEXPECTED_FAILURE


def _is_the_hosts(failure: BaseException) -> bool:
    """Whether *failure* counts against the host: its worker, its repository or the way to them."""
    match failure:
        case LeaseRefused(code=code):
            return code is Refusal.MISMATCH
        case OwnFrameRefused():  # Before ProtocolViolation, which it is too.
            return False
        case _:
            return isinstance(failure, (ConnectionError, ProtocolViolation, GateUnavailable, AgentHostRefused))


def _told(failure: BaseException, secrets: Mapping[str, str]) -> str:
    """What *failure* says, with its type if that alone would not tell, and without the value of any of *secrets*."""
    said, kind = str(failure).strip(), type(failure).__name__
    if not said:
        return kind
    return _without(secrets, said if isinstance(failure, _FORESEEN) else f'{kind}: {said}')


def _without(secrets: Mapping[str, str], text: str) -> str:
    """*text* with the value of each of *secrets* blotted out."""
    return json.loads(redact_json(json.dumps(text).encode(), redaction_needles(secrets)))
