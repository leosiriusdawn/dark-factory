"""Run each attempt of a session on a granted host, or here.

A ``SessionDispatch`` stands where the session's local executor stood. It
places the attempt, leases the host, has the attempt run there and its result
delivered here, and answers as the local executor would. An attempt that gets
no host runs here, with the reason recorded. One that may still act somewhere
runs nowhere else: that is ``AttemptUnresolved``, and recovery resolves it.

The central tools of an attempt that runs there are answered here, by one
``AgentToolBroker`` for as long as it runs (``agent_broker.py``).

A delivered attempt is not settled yet, because its cost row is its caller's.
The retry loop tells ``decided`` about an attempt it discards, and whoever
wrote the row of the returned one tells ``charged``.

Contract: ``plans/remote-agent-workers-prd.md`` §3 to §5.
"""

from __future__ import annotations

import dataclasses
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Protocol

from shared.cli_result import AgentResult, RemoteAttempt
from shared.run_events import EventType

from orchestrator.agent_attempt_state import AttemptRecord, ChargeBasis, Fenced, FenceReason, Owner
from orchestrator.agent_broker import AgentToolBroker
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_execution import (
    AgentAttemptSpec,
    AttemptContext,
    AttemptExecutor,
    AttemptInterrupted,
    AttemptRefused,
    AttemptUnresolved,
    RemotePins,
)
from orchestrator.agent_hosts import AgentHostTarget
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
from orchestrator.agent_pool import HostPlacement, NotPlaced, NotPlacedReason
from orchestrator.agent_portability import AttemptSite, Departure, prepare_departure
from orchestrator.agent_protocol import Completed, RequestRef, protocol_identity
from orchestrator.agent_review import Delivered, ReviewPublisher, ReviewWorkspace
from orchestrator.agent_tool_policies import Caller
from orchestrator.agent_tool_upstream import CentralServer
from orchestrator.agent_transport import AgentTransport, RemoteWork
from orchestrator.agent_worker_profiles import WorkerProfile, profile_of_role

__all__ = ['AgentDispatch', 'EmitAttemptEvent', 'SessionDispatch']

logger = logging.getLogger(__name__)

_LOOKS: Final = 2
"""How often a host is chosen for one attempt: once more when somebody else got the first one's slot."""

_LAUNCHED_NOTHING: Final = 'refused'
"""The recorded reason of a run here that a host was leased for, and launched nothing."""


class EmitAttemptEvent(Protocol):
    """Record one event about an attempt; never raises."""

    def __call__(self, event_type: EventType, *, task_id: str, role: str, data: dict[str, object]) -> None: ...


@dataclass(frozen=True)
class AgentDispatch:
    """This project's way to its agent hosts."""

    ledger: AgentLedger
    hosts: HostPlacement
    transport: AgentTransport
    publisher: ReviewPublisher
    factory_sha: str | None
    """The factory commit this process runs, which a worker has to run too; None when it is unknown."""
    emit: EmitAttemptEvent
    project_root: Path
    """The main checkout, by the path every central tool knows this project by."""
    find_profile: Callable[[str], WorkerProfile | None] = profile_of_role
    """The profile that runs a role, or None when no worker does."""

    def session(self, here: AttemptExecutor, site: AttemptSite) -> SessionDispatch:
        """What runs the attempts of one session whose local executor is *here*."""
        return SessionDispatch(self, here, site)


class SessionDispatch:
    """The ``AttemptExecutor`` of one session, which may use a host for each of its attempts."""

    def __init__(self, dispatch: AgentDispatch, here: AttemptExecutor, site: AttemptSite) -> None:
        self._dispatch = dispatch
        self._here = here
        self._site = site
        self._unsettled: dict[str, RequestRef] = {}
        """The delivered attempts whose cost is not decided yet, by request id."""

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        """``AttemptExecutor.execute``, on a host if one may have *spec*'s attempt now."""
        profile = self._dispatch.find_profile(spec.identity.role)
        if profile is None or not self._dispatch.hosts.has_hosts:
            return await self._here.execute(spec, context)
        work = await self._leased(spec, context, profile)
        if isinstance(work, NotPlaced):
            self._tell_placed(spec, None, work.reason.value, work.detail)
            if not work.may_run_here:
                raise AttemptUnresolved(spec.identity.request_id, work.detail)
            return await self._here.execute(spec, context)
        self._tell_placed(work.spec, work.target.name)
        try:
            return await self._run_there(work, context, profile)
        except AttemptRefused as refused:
            # The journal keeps the refused one under its own id, so the run here is another attempt.
            identity = spec.identity.model_copy(update={'request_id': uuid.uuid4()})
            again = spec.model_copy(update={'identity': identity})
            self._tell_placed(again, None, _LAUNCHED_NOTHING, str(refused))
            return await self._here.execute(again, context)

    async def decided(self, result: AgentResult, returned: bool) -> None:
        """The retry loop's ``on_attempt_decided``: a discarded attempt is ended without a cost row, as one here is."""
        if not returned:
            await self._settle(result)

    async def charged(self, result: AgentResult) -> None:
        """*result*'s cost row is written, or there is no store to hold one."""
        await self._settle(result)

    # --- A host, or the reason for none ---

    async def _leased(
        self, spec: AgentAttemptSpec, context: AttemptContext, profile: WorkerProfile,
    ) -> RemoteWork | NotPlaced:
        """The attempt with its lease, in at most ``_LOOKS`` looks at the hosts."""
        departure: Departure | None = None
        answer = NotPlaced(NotPlacedReason.BUSY, 'no host was looked at')
        for _ in range(_LOOKS):
            target = await self._dispatch.hosts.place(
                role=spec.identity.role, task_id=spec.identity.task_id, dirty=False)
            if isinstance(target, NotPlaced):
                return target
            if departure is None:
                prepared = await prepare_departure(
                    spec, context, self._site, profile=profile, policy=self._dispatch.ledger.policy.transport)
                if isinstance(prepared, NotPlaced):
                    return prepared
                departure = prepared
            leased = await self._lease(spec, context, departure, profile, target)
            if not isinstance(leased, NotPlaced) or not leased.may_run_here:
                return leased
            answer = leased
        return answer

    async def _lease(
        self, spec: AgentAttemptSpec, context: AttemptContext, departure: Departure, profile: WorkerProfile,
        target: AgentHostTarget,
    ) -> RemoteWork | NotPlaced:
        factory_sha = self._dispatch.factory_sha
        if factory_sha is None:
            return NotPlaced(NotPlacedReason.UNSUPPORTED, 'the factory commit this process runs is unknown')
        try:
            task = await self._dispatch.ledger.task(spec.identity.project_id, spec.identity.task_id)
        except LedgerUnavailable as unavailable:
            return NotPlaced(NotPlacedReason.RECOVERY_HELD, str(unavailable))
        pinned = spec.model_copy(update={'launch': departure.launch, 'pins': RemotePins(
            protocol=protocol_identity(), profile=profile.name, generation=task.next_generation,
            factory_sha=factory_sha, base_sha=departure.base_sha, tip_sha=departure.tip_sha,
            input_digest=departure.inputs.manifest.content_digest())})
        charge = ChargeBasis(
            run_id=self._site.run_id, account_name=self._site.account_name_of(context.oauth_token),
            model=spec.launch.model, role=self._site.charge_role or spec.identity.role, billing=spec.billing)
        leased = await self._dispatch.hosts.lease(pinned, target, charge=charge)
        return leased if isinstance(leased, NotPlaced) else RemoteWork(pinned, departure.inputs, target)

    # --- The run there ---

    async def _run_there(self, work: RemoteWork, context: AttemptContext, profile: WorkerProfile) -> AgentResult:
        """The provider's result, once everything the attempt left is in its place here."""
        ref = RequestRef.of(work.spec)
        broker = self._broker(work, context, profile)
        collected = await self._dispatch.transport.run(work, str(context.oauth_token), tools=broker)
        try:
            if broker is not None:
                # Its agent is gone, but a change it asked for may still be on its way.
                await broker.wait_for_effects()
            record = await self._dispatch.ledger.attempt(ref)
            delivered = await self._deliver(record, collected, context)
            outcome = collected.manifest.outcome
            if not isinstance(outcome, Completed):
                await self._dispatch.publisher.write_off(delivered.record, collected)
                await self._dispatch.publisher.settle(ref, by=Owner.WORKFLOW)
        except Exception as failure:
            raise await self._left_to_recovery(ref, failure) from failure
        if not isinstance(outcome, Completed):
            raise AttemptInterrupted(ref.request_id, outcome.reason)
        request_id = str(ref.request_id)
        self._unsettled[request_id] = ref
        return dataclasses.replace(outcome.result, remote_attempt=RemoteAttempt(request_id, work.target.name))

    def _broker(self, work: RemoteWork, context: AttemptContext, profile: WorkerProfile) -> AgentToolBroker | None:
        """What answers the attempt's central tool calls, on the servers its session was composed with; None for none."""
        relayed = profile.relayed
        if not relayed:
            return None
        identity, hosts = work.spec.identity, self._dispatch.hosts
        caller = Caller(
            project_id=identity.project_id, project_root=str(self._dispatch.project_root), task_id=identity.task_id,
            role=identity.role)
        entries = (context.mcp_config or {})['mcpServers']
        return AgentToolBroker(
            ledger=self._dispatch.ledger, ref=RequestRef.of(work.spec), caller=caller, relayed=relayed,
            servers={server: CentralServer.from_entry(entries[server], caller=caller) for server in relayed},
            revoked_hosts=lambda: hosts.revoked_hosts)

    async def _deliver(
        self, record: AttemptRecord, collected: CollectedAttempt, context: AttemptContext,
    ) -> Delivered:
        into = ReviewWorkspace(
            artifacts=self._site.artifacts, checkout=Path(context.cwd), config_dir=context.config_dir,
            archive_root=self._site.archive_root())
        delivered = await self._dispatch.publisher.deliver(record, collected, into, by=Owner.WORKFLOW)
        self._dispatch.emit(
            EventType.agent_attempt_delivered, task_id=record.identity.task_id, role=record.identity.role,
            data={
                'request_id': str(record.ref.request_id), 'generation': record.ref.generation,
                'host': record.host.name, 'outcome': collected.manifest.outcome.kind,
                'withheld': delivered.withheld, 'transcript_missing': delivered.transcript_missing,
            })
        return delivered

    async def _left_to_recovery(self, ref: RequestRef, failure: Exception) -> AttemptUnresolved:
        """Give up an attempt whose stored result did not get into its place here; recovery publishes it."""
        detail = f'its result is stored, but not delivered: {type(failure).__name__}: {failure}'
        logger.warning('attempt %s: %s', ref.request_id, detail, exc_info=failure)
        try:
            await self._dispatch.ledger.apply(
                ref, Fenced(reason=FenceReason.DELIVERY_FAILED, detail=detail), by=Owner.WORKFLOW)
        except Exception as unfenced:
            # Recovery already has it, or takes it over once its deadline is past.
            logger.warning('attempt %s is not fenced by its workflow: %s', ref.request_id, unfenced)
        return AttemptUnresolved(ref.request_id, detail)

    async def _settle(self, result: AgentResult) -> None:
        """End *result*'s attempt, if another machine ran it. Recovery ends one that cannot be ended here."""
        ref = None if result.remote_attempt is None else self._unsettled.get(result.remote_attempt.request_id)
        if ref is None:
            return
        try:
            await self._dispatch.publisher.settle(ref, by=Owner.WORKFLOW)
        except Exception as failure:
            logger.warning('attempt %s is left to recovery to settle: %s', ref.request_id, failure)

    def _tell_placed(
        self, spec: AgentAttemptSpec, host: str | None, reason: str | None = None, detail: str | None = None,
    ) -> None:
        self._dispatch.emit(
            EventType.agent_attempt_placed, task_id=spec.identity.task_id, role=spec.identity.role,
            data={
                'request_id': str(spec.identity.request_id),
                'generation': None if spec.pins is None else spec.pins.generation,
                'host': host, 'reason': reason, 'detail': detail,
            })
