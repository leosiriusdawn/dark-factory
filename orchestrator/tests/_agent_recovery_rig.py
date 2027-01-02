"""An ``AgentRecovery`` over the remote-attempt rig, with its clock, its claimants and its ports in the test's hands.

The journal, the result store, git and the worker are those of
``_agent_transport_rig.py``. Time moves only when a test moves it.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import pytest
from _agent_attempt_fakes import (
    CHARGE,
    EFFECT,
    PLAN,
    WallClock,
    attempt_spec,
    result_sealed,
    result_stored,
    workspace_ready,
)
from _agent_frame_relay import Fate, FrameFault
from _agent_transport_rig import CREDENTIAL, TransportRig, rig, worker_host
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    LeasePolicy,
    Owner,
    Settled,
    StartConfirmed,
    StartIntended,
    StepPublished,
)
from orchestrator.agent_channel import ToolAnswer, ToolService
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_execution import AttemptUnresolved
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import Side, ToolCall, TransportPolicy
from orchestrator.agent_recovery import AgentRecovery
from orchestrator.agent_recovery_escalations import AttemptEscalations
from orchestrator.agent_recovery_ports import RecoveryEscalations, Ruling
from orchestrator.agent_transport import RemoteWork

__all__ = ['Ladder', 'RecordingEscalations', 'RecordingPublisher', 'RecoveryScene', 'rig', 'scene', 'worker_host']

LOST_SEAL = (FrameFault(Side.WORKER, 'seal', Fate.CUT_BEFORE),)
LOST_START = (FrameFault(Side.CONTROLLER, 'start', Fate.CUT_AFTER),)


@dataclass
class RecordingEscalations:
    """A ladder that files nothing and remembers what it was asked."""

    filed: list[tuple[str, str]] = field(default_factory=list)
    closed: list[str] = field(default_factory=list)
    rulings: dict[str, Ruling] = field(default_factory=dict)

    async def hand_over(self, record: AttemptRecord, detail: str) -> str | None:
        self.filed.append((record.identity.task_id, detail))
        return f'esc-{record.identity.task_id}-{len(self.filed)}'

    async def ruling_on(self, escalation_id: str) -> Ruling | None:
        return self.rulings.get(escalation_id)

    async def close(self, record: AttemptRecord, resolution: str) -> None:
        self.closed.append(record.identity.task_id)

    async def raise_bench(self, health: HostHealth) -> str | None:
        self.filed.append((health.host, str(health.last_failure)))
        return f'esc-{health.host}-{len(self.filed)}'

    async def clear_bench(self, host: str) -> None:
        self.closed.append(host)


@dataclass
class Ladder:
    """A real queue, and a task store that remembers the order things were written in."""

    queue: EscalationQueue | None
    status: str | None = 'in-progress'
    blocking_fails: bool = False
    blocked: list[tuple[str, int]] = field(default_factory=list)
    """Each task that was written blocked, with how many records were open then."""

    def escalations(self) -> AttemptEscalations:
        async def status(task_id: str) -> str | None:
            return self.status

        async def block(task_id: str) -> None:
            if self.blocking_fails:
                raise OSError('the task store is down')
            self.blocked.append((task_id, len(self.open())))
            self.status = 'blocked'

        return AttemptEscalations(
            queue=lambda: self.queue, task_status=status, block_task=block, filing_claimant=lambda: 'run-9')

    def open(self) -> list[Escalation]:
        assert self.queue is not None
        return self.queue.get_pending()

    def record(self, escalation_id: str | None) -> Escalation:
        assert self.queue is not None
        assert escalation_id is not None
        found = self.queue.get(escalation_id)
        assert found is not None
        return found


class ControllerDied(Exception):
    """This process would have ended here."""


@dataclass
class RecordingPublisher:
    """Publishes the two steps of ``PLAN`` and remembers each side effect."""

    ledger: Callable[[], AgentLedger]
    received: list[CollectedAttempt] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    """The target of every step that was carried out."""
    written_off: list[str] = field(default_factory=list)
    """The task of every abandoned attempt that was charged."""
    dies_after_the_plan: bool = False
    fails_for: str | None = None
    """The task whose publication is an error in this code."""

    async def publish(self, record: AttemptRecord, result: CollectedAttempt) -> None:
        if record.identity.task_id == self.fails_for:
            raise RuntimeError('a bug in the publisher')
        self.received.append(result)
        ledger = self.ledger()
        if record.publication is None:
            record = (await ledger.apply(record.ref, PLAN, by=Owner.RECOVERY)).record
        if self.dies_after_the_plan:
            raise ControllerDied
        for step in record.unpublished_steps:
            self.changed.append(step.target)
            await ledger.apply(record.ref, StepPublished(target=step.target), by=Owner.RECOVERY)
        await ledger.apply(record.ref, Settled(), by=Owner.RECOVERY)

    async def write_off(self, record: AttemptRecord, result: CollectedAttempt | None) -> None:
        self.written_off.append(record.identity.task_id)


@dataclass
class RecoveryScene:
    rig: TransportRig
    clock: WallClock = field(default_factory=WallClock)
    live: set[str] = field(default_factory=set)
    revoked: set[str] = field(default_factory=set)
    escalations: RecoveryEscalations = field(default_factory=RecordingEscalations)
    policy: LeasePolicy = LeasePolicy()
    publisher: RecordingPublisher | None = field(init=False)

    def __post_init__(self) -> None:
        self.publisher = RecordingPublisher(lambda: self.ledger)
        self.rig.ledger = self.ledger

    @property
    def ledger(self) -> AgentLedger:
        return AgentLedger(self.rig.host.root / 'agent_attempts.db', wall_time_source=self.clock, policy=self.policy)

    def impatient(self) -> None:
        """From now on a worker has a second to end what it was told to cancel."""
        self.policy = LeasePolicy(transport=TransportPolicy(probe_secs=1.0))
        self.rig.ledger = self.ledger

    def recovery(self, **overrides: Any) -> AgentRecovery:
        """A new one over the same files, as after a restart."""
        return AgentRecovery(**{
            'ledger': self.ledger, 'transport': self.rig.transport(), 'live_claimants': lambda: self.live,
            'revoked_hosts': lambda: self.revoked, 'escalations': self.escalations, 'publisher': self.publisher,
            **overrides,
        })

    async def journaled(self, state: AttemptState, *, task: str = '42', **spec: Any) -> AttemptRecord:
        """A new attempt of *task* that its workflow led to *state*; no worker ever heard of it."""
        ledger = self.ledger
        record = await ledger.acquire(attempt_spec(task=task, **spec), host_binding(self.rig.target), slots=99, charge=CHARGE)
        events: tuple[AttemptEvent, ...] = (
            workspace_ready(record, worker=self.rig.worker.identity), StartIntended(), StartConfirmed(),
            result_sealed(record.ref), result_stored(record.ref), PLAN,
            *(StepPublished(target=step.target) for step in PLAN.steps), Settled(),
        )
        for event in events:
            if record.state is state:
                break
            record = (await ledger.apply(record.ref, event, by=Owner.WORKFLOW)).record
        assert record.state is state
        return record

    async def lost(self, *fault: FrameFault, **spec: Any) -> AttemptRecord:
        """An attempt whose controller lost the connection to its worker by *fault*."""
        self.rig.faults[0], self.rig.connections = fault, 0
        work = await self.rig.leased(**spec)
        with pytest.raises(AttemptUnresolved):
            await self.rig.transport().run(work, CREDENTIAL)
        if self.rig.worker.finishes.is_set():
            await self.rig.worker.end()
        return await self.rig.record()

    async def stored(self, **spec: Any) -> AttemptRecord:
        """An attempt whose result arrived here before its controller died."""
        return await self._run_to_its_result(await self.rig.leased(**spec))

    async def stored_after(self, *effects: AttemptEvent) -> AttemptRecord:
        """A stored attempt whose agent made one tool call, of which its broker journaled *effects*."""
        ledger = self.ledger
        work = await self.rig.leased()

        class Broker:
            async def answer(self, call: ToolCall) -> ToolAnswer:
                for effect in effects:
                    await ledger.apply(call.request, effect, by=Owner.WORKFLOW)
                return ToolAnswer('ok', is_error=False)

        self.rig.worker.tool_calls = [(EFFECT.server, EFFECT.tool, {})]
        return await self._run_to_its_result(work, tools=Broker())

    async def _run_to_its_result(self, work: RemoteWork, *, tools: ToolService | None = None) -> AttemptRecord:
        self.rig.connections = 0
        await self.rig.transport().run(work, CREDENTIAL, tools=tools)
        return await self.rig.record()

    async def again(self, record: AttemptRecord) -> AttemptRecord:
        """*record*'s attempt as it is now."""
        return await self.ledger.attempt(record.ref)

    def corrupt_the_journal(self) -> None:
        path = self.ledger.db_path
        path.write_bytes(b'half a download' * 1000)
        for stale in ('-wal', '-shm'):
            path.with_name(path.name + stale).unlink(missing_ok=True)


@pytest.fixture
def scene(rig: TransportRig) -> RecoveryScene:
    return RecoveryScene(rig)
