"""The one owner that carries out what ``decide`` says about an attempt its workflow lost.

``take_over`` ends the workflow's turn in the journal alone, so that a start
never waits for a machine. ``teardown_refusal`` and ``launch_refusal`` say
whether an attempt still holds a task; both are computed from the journal at
every call.

What may happen to an attempt is ``agent_attempt_state.py``'s, what to do next
is ``agent_attempt_decision.py``'s, and talking to the worker is the
transport's. This module only puts their answers in motion.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection
from dataclasses import dataclass
from typing import Protocol

from orchestrator.agent_attempt_decision import Decision, RecoveryStep, TaskFences
from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    Fenced,
    FenceReason,
    LeaseRefused,
    Owner,
    Released,
)
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_protocol import RequestRef

__all__ = ['AgentRecovery', 'RecoveryEscalations', 'RecoveryTransport', 'ResultPublisher', 'Ruling']

logger = logging.getLogger(__name__)


class RecoveryTransport(Protocol):
    """How recovery talks to a worker (``agent_transport.py::AgentTransport``)."""

    async def retrieve(self, ref: RequestRef, *, by: Owner, reason: str) -> CollectedAttempt: ...

    async def reap(self, ref: RequestRef, *, discarded_by: str | None = None) -> None: ...


@dataclass(frozen=True)
class Ruling:
    """How an escalation was closed."""

    resolver: str
    text: str


class RecoveryEscalations(Protocol):
    """How a person learns of a held attempt or a benched host, and answers."""

    async def hand_over(self, record: AttemptRecord, detail: str) -> str | None:
        """File the one escalation of *record*'s hold and return its id; None when it could not be filed."""
        ...

    async def ruling_on(self, escalation_id: str) -> Ruling | None:
        """How it was closed, or None while it is open."""
        ...

    async def close(self, record: AttemptRecord, resolution: str) -> None:
        """Close what is open about *record*'s attempt, which has ended."""
        ...

    async def raise_bench(self, health: HostHealth) -> str | None: ...

    async def clear_bench(self, host: str) -> None: ...


class ResultPublisher(Protocol):
    async def publish(self, record: AttemptRecord, result: CollectedAttempt) -> None:
        """Bring *result* into this workstation and settle the attempt.

        It journals its plan, each step and the settlement as
        ``Owner.RECOVERY``, carries on from the journal when it is repeated,
        and holds the attempt itself when a step meets a conflict.
        """
        ...


class AgentRecovery:
    """Recovers this project's remote attempts, and says which tasks they hold meanwhile."""

    def __init__(
        self, *, ledger: AgentLedger, transport: RecoveryTransport,
        live_claimants: Callable[[], Collection[str]], revoked_hosts: Callable[[], Collection[str]],
        escalations: RecoveryEscalations, publisher: ResultPublisher | None = None,
    ) -> None:
        """*live_claimants* are the task claims whose workflows run in this process now."""
        self._ledger = ledger
        self._transport = transport
        self._live_claimants = live_claimants
        self._revoked_hosts = revoked_hosts
        self._escalations = escalations
        self._publisher = publisher

    # --- Who has to wait ---

    async def fences(self) -> TaskFences:
        """Every task that is fenced now; every task there is while the journal cannot be read."""
        return await self._ledger.fences(live_claimants=self._live_claimants(), revoked_hosts=self._revoked_hosts())

    async def teardown_refusal(self, task_id: str) -> str | None:
        """Why *task_id*'s checkout has to stay as it is, or None."""
        decision = (await self.fences()).on(task_id)
        return None if decision is None else _why_fenced(decision)

    async def launch_refusal(self, task_id: str) -> str | None:
        """Why *task_id*'s workflow may launch nothing, or None; its own attempt, which it awaits, is no reason."""
        decision = (await self.fences()).on(task_id)
        return None if decision is None or decision.step is RecoveryStep.WAIT else _why_fenced(decision)

    # --- Ending the workflow's turn ---

    async def take_over(self) -> None:
        """Fence or release every attempt whose workflow is gone, overdue or on a revoked host; asks no worker."""
        for record in (await self._ledger.snapshot()).attempts:
            await self._end_the_workflows_turn(record, self._judge(record))

    async def _end_the_workflows_turn(self, record: AttemptRecord, decision: Decision) -> None:
        match decision:
            case Decision(step=RecoveryStep.RELEASE):
                await self._apply(record, Released(reason=decision.detail))
            case Decision(step=RecoveryStep.FENCE, fence_reason=FenceReason() as reason):
                await self._apply(record, Fenced(reason=reason, detail=decision.detail))

    # --- The journal ---

    def _judge(self, record: AttemptRecord) -> Decision:
        return self._ledger.judge(
            record, live_claimants=self._live_claimants(), revoked_hosts=self._revoked_hosts())

    async def _apply(self, record: AttemptRecord, event: AttemptEvent) -> None:
        try:
            applied = await self._ledger.apply(record.ref, event, by=Owner.RECOVERY)
        except LeaseRefused as moved:
            logger.info('attempt %s changed meanwhile: %s', record.ref.request_id, moved)
            return
        if applied.changed:
            logger.warning(
                'attempt %s of task %s is now %s: %s', record.ref.request_id, record.identity.task_id,
                applied.record.state, event)


def _why_fenced(decision: Decision) -> str:
    if decision.attempt is None:
        return decision.detail
    attempt = decision.attempt
    return f'remote attempt {attempt.ref.request_id} on {attempt.host.name} is unresolved: {decision.detail}'
