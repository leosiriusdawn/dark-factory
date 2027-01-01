"""The one owner that carries out what ``decide`` says about an attempt its workflow lost.

``take_over`` ends the workflow's turn in the journal alone, so that a start
never waits for a machine. ``reconcile`` is one pass that brings every other
lost attempt as far as it goes now. ``teardown_refusal`` and ``launch_refusal`` say
whether an attempt still holds a task; both are computed from the journal at
every call.

What may happen to an attempt is ``agent_attempt_state.py``'s, what to do next
is ``agent_attempt_decision.py``'s, and talking to the worker is the
transport's. This module only puts their answers in motion.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Final, Protocol
from weakref import WeakValueDictionary

from orchestrator.agent_attempt_decision import Decision, RecoveryStep, TaskFences
from orchestrator.agent_attempt_state import (
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    Fenced,
    FenceReason,
    HandedToOperator,
    Held,
    HoldReason,
    LeaseRefused,
    Owner,
    Released,
    RetryOrdered,
)
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_execution import AttemptRefused, AttemptUnresolved
from orchestrator.agent_host_health import BenchEscalated, HostHealth
from orchestrator.agent_ledger import AgentLedger, LedgerSnapshot
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_transport import RemoteCopyKept

__all__ = [
    'AgentRecovery', 'RecoveryEscalations', 'RecoveryPacing', 'RecoveryPassFailed', 'RecoveryTransport',
    'ResultPublisher', 'Ruling',
]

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


class RecoveryPassFailed(Exception):
    """A pass served every attempt it could, and these it could not."""

    def __init__(self, failures: Sequence[str]) -> None:
        super().__init__('; '.join(failures))


@dataclass(frozen=True, kw_only=True)
class RecoveryPacing:
    """How often a pass turns to an attempt that gets no further; the delay doubles each time."""

    first_retry_secs: float = 30.0
    max_retry_secs: float = 300.0
    concurrent_attempts: int = 4

    def after(self, delay_secs: float) -> float:
        return min(2 * delay_secs, self.max_retry_secs)


@dataclass(frozen=True)
class _Pace:
    standing: tuple[AttemptState, Owner]
    """Where the attempt stood then; once somebody else moved it, its time has come again."""
    delay_secs: float
    due_at: datetime


_NEXT_ACTION: Final[Mapping[HoldReason, str]] = MappingProxyType({
    HoldReason.WORKER_UNREACHABLE: 'bring the host back, or show that its worker can never act again and abandon',
    HoldReason.TERMINATION_UNPROVEN: "end the attempt's processes on the host, or isolate it and abandon",
    HoldReason.RESULT_UNAVAILABLE: 'make the sealed result readable on the host, or abandon what it holds',
    HoldReason.EFFECT_UNKNOWN: 'find out what the open tool calls did, and abandon with their outcomes',
    HoldReason.PUBLICATION_STALLED: 'see why the stored result is not published, then recover',
    HoldReason.PUBLICATION_CONFLICT: 'choose which version to keep, then recover or abandon',
    HoldReason.PROTOCOL_UNSUPPORTED: 'run a controller that speaks the protocol of the attempt, or abandon',
})


class AgentRecovery:
    """Recovers this project's remote attempts, and says which tasks they hold meanwhile."""

    def __init__(
        self, *, ledger: AgentLedger, transport: RecoveryTransport,
        live_claimants: Callable[[], Collection[str]], revoked_hosts: Callable[[], Collection[str]],
        escalations: RecoveryEscalations, publisher: ResultPublisher | None = None,
        pacing: RecoveryPacing | None = None,
    ) -> None:
        """*live_claimants* are the task claims whose workflows run in this process now.

        Without a *publisher* a stored result waits here until its time is up.
        """
        self._ledger = ledger
        self._transport = transport
        self._live_claimants = live_claimants
        self._revoked_hosts = revoked_hosts
        self._escalations = escalations
        self._publisher = publisher
        self._pacing = pacing or RecoveryPacing()
        self._paces: dict[uuid.UUID, _Pace] = {}
        self._turns: WeakValueDictionary[uuid.UUID, asyncio.Lock] = WeakValueDictionary()
        """Who talks to the worker of each attempt now; an entry lasts while somebody has it or waits."""
        self._closed: set[uuid.UUID] = set()
        """The ended attempts whose escalation this process has closed."""
        self._cleared: set[str] = set()
        """The open hosts whose last bench this process has cleared from the ladder."""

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

    # --- One pass ---

    async def reconcile(self) -> None:
        """Bring every lost attempt that is due as far as it goes now.

        Raises ``RecoveryPassFailed`` once all were served, naming those that
        met an error or cannot be read, and ``LedgerUnavailable``.
        """
        snapshot = await self._ledger.snapshot()
        self._forget_all_but(snapshot)
        slots = asyncio.Semaphore(self._pacing.concurrent_attempts)
        answers = await asyncio.gather(*(
            self._serve(record, snapshot.taken_at, slots) for record in snapshot.attempts
            if self._is_due(record, snapshot.taken_at)))
        failures = [failure for failure in answers if failure is not None]
        failures += [
            f'attempt {lost.request_id} of task {lost.task_id} cannot be read: {lost.detail}'
            for lost in snapshot.unreadable]
        failures += await self._tend_the_benches(snapshot.hosts)
        if failures:
            raise RecoveryPassFailed(failures)

    def _forget_all_but(self, snapshot: LedgerSnapshot) -> None:
        outstanding = {record.ref.request_id for record in snapshot.attempts}
        self._paces = {request: pace for request, pace in self._paces.items() if request in outstanding}
        self._closed &= outstanding

    def _is_due(self, record: AttemptRecord, now: datetime) -> bool:
        match self._judge(record).step:
            case RecoveryStep.WAIT:
                return False
            case RecoveryStep.NOTHING:
                return self._owes_a_close(record)
            case RecoveryStep.AWAIT_OPERATOR:
                return True
        pace = self._paces.get(record.ref.request_id)
        return pace is None or now >= pace.due_at or _standing(record) != pace.standing

    async def _serve(self, record: AttemptRecord, now: datetime, slots: asyncio.Semaphore) -> str | None:
        """Advance *record*'s attempt, and return what went wrong if that is an error in this code or the journal."""
        after, failure = record, None
        async with slots, self._turn(record.ref):
            try:
                after = await self._advance(record.ref)
            except Exception as error:
                logger.exception('attempt %s of task %s', record.ref.request_id, record.identity.task_id)
                failure = (
                    f'attempt {record.ref.request_id} of task {record.identity.task_id}: '
                    f'{type(error).__name__}: {error}')
        self._set_pace(record, after, now)
        return failure

    def _set_pace(self, before: AttemptRecord, after: AttemptRecord, now: datetime) -> None:
        last = self._paces.get(before.ref.request_id)
        moved = _standing(before) != _standing(after)
        delay = self._pacing.first_retry_secs if moved or last is None else self._pacing.after(last.delay_secs)
        due_at = now + timedelta(seconds=delay)
        if after.deadline is not None and after.deadline > now:
            due_at = min(due_at, after.deadline)
        self._paces[before.ref.request_id] = _Pace(_standing(after), delay, due_at)

    def _turn(self, ref: RequestRef) -> asyncio.Lock:
        """What keeps two callers from talking to one worker at the same time."""
        return self._turns.setdefault(ref.request_id, asyncio.Lock())

    async def _advance(self, ref: RequestRef) -> AttemptRecord:
        """Carry out each step the attempt needs, once, until it gets no further."""
        taken: set[RecoveryStep] = set()
        while True:
            record = await self._ledger.attempt(ref)
            decision = self._judge(record)
            if decision.step in taken:
                return record
            taken.add(decision.step)
            if self._owes_a_close(record):
                await self._escalations.close(record, _resolution(record))
                self._closed.add(ref.request_id)
            await self._carry_out(record, decision)

    async def _carry_out(self, record: AttemptRecord, decision: Decision) -> None:
        match decision.step:
            case RecoveryStep.RELEASE | RecoveryStep.FENCE:
                await self._end_the_workflows_turn(record, decision)
            case RecoveryStep.PROBE | RecoveryStep.COLLECT:
                await self._retrieve(record, decision)
            case RecoveryStep.PUBLISH:
                await self._publish(record, decision)
            case RecoveryStep.HOLD:
                await self._hold(record, decision)
            case RecoveryStep.ESCALATE:
                await self._hand_over(record, decision)
            case RecoveryStep.AWAIT_OPERATOR:
                await self._read_the_ruling(record)
            case RecoveryStep.REAP:
                await self._reap(record)
            case _:
                pass  # The others wait: for their workflow, or for their deadline.

    async def _retrieve(self, record: AttemptRecord, decision: Decision) -> CollectedAttempt | None:
        """The attempt's result, or None when it gets no further now; the journal has whatever the worker said."""
        try:
            return await self._transport.retrieve(record.ref, by=Owner.RECOVERY, reason=decision.detail)
        except (AttemptUnresolved, AttemptRefused, LeaseRefused) as stopped:
            logger.info('attempt %s gets no further now: %s', record.ref.request_id, stopped)
            return None

    async def _publish(self, record: AttemptRecord, decision: Decision) -> None:
        if self._publisher is None:
            return
        if (result := await self._retrieve(record, decision)) is None:
            return
        try:
            await self._publisher.publish(record, result)
        except LeaseRefused as moved:
            logger.warning('the publication of attempt %s was stopped: %s', record.ref.request_id, moved)

    async def _hold(self, record: AttemptRecord, decision: Decision) -> None:
        if decision.hold_reason is not None:
            await self._apply(record, Held(
                reason=decision.hold_reason, detail=decision.detail, next_action=_NEXT_ACTION[decision.hold_reason]))

    async def _hand_over(self, record: AttemptRecord, decision: Decision) -> None:
        # Filed before it is journaled: a crash in between files again, and is answered with the same record.
        escalation_id = await self._escalations.hand_over(record, decision.detail)
        if escalation_id is not None:
            await self._apply(record, HandedToOperator(escalation_id=escalation_id))

    async def _read_the_ruling(self, record: AttemptRecord) -> None:
        """Give recovery another window once the hold's escalation is closed, whoever closed it and however."""
        escalation_id = record.require_hold().escalation_id
        ruling = None if escalation_id is None else await self._escalations.ruling_on(escalation_id)
        if ruling is not None:
            await self._apply(record, RetryOrdered(operator=ruling.resolver, reason=ruling.text), by=Owner.OPERATOR)

    def _owes_a_close(self, record: AttemptRecord) -> bool:
        return not record.is_active and record.hold is not None and record.ref.request_id not in self._closed

    async def _reap(self, record: AttemptRecord) -> None:
        try:
            await self._transport.reap(record.ref)
        except (RemoteCopyKept, LeaseRefused) as kept:
            logger.info("the worker's copy of attempt %s stays for now: %s", record.ref.request_id, kept)

    # --- Benches ---

    async def _tend_the_benches(self, hosts: Sequence[HostHealth]) -> list[str]:
        """Escalate each new bench once, clear each that was lifted, and return what went wrong."""
        failures = []
        for health in hosts:
            try:
                await self._tend_the_bench(health)
            except Exception as error:
                logger.exception('the bench of agent host %s', health.host)
                failures.append(f'the bench of agent host {health.host}: {type(error).__name__}: {error}')
        return failures

    async def _tend_the_bench(self, health: HostHealth) -> None:
        host = health.host
        if health.is_benched:
            self._cleared.discard(host)
            if health.needs_escalation and (escalation_id := await self._escalations.raise_bench(health)) is not None:
                try:
                    await self._ledger.record_host(host, BenchEscalated(escalation_id=escalation_id))
                except ValueError as lifted:
                    logger.info('%s, so the next pass clears it', lifted)
        elif health.last_failure is not None and host not in self._cleared:
            await self._escalations.clear_bench(host)
            self._cleared.add(host)

    # --- The journal ---

    def _judge(self, record: AttemptRecord) -> Decision:
        return self._ledger.judge(
            record, live_claimants=self._live_claimants(), revoked_hosts=self._revoked_hosts())

    async def _apply(self, record: AttemptRecord, event: AttemptEvent, *, by: Owner = Owner.RECOVERY) -> None:
        try:
            applied = await self._ledger.apply(record.ref, event, by=by)
        except LeaseRefused as moved:
            logger.info('attempt %s changed meanwhile: %s', record.ref.request_id, moved)
            return
        if applied.changed:
            logger.warning(
                'attempt %s of task %s is now %s: %s', record.ref.request_id, record.identity.task_id,
                applied.record.state, event)


def _standing(record: AttemptRecord) -> tuple[AttemptState, Owner]:
    return record.state, record.owner


def _why_fenced(decision: Decision) -> str:
    if decision.attempt is None:
        return decision.detail
    attempt = decision.attempt
    return f'remote attempt {attempt.ref.request_id} on {attempt.host.name} is unresolved: {decision.detail}'


def _resolution(record: AttemptRecord) -> str:
    """How an attempt that has ended was resolved."""
    if record.release is not None:
        return f'released, because nothing was launched: {record.release.event.reason}'
    if record.abandonment is not None:
        given_up = record.abandonment.event
        return f'abandoned by {given_up.operator}: {given_up.reason}; lost: {given_up.loss}'
    return 'settled: its result is published'
