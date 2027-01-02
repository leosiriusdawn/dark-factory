"""The one owner that carries out what ``decide`` says about an attempt its workflow lost.

``take_over`` ends the workflow's turn in the journal alone, so that a start
never waits for a machine. ``reconcile`` is one pass that brings every other
lost attempt as far as it goes now. ``recover`` and ``abandon`` are what an
operator can do with one of them. ``teardown_refusal`` and ``launch_refusal`` say
whether an attempt still holds a task; both are computed from the journal at
every call.

What may happen to an attempt is ``agent_attempt_state.py``'s, what to do next
is ``agent_attempt_decision.py``'s, and talking to the worker is the
transport's. This module only puts their answers in motion.

Contract: ``plans/remote-agent-workers-prd.md`` §4.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Final
from weakref import WeakValueDictionary

from orchestrator.agent_attempt_decision import (
    Decision,
    RecoveryStep,
    TaskFences,
    hold_reason_now,
)
from orchestrator.agent_attempt_state import (
    Abandoned,
    AttemptEvent,
    AttemptRecord,
    AttemptState,
    EffectOutcome,
    EffectReported,
    Fenced,
    FenceReason,
    HandedToOperator,
    Held,
    HoldReason,
    LeaseRefused,
    Owner,
    Refusal,
    Released,
    RetryOrdered,
    Termination,
)
from orchestrator.agent_collection import CollectedAttempt
from orchestrator.agent_execution import AttemptRefused, AttemptUnresolved
from orchestrator.agent_host_health import BenchEscalated, HostHealth
from orchestrator.agent_ledger import AgentLedger, LedgerSnapshot
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery_ports import (
    RecoveryEscalations,
    RecoveryTransport,
    ResultPublisher,
)
from orchestrator.agent_transport import RemoteCopyKept

__all__ = [
    'AbandonOrder', 'AgentRecovery', 'RecoveryPacing', 'RecoveryPassFailed', 'RecoveryReport',
]

logger = logging.getLogger(__name__)


@dataclass(frozen=True, kw_only=True)
class AbandonOrder:
    """An operator's decision to end an attempt without its result."""

    operator: str
    reason: str
    loss: str
    """What is given up with it."""
    termination: Termination | None = None
    """Why the old worker cannot act any more, unless the journal already shows it."""
    effects: Mapping[str, EffectOutcome] = field(default_factory=dict)
    """What each open tool call did, by its id."""
    discard_copy: bool = False
    """Whether to delete the worker's copy too, which may be the only one."""


@dataclass(frozen=True, kw_only=True)
class RecoveryReport:
    """Where one attempt stands after an operator's request."""

    request_id: str
    generation: int
    project_id: str
    task_id: str
    host: str
    state: str
    resolved: bool
    detail: str
    """How it was resolved, or what is still missing."""

    def to_dict(self) -> dict[str, object]:
        return dataclasses.asdict(self)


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
    HoldReason.EFFECT_UNKNOWN: 'find out what the open tool calls did, and recover with their outcomes',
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
                await self._retrieve(record, decision.detail)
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

    async def _retrieve(self, record: AttemptRecord, reason: str) -> CollectedAttempt | None:
        """The attempt's result, or None when it gets no further now; the journal has whatever the worker said."""
        try:
            return await self._transport.retrieve(record.ref, by=Owner.RECOVERY, reason=reason)
        except (AttemptUnresolved, AttemptRefused, LeaseRefused) as stopped:
            logger.info('attempt %s gets no further now: %s', record.ref.request_id, stopped)
            return None

    async def _publish(self, record: AttemptRecord, decision: Decision) -> None:
        if self._publisher is None:
            return
        if (result := await self._retrieve(record, decision.detail)) is None:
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

    # --- An operator's requests ---

    async def recover(
        self, ref: RequestRef, *, operator: str, reason: str,
        effects: Mapping[str, EffectOutcome] = MappingProxyType({}),
    ) -> RecoveryReport:
        """Try *ref*'s attempt again at once, whatever its pace, in a new window if it was handed over.

        *effects* is what the operator found out that its open tool calls did,
        by call id. ``LeaseRefused`` for an unknown or stale *ref*, for an
        effect that is not open, and while a live workflow drives the attempt;
        the journal is then as it was. One that has ended is only reported.
        """
        async with self._turn(ref):
            record = await self._ledger.attempt(ref)
            self._judge_for_an_operator(record)
            if record.is_active:
                orders = _outcomes_told(effects)
                if record.owner is Owner.OPERATOR:
                    orders.append((RetryOrdered(operator=operator, reason=reason), Owner.OPERATOR))
                if orders:
                    await self._ledger.apply_all(ref, orders)
                record = await self._advance(ref)
            return self._report(record)

    async def abandon(self, ref: RequestRef, order: AbandonOrder) -> RecoveryReport:
        """End *ref*'s attempt as *order* says, also when nobody has taken it over or held it yet.

        ``LeaseRefused`` while a live workflow drives the attempt, and when
        the proof or an outcome is missing; the journal is then as it was. An
        attempt that never launched anything is released instead.
        """
        async with self._turn(ref):
            record = await self._ledger.attempt(ref)
            decision = self._judge_for_an_operator(record)
            if decision.step is RecoveryStep.RELEASE:
                released = Released(reason=decision.detail)
                return self._report((await self._ledger.apply(ref, released, by=Owner.RECOVERY)).record)
            record = (await self._ledger.apply_all(ref, _giving_up(record, decision, order))).record
            return self._report(record, await self._clear_away(record, order))

    async def _clear_away(self, record: AttemptRecord, order: AbandonOrder) -> str:
        """Close an abandoned attempt's escalation, record what it cost and discard its copy if asked.

        Returns what came of it, in words.

        No failure here undoes the abandonment, so none is raised.
        """
        said = ''
        try:
            await self._escalations.close(record, _resolution(record))
            self._closed.add(record.ref.request_id)
        except Exception as error:
            logger.exception('the escalation of the abandoned attempt %s', record.ref.request_id)
            said += f'; its escalation is not closed yet: {error}'
        if self._publisher is not None and not record.never_launched:
            try:
                stored = None if record.stored is None else await self._retrieve(record, order.reason)
                await self._publisher.write_off(record, stored)
            except Exception as error:
                logger.exception('the cost of the abandoned attempt %s', record.ref.request_id)
                said += f'; its cost is not recorded: {error}'
        if order.discard_copy:
            try:
                await self._transport.reap(record.ref, discarded_by=order.operator)
                said += "; the worker's copy is discarded"
            except Exception as error:
                logger.warning(
                    'the copy of the abandoned attempt %s', record.ref.request_id,
                    exc_info=not isinstance(error, RemoteCopyKept))
                said += f"; the worker's copy is not known to be discarded: {error}"
        return said

    def _judge_for_an_operator(self, record: AttemptRecord) -> Decision:
        """What *record*'s attempt needs next; ``LeaseRefused`` while a live workflow drives it."""
        decision = self._judge(record)
        if decision.step is RecoveryStep.WAIT:
            raise record.refusal(Refusal.NOT_OWNER, 'its workflow drives it')
        return decision

    def _report(self, record: AttemptRecord, more: str = '') -> RecoveryReport:
        return RecoveryReport(
            request_id=str(record.ref.request_id), generation=record.ref.generation,
            project_id=record.identity.project_id, task_id=record.identity.task_id, host=record.host.name,
            state=record.state.value, resolved=not record.is_active,
            detail=(self._what_is_missing(record) if record.is_active else _resolution(record)) + more)

    def _what_is_missing(self, record: AttemptRecord) -> str:
        missing = f'unresolved: {self._judge(record).detail}'
        if record.hold is None:
            return missing
        cause = record.hold.cause
        return f'{missing}; held as {cause.reason}: {cause.detail}; next: {cause.next_action}'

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


def _giving_up(record: AttemptRecord, decision: Decision, order: AbandonOrder) -> list[tuple[AttemptEvent, Owner]]:
    """Everything that ends *record*'s attempt as *order* says, with the takeover and the hold that are still missing."""
    events: list[tuple[AttemptEvent, Owner]] = []
    if decision.fence_reason is not None:
        events.append((Fenced(reason=decision.fence_reason, detail=decision.detail), Owner.RECOVERY))
    if record.is_active and record.state is not AttemptState.HELD:
        held = Held(
            reason=hold_reason_now(record), detail=f'{order.operator} gives it up: {order.reason}',
            next_action='abandon')
        events.append((held, Owner.RECOVERY))
    events += _outcomes_told(order.effects)
    given_up = Abandoned(
        operator=order.operator, reason=order.reason, loss=order.loss, termination=order.termination)
    return [*events, (given_up, Owner.OPERATOR)]


def _outcomes_told(effects: Mapping[str, EffectOutcome]) -> list[tuple[AttemptEvent, Owner]]:
    """What an operator says that tool calls did, by call id."""
    return [
        (EffectReported(call_id=call_id, outcome=outcome), Owner.OPERATOR) for call_id, outcome in effects.items()]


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
