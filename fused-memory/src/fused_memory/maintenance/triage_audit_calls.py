"""The rules one audit run's reader calls obey (PRD plans/write-triage-shadow-prd.md §4, leaf ε).

:class:`ReaderCalls` is one run's calls, asked one at a time. Whatever a run
asks about (``maintenance/triage_audit.py::run_audit`` an epoch's separations,
``maintenance/triage_reader_proof.py`` a synthetic pair), every call goes
through :meth:`ReaderCalls.ask`, so the wall deadline, the daily call cap, a
route's back-off and latch, and the plan cap mean the same for all of them.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from fused_memory.maintenance.triage_audit_ledger import AuditLedger, RouteState, RunOutcome
from fused_memory.maintenance.triage_readers import (
    ROUTE_FAULTS,
    Question,
    ReaderCall,
    ReaderFault,
    ReaderId,
    ReaderItem,
    ReaderOutcome,
    ReaderRoute,
    ask_reader,
)

__all__ = ['CallsEnded', 'ReaderCalls']


class CallsEnded(Exception):
    """The run may make no further call; *outcome* (DEADLINE or BUDGET_EXHAUSTED) says why."""

    def __init__(self, outcome: RunOutcome) -> None:
        self.outcome = outcome
        super().__init__(outcome.value)


@dataclass
class ReaderCalls:
    """One run's reader calls: what bounds them, and the readers this run no longer asks."""

    ledger: AuditLedger
    #: The configured reader routes; an unconfigured reader has none.
    routes: Mapping[ReaderId, ReaderRoute]
    #: The transport each routed reader is asked on.
    transports: Mapping[ReaderId, ReaderCall]
    clock: Callable[[], datetime]
    deadline: datetime
    #: The run's counts; :meth:`ask` adds ``calls``, ``skipped``, ``unrouted`` and ``plan_capped``.
    counts: Counter[str]
    _shed: set[ReaderId] = field(default_factory=set, init=False)

    async def ask(self, reader: ReaderId, question: Question, item: ReaderItem) -> ReaderOutcome | None:
        """*reader*'s outcome on *question* about *item*; ``None`` when there is nothing to record.

        ``None`` means the reader has no route, was shed earlier in this run,
        is backing off or latched, or met its plan's cap. Raises
        :class:`CallsEnded` when the call could outrun the deadline or the
        day's cap is spent.
        """
        route = self.routes.get(reader)
        if route is None:
            self.counts['unrouted'] += 1
            return None
        if reader in self._shed:
            self.counts['skipped'] += 1
            return None
        at = self.clock()
        # A call whose timeout could carry it past the deadline would only be cut by the run's bound.
        if at + timedelta(seconds=route.call_timeout_seconds) > self.deadline:
            raise CallsEnded(RunOutcome.DEADLINE)
        health = await asyncio.to_thread(self.ledger.route_health, reader, at=at)
        if health.state is not RouteState.OPEN:
            self._shed.add(reader)
            self.counts['skipped'] += 1
            return None
        if not await asyncio.to_thread(self.ledger.charge_call, reader, at=at):
            raise CallsEnded(RunOutcome.BUDGET_EXHAUSTED)
        self.counts['calls'] += 1
        outcome = await ask_reader(route, question, item, call=self.transports[reader])
        return await self._keep_route_health(reader, outcome)

    async def _keep_route_health(self, reader: ReaderId, outcome: ReaderOutcome) -> ReaderOutcome | None:
        """Record what *outcome* says of *reader*'s route; ``None`` for a plan cap, which answered nothing."""
        at = self.clock()
        if outcome.fault is ReaderFault.PLAN_CAPPED:
            # A plan's cap is deferred, never a failure (Leo's rule, shared/src/shared/cli_invoke.py):
            # no reading is recorded, so the item stays due, and the back-off never counts toward the latch.
            assert outcome.retry_after is not None
            await asyncio.to_thread(self.ledger.record_plan_cap, reader, retry_after=outcome.retry_after, at=at)
            self._shed.add(reader)
            self.counts['plan_capped'] += 1
            return None
        if outcome.fault in ROUTE_FAULTS:
            assert outcome.fault is not None
            await asyncio.to_thread(
                self.ledger.record_fault, reader, outcome.fault, retry_after=outcome.retry_after, at=at,
            )
            # No inline retry: the rest of this reader's work waits for a later run's probe.
            self._shed.add(reader)
        else:
            await asyncio.to_thread(self.ledger.record_success, reader, at=at)
        return outcome
