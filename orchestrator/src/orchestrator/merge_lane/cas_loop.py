"""The CAS loop both merge paths run, on one retry budget and one set of merge_attempt rows.

A train (``worker.py::_advance_train``) and a single branch
(``worker.py::SpeculativeMergeWorker._advance_candidate``) land through the
same three steps over a :class:`~orchestrator.merge_lane.cas_cursor.CasCursor`:

- :func:`advance_past_lost_cas` advances until the CAS is not lost, spending
  one retry per lost CAS and re-reading main for the next attempt;
- :func:`open_gate` spends one retry for a rebase and spans the re-verify
  gate from the verified base;
- :func:`close_gate` makes a gate-cleared rebased tip the next candidate.

How a gate runs stays with the caller: a train awaits it inline, while a
single branch parks it across ``_finalize_inflight`` calls and may turn it
into a re-dispatch.  The caller reaches main and its own ``merge_attempt``
emitter through a :class:`CasLoopPorts` adapter, which also hears of every
retry spent, so a landing can keep its count across a restart.
"""
from __future__ import annotations

import dataclasses
from typing import Protocol

from orchestrator.git_ops import AdvanceOutcome
from orchestrator.merge_lane.cas_cursor import CasCursor, CasExhausted, GateSpan, RebasedTip
from orchestrator.merge_lane.reverify_gate_decision import GateClearance
from orchestrator.merge_lane.types import OutcomeKind


class CasLoopPorts(Protocol):
    """What the CAS loop needs from the path landing one candidate."""

    async def advance(self, cursor: CasCursor) -> AdvanceOutcome:
        """Journal *cursor*'s sha write-ahead, then CAS-advance main onto it from
        ``cursor.expected_main``, parking any rebase (``reverify_on_rebase=True``)."""
        ...

    async def main_sha(self) -> str:
        """main as it stands now."""
        ...

    def record(
        self, kind: OutcomeKind, *, attempt: int, gate_clearance: GateClearance | None = None,
    ) -> None:
        """Emit one ``merge_attempt`` row for this landing."""
        ...

    def retry_spent(self, cursor: CasCursor) -> None:
        """A retry was spent: *cursor* carries the new total."""
        ...


@dataclasses.dataclass(frozen=True)
class CasAdvanced:
    """An advance that did not lose its CAS, and the cursor it was made from."""

    advance: AdvanceOutcome
    cursor: CasCursor


@dataclasses.dataclass(frozen=True)
class GateOpened:
    """A rebase that spent its retry: the gate to run, and the cursor to close it on."""

    cursor: CasCursor
    span: GateSpan


async def advance_past_lost_cas(
    ports: CasLoopPorts, cursor: CasCursor, *, budget: int,
) -> CasAdvanced | CasExhausted:
    """Advance *cursor* until its CAS is not lost, or the budget runs out."""
    while True:
        adv = await ports.advance(cursor)
        if adv.result != 'cas_failed':
            return CasAdvanced(adv, cursor)
        spent = _spend_or_exhaust(ports, cursor, budget)
        if isinstance(spent, CasExhausted):
            return spent
        cursor = spent.lost_to(await ports.main_sha())
        ports.record(OutcomeKind.cas_retry, attempt=cursor.spent)


def open_gate(
    ports: CasLoopPorts, cursor: CasCursor, tip: RebasedTip, *, budget: int,
) -> GateOpened | CasExhausted:
    """Spend a retry for the rebase to *tip*, before any gate runs."""
    spent = _spend_or_exhaust(ports, cursor, budget)
    if isinstance(spent, CasExhausted):
        return spent
    return GateOpened(spent, spent.span_to(tip))


def close_gate(
    ports: CasLoopPorts, cursor: CasCursor, tip: RebasedTip, clearance: GateClearance,
) -> CasCursor:
    """*tip* cleared its gate as *clearance*: it is the candidate the next advance lands."""
    ports.record(OutcomeKind.gate_retry, attempt=cursor.spent, gate_clearance=clearance)
    return cursor.cleared_onto(tip)


def cas_exhausted_reason(task_id: str, budget: int) -> str:
    """The blocked reason of a single-branch landing whose retry budget ran out."""
    return f'CAS retry limit exhausted after {budget} attempts for task {task_id}'


def _spend_or_exhaust(
    ports: CasLoopPorts, cursor: CasCursor, budget: int,
) -> CasCursor | CasExhausted:
    spent = cursor.spend(budget)
    if isinstance(spent, CasExhausted):
        ports.record(OutcomeKind.cas_exhausted, attempt=spent.attempt)
    else:
        ports.retry_spent(spent)
    return spent
