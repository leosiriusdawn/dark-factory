"""The CAS loop both merge paths run, driven through a scripted CasLoopPorts."""
from __future__ import annotations

from collections.abc import Iterable

import pytest

from orchestrator.git_ops import AdvanceOutcome
from orchestrator.merge_lane.cas_cursor import CasCursor, CasExhausted, RebasedTip
from orchestrator.merge_lane.cas_loop import (
    CasAdvanced,
    GateOpened,
    advance_past_lost_cas,
    cas_exhausted_reason,
    close_gate,
    open_gate,
)
from orchestrator.merge_lane.reverify_gate_decision import GateClearance
from orchestrator.merge_lane.types import OutcomeKind

_SHA = 'verified-merge-sha'
_BASE = 'verified-base-sha'
_TIP = RebasedTip(rebased_sha='rebased-sha', rebased_from='echo-main', rebased_onto='moved-main')

Row = tuple[OutcomeKind, int, GateClearance | None]


class _ScriptedPorts:
    def __init__(self, outcomes: Iterable[AdvanceOutcome], mains: Iterable[str] = ()) -> None:
        self._outcomes = iter(outcomes)
        self._mains = iter(mains)
        self.advanced: list[CasCursor] = []
        self.main_reads = 0
        self.rows: list[Row] = []
        self.spends: list[int] = []

    async def advance(self, cursor: CasCursor) -> AdvanceOutcome:
        self.advanced.append(cursor)
        return next(self._outcomes)

    async def main_sha(self) -> str:
        self.main_reads += 1
        return next(self._mains)

    def record(
        self, kind: OutcomeKind, *, attempt: int, gate_clearance: GateClearance | None = None,
    ) -> None:
        self.rows.append((kind, attempt, gate_clearance))

    def retry_spent(self, cursor: CasCursor) -> None:
        self.spends.append(cursor.spent)


def _lost() -> AdvanceOutcome:
    return AdvanceOutcome('cas_failed')


@pytest.mark.asyncio
class TestAdvancePastLostCas:
    async def test_each_lost_cas_spends_a_retry_and_retries_against_the_reread_main(
        self,
    ) -> None:
        advanced = AdvanceOutcome('advanced', advanced_sha=_SHA)
        ports = _ScriptedPorts([_lost(), _lost(), advanced], mains=['main-1', 'main-2'])
        start = CasCursor.start(_SHA, verified_on=_BASE)

        step = await advance_past_lost_cas(ports, start, budget=5)

        assert isinstance(step, CasAdvanced)
        assert step.advance == advanced
        assert (step.cursor.spent, step.cursor.expected_main) == (2, 'main-2')
        assert [c.expected_main for c in ports.advanced] == [_BASE, 'main-1', 'main-2']
        assert {(c.sha, c.verified_base) for c in ports.advanced} == {(_SHA, _BASE)}
        assert ports.rows == [(OutcomeKind.cas_retry, 1, None), (OutcomeKind.cas_retry, 2, None)]

    @pytest.mark.parametrize(
        'outcome',
        [AdvanceOutcome('not_descendant'), AdvanceOutcome('rebased_pending_reverify')],
        ids=['not_descendant', 'rebased_pending_reverify'],
    )
    async def test_any_other_result_is_handed_back_at_once(self, outcome: AdvanceOutcome) -> None:
        ports = _ScriptedPorts([outcome])
        start = CasCursor.start(_SHA, verified_on=_BASE)

        step = await advance_past_lost_cas(ports, start, budget=5)

        assert step == CasAdvanced(advance=outcome, cursor=start)
        assert ports.rows == []

    async def test_a_cas_lost_past_the_budget_is_exhausted(self) -> None:
        ports = _ScriptedPorts([_lost(), _lost(), _lost()], mains=['main-1', 'main-2'])

        step = await advance_past_lost_cas(ports, CasCursor.start(_SHA, verified_on=_BASE), budget=2)

        assert isinstance(step, CasExhausted)
        assert step.attempt == 3
        assert ports.rows[-1] == (OutcomeKind.cas_exhausted, 3, None)
        assert ports.main_reads == 2


class TestOpenGate:
    def test_a_rebase_spends_a_retry_and_spans_from_the_verified_base(self) -> None:
        ports = _ScriptedPorts([])
        cursor = CasCursor.start(_SHA, verified_on=_BASE, spent=1).lost_to('echo-main')

        opened = open_gate(ports, cursor, _TIP, budget=5)

        assert isinstance(opened, GateOpened)
        assert opened.cursor.spent == 2
        assert opened.span == cursor.span_to(_TIP)
        assert opened.span.rebased_from == _BASE
        assert ports.rows == []

    def test_a_rebase_past_the_budget_is_never_gated(self) -> None:
        ports = _ScriptedPorts([])

        opened = open_gate(
            ports, CasCursor.start(_SHA, verified_on=_BASE, spent=5), _TIP, budget=5,
        )

        assert isinstance(opened, CasExhausted)
        assert ports.rows == [(OutcomeKind.cas_exhausted, 6, None)]


def test_a_cleared_gate_advances_the_cursor_and_records_its_clearance() -> None:
    ports = _ScriptedPorts([])
    cursor = CasCursor.start(_SHA, verified_on=_BASE, spent=3)

    cleared = close_gate(ports, cursor, _TIP, GateClearance.disjoint)

    assert cleared == cursor.cleared_onto(_TIP)
    assert ports.rows == [(OutcomeKind.gate_retry, 3, GateClearance.disjoint)]


def test_the_exhaustion_reason_names_the_budget_and_the_task() -> None:
    assert cas_exhausted_reason('t-1', 5) == 'CAS retry limit exhausted after 5 attempts for task t-1'


class TestEachSpentRetryIsReported:
    """Every retry the loop spends reaches ``CasLoopPorts.retry_spent`` with the new
    total, so a landing can keep its budget across a restart (task 11061)."""

    @pytest.mark.asyncio
    async def test_each_lost_cas_reports_the_new_total(self) -> None:
        advanced = AdvanceOutcome('advanced', advanced_sha=_SHA)
        ports = _ScriptedPorts([_lost(), _lost(), advanced], mains=['main-1', 'main-2'])

        await advance_past_lost_cas(ports, CasCursor.start(_SHA, verified_on=_BASE), budget=5)

        assert ports.spends == [1, 2]

    def test_a_rebase_reports_its_spend(self) -> None:
        ports = _ScriptedPorts([])

        open_gate(ports, CasCursor.start(_SHA, verified_on=_BASE, spent=1), _TIP, budget=5)

        assert ports.spends == [2]

    def test_an_exhausting_spend_reports_nothing(self) -> None:
        ports = _ScriptedPorts([])

        opened = open_gate(
            ports, CasCursor.start(_SHA, verified_on=_BASE, spent=5), _TIP, budget=5,
        )

        assert isinstance(opened, CasExhausted)
        assert ports.spends == []
