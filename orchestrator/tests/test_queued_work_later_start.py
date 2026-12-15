"""The later-start question of plans/start-on-queued-work-prd.md 5.8, as pure functions.

A task whose old stack-base record names a dependency edge asks, at its next
start, where that work is: covered (landed, or its task's current attempt is
sealed), never landing (done or cancelled and not landed: re-cut), waiting
(requeue, uncounted) or unknown (requeue, uncounted). Lock edges are never
asked: the claim rebuilds them.
"""

from __future__ import annotations

import pytest

from orchestrator.attempt_register import AttemptState
from orchestrator.branch_stack import BaseEdge, EdgeKind
from orchestrator.landed_question import LandedAnswer
from orchestrator.queued_work_later_start import (
    DependencyAnswer,
    LaterStartRequeue,
    Proceed,
    Recut,
    Requeue,
    dependency_answer,
    dependency_edges_to_ask,
    later_start_verdict,
)
from orchestrator.queued_work_settle import SettleEntry, SettleEntryState

_BASE = 'b' * 40


def _edge(task: str, kind: EdgeKind = EdgeKind.DEPENDENCY) -> BaseEdge:
    """An edge to digit task *task*, whose tip is that digit repeated."""
    return BaseEdge(task, task * 40, kind)


class TestDependencyAnswer:
    @pytest.mark.parametrize('landed', [LandedAnswer.LANDED_AS_BUILT_ON, LandedAnswer.LANDED_CHANGED])
    @pytest.mark.parametrize('state', [None, AttemptState.WORKING, AttemptState.SEALED, AttemptState.ENDED])
    @pytest.mark.parametrize('status', [None, 'pending', 'done', 'cancelled'])
    def test_landed_work_is_covered_whatever_the_state_and_status(
        self, landed: LandedAnswer, state: AttemptState | None, status: str | None,
    ) -> None:
        assert dependency_answer(landed, state, status) is DependencyAnswer.COVERED

    @pytest.mark.parametrize('state', [None, AttemptState.SEALED])
    def test_an_unknown_landing_is_unknown(self, state: AttemptState | None) -> None:
        assert dependency_answer(LandedAnswer.UNKNOWN, state, 'done') is DependencyAnswer.UNKNOWN

    @pytest.mark.parametrize('status', [None, 'pending', 'done', 'cancelled'])
    def test_a_sealed_current_attempt_covers_work_not_landed(self, status: str | None) -> None:
        assert dependency_answer(LandedAnswer.NOT_LANDED, AttemptState.SEALED, status) is DependencyAnswer.COVERED

    @pytest.mark.parametrize('state', [None, AttemptState.WORKING, AttemptState.ENDED])
    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    def test_a_finished_task_whose_work_is_not_on_main_never_lands(
        self, state: AttemptState | None, status: str,
    ) -> None:
        assert dependency_answer(LandedAnswer.NOT_LANDED, state, status) is DependencyAnswer.NEVER_LANDS

    def test_an_unreadable_status_is_unknown(self) -> None:
        assert dependency_answer(LandedAnswer.NOT_LANDED, None, None) is DependencyAnswer.UNKNOWN

    @pytest.mark.parametrize('state', [None, AttemptState.WORKING])
    @pytest.mark.parametrize('status', ['pending', 'in-progress', 'blocked', 'deferred'])
    def test_an_unfinished_unsealed_task_waits(self, state: AttemptState | None, status: str) -> None:
        assert dependency_answer(LandedAnswer.NOT_LANDED, state, status) is DependencyAnswer.WAITS


class TestLaterStartVerdict:
    def test_no_answers_proceed(self) -> None:
        assert later_start_verdict([]) == Proceed()

    def test_every_edge_covered_proceeds(self) -> None:
        answers = [(_edge('1'), DependencyAnswer.COVERED), (_edge('2'), DependencyAnswer.COVERED)]

        assert later_start_verdict(answers) == Proceed()

    def test_a_never_landing_edge_recuts_naming_the_first_by_task_id(self) -> None:
        answers = [
            (_edge('3'), DependencyAnswer.NEVER_LANDS),
            (_edge('1'), DependencyAnswer.UNKNOWN),
            (_edge('2'), DependencyAnswer.NEVER_LANDS),
            (_edge('4'), DependencyAnswer.WAITS),
        ]

        assert later_start_verdict(answers) == Recut(_edge('2'))

    def test_an_unknown_edge_requeues_as_unknown(self) -> None:
        answers = [(_edge('1'), DependencyAnswer.WAITS), (_edge('2'), DependencyAnswer.UNKNOWN)]

        verdict = later_start_verdict(answers)

        assert isinstance(verdict, Requeue)
        assert verdict.reason is LaterStartRequeue.UNKNOWN

    def test_a_waiting_edge_requeues_as_a_dependency_unsealed(self) -> None:
        answers = [(_edge('1'), DependencyAnswer.COVERED), (_edge('2'), DependencyAnswer.WAITS)]

        verdict = later_start_verdict(answers)

        assert isinstance(verdict, Requeue)
        assert verdict.reason is LaterStartRequeue.DEPENDENCY_UNSEALED


class TestTheEdgesALaterStartAsks:
    def test_only_the_dependency_edges_of_a_stacked_entry(self) -> None:
        dependency, lock = _edge('1'), _edge('2', EdgeKind.LOCK)
        entry = SettleEntry(SettleEntryState.STACKED, _BASE, frozenset({dependency, lock}))

        assert dependency_edges_to_ask(entry) == (dependency,)

    def test_a_lock_only_entry_asks_none(self) -> None:
        entry = SettleEntry(SettleEntryState.STACKED, _BASE, frozenset({_edge('2', EdgeKind.LOCK)}))

        assert dependency_edges_to_ask(entry) == ()

    @pytest.mark.parametrize('entry', [
        SettleEntry(SettleEntryState.NOT_STACKED),
        SettleEntry(SettleEntryState.RECORDED_WITHOUT_EDGES, _BASE),
    ], ids=['not-stacked', 'recorded-without-edges'])
    def test_an_entry_with_no_edges_asks_none(self, entry: SettleEntry) -> None:
        assert dependency_edges_to_ask(entry) == ()

    def test_an_unreadable_entry_requeues_as_unknown(self) -> None:
        entry = SettleEntry(SettleEntryState.UNREADABLE, detail='ledger down')

        verdict = dependency_edges_to_ask(entry)

        assert isinstance(verdict, Requeue)
        assert verdict.reason is LaterStartRequeue.UNKNOWN
        assert 'ledger down' in verdict.detail
