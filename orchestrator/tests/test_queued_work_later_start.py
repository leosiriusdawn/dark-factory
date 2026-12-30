"""The later-start question of plans/start-on-queued-work-prd.md 5.8, as pure functions and of a real repository.

A task whose old stack-base record names a dependency edge asks, at its next
start, where that work is: covered (landed, or its task's current attempt is
sealed), never landing (done or cancelled and not landed: re-cut), waiting
(requeue, uncounted) or unknown (requeue, uncounted). Lock edges are never
asked: the claim rebuilds them.

The pure decisions are tested on their own; :func:`ask_later_start` is also
asked of the settle's module scene (``_queued_work_settle_rig``), a real
repository and ledger restarted through a fresh scheduler.  The row of
unknowns the scheduler holds is also checked against a real scheduler's tick
(``_queued_work_rig``): it ends with its task.
"""

from __future__ import annotations

import pytest
from _queued_work_rig import Rig, build_rig, offer, running, store_rows
from _queued_work_settle_rig import (
    N,
    Settling,
    VirtualWait,
    build_settle_scene,
    restart_settle_scene,
)
from _scheduler_owner import schedulers as schedulers

from orchestrator.attempt_register import AttemptState
from orchestrator.branch_stack import BaseEdge, EdgeKind
from orchestrator.git_ops import _run
from orchestrator.landed_question import LandedAnswer
from orchestrator.lock_table import EdgeKind as LockEdgeKind
from orchestrator.queued_work_later_start import (
    DependencyAnswer,
    LaterStartRequeue,
    Proceed,
    Recut,
    Requeue,
    UnknownStreaks,
    ask_later_start,
    dependency_answer,
    dependency_edges_to_ask,
    later_start_verdict,
    requeue_cause_of,
)
from orchestrator.queued_work_settle import SettleEntry, SettleEntryState
from orchestrator.requeue_cause import UNCOUNTED_REQUEUE_CAUSES, RequeueCause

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


_UNKNOWN = Requeue(LaterStartRequeue.UNKNOWN)
_WAITS = Requeue(LaterStartRequeue.DEPENDENCY_UNSEALED)


class TestUnknownStreaks:
    def test_only_an_unknown_past_the_threshold_in_a_row_counts(self) -> None:
        streaks = UnknownStreaks()

        assert [streaks.observe('7', _UNKNOWN, 2) for _ in range(4)] == [False, False, True, True]

    @pytest.mark.parametrize('verdict', [Proceed(), Recut(_edge('1'))], ids=['proceed', 'recut'])
    def test_getting_past_the_question_ends_the_row(self, verdict: Proceed | Recut) -> None:
        streaks = UnknownStreaks()
        streaks.observe('7', _UNKNOWN, 1)
        streaks.observe('7', _UNKNOWN, 1)

        assert streaks.observe('7', verdict, 1) is False
        assert streaks.observe('7', _UNKNOWN, 1) is False

    def test_a_wait_does_not_lengthen_the_row(self) -> None:
        streaks = UnknownStreaks()

        assert [streaks.observe('7', _WAITS, 1) for _ in range(5)] == [False] * 5
        assert streaks.observe('7', _UNKNOWN, 1) is False

    def test_a_wait_does_not_end_the_row(self) -> None:
        streaks = UnknownStreaks()
        streaks.observe('7', _UNKNOWN, 1)
        streaks.observe('7', _WAITS, 1)

        assert streaks.observe('7', _UNKNOWN, 1) is True

    def test_rows_are_per_task(self) -> None:
        streaks = UnknownStreaks()
        streaks.observe('7', _UNKNOWN, 1)

        assert streaks.observe('8', _UNKNOWN, 1) is False

    def test_forgetting_a_task_ends_its_row(self) -> None:
        streaks = UnknownStreaks()
        streaks.observe('7', _UNKNOWN, 1)
        streaks.observe('7', _UNKNOWN, 1)

        streaks.forget('7')

        assert streaks.observe('7', _UNKNOWN, 1) is False

    def test_the_tasks_in_a_row_are_those_with_an_unknown_not_yet_ended(self) -> None:
        streaks = UnknownStreaks()
        streaks.observe('7', _UNKNOWN, 1)
        streaks.observe('8', _UNKNOWN, 1)
        streaks.observe('9', _WAITS, 1)
        streaks.observe('8', Proceed(), 1)

        assert streaks.tasks == frozenset({'7'})


@pytest.mark.usefixtures('code_default_config')
@pytest.mark.asyncio
@pytest.mark.medium
class TestTheSchedulersRowEndsWithItsTask:
    """The scheduler forgets the row of a task the store reports finished, as it does the storm escape: a reopened task starts from zero."""

    def _in_a_row(self, schedulers, tmp_path, monkeypatch) -> tuple[Rig, int]:
        rig = build_rig(schedulers, tmp_path, monkeypatch)
        alert = rig.scheduler.config.early_start.requeue_streak_alert
        assert [rig.scheduler.observe_later_start('N', _UNKNOWN) for _ in range(alert)] == [False] * alert
        return rig, alert

    @pytest.mark.parametrize('status', ['done', 'cancelled'])
    async def test_a_task_the_store_reports_finished_starts_its_row_again_from_zero(
        self, schedulers, tmp_path, monkeypatch, status: str,
    ) -> None:
        rig, _alert = self._in_a_row(schedulers, tmp_path, monkeypatch)
        store_rows(rig.scheduler, statuses={'N': status})
        offer(rig.scheduler, running('S', 's.py'))

        assert await rig.scheduler.acquire_next() is None

        # Reopened by an operator: its next unknown is the first in a row.
        assert rig.scheduler.observe_later_start('N', _UNKNOWN) is False

    async def test_a_task_absent_but_not_finished_keeps_its_row(self, schedulers, tmp_path, monkeypatch) -> None:
        rig, _alert = self._in_a_row(schedulers, tmp_path, monkeypatch)
        store_rows(rig.scheduler, statuses={'N': 'blocked'})
        offer(rig.scheduler, running('S', 's.py'))

        assert await rig.scheduler.acquire_next() is None

        assert rig.scheduler.observe_later_start('N', _UNKNOWN) is True


class TestRequeueCauseOf:
    @pytest.mark.parametrize('reason', list(LaterStartRequeue))
    def test_a_later_start_requeue_is_uncounted(self, reason: LaterStartRequeue) -> None:
        assert requeue_cause_of(reason) in UNCOUNTED_REQUEUE_CAUSES

    def test_a_counted_unknown_has_a_counted_cause(self) -> None:
        cause = requeue_cause_of(LaterStartRequeue.UNKNOWN, counted=True)

        assert cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN_PERSISTS
        assert cause not in UNCOUNTED_REQUEUE_CAUSES


@pytest.mark.usefixtures('code_default_config')
@pytest.mark.asyncio
@pytest.mark.medium
class TestALaterStartAfterARestack:
    """A later start of a task whose record names a base a settle re-stacked it onto, after a restart."""

    @pytest.mark.defect('followup:12591:09a8f30c45fd2bce')
    async def test_a_dependency_of_a_restacked_base_is_answered_not_unknown(self, schedulers, tmp_path, monkeypatch):
        scene = await build_settle_scene(
            schedulers, tmp_path, monkeypatch, built_on=(('P', LockEdgeKind.DEPENDENCY),),
        )
        scene.reopen('P')
        await scene.reseal('P', new_tip=True)
        settling = Settling(scene, VirtualWait(scene.clock))
        await settling.start()
        await settling.waits(1)
        assert (await scene.ledger.read('task/N')).base != scene.base, 'the settle re-stacked N'
        await settling.stop()

        after = await restart_settle_scene(scene, schedulers, tmp_path, monkeypatch)

        verdict = await ask_later_start(
            N, git_ops=after.git_ops, run=_run, scheduler=after.rig.scheduler, rows=after.store,
        )

        assert verdict == Proceed(), "P's current attempt is sealed, so its work is covered"
