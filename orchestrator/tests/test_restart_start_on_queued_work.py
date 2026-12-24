"""A later start of a task with a ledger record, across a restart (plans/start-on-queued-work-prd.md 5.8).

Rows 34 and 36 and the unknown answer, on the rig of
``_queued_work_launch_rig.py``: the real claim, then the real
``Harness._run_slot`` over a real repository, until the first agent call.
A restart is a second rig on the same repository, event store and
escalation queue, with a fresh Scheduler: each queued task's hold is
restored as recovery restores it, the start-up prune runs, and the
interrupted task is offered as the pending row the stranded reconcile's
revert leaves, carrying its metadata.  Edges compare as ``(task, kind, tip)``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _queued_work_launch_rig import AgentView, LaunchRig, build_launch_rig, pending
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _stacked_repo import (
    F_FILE,
    S_FILE,
    build_conflicting_replay,
    commit_files,
    fail_git_calls_starting,
    ledger_of,
    rev_parse,
)
from shared.early_start_mark import (
    EARLY_START_METADATA_KEY,
    dropped_early_start_mark,
    early_start_mark,
    has_early_start_mark,
)

from orchestrator.branch_stack import StackRecordState
from orchestrator.event_store import EventType
from orchestrator.queued_work_claim import QueuedWorkRefusal
from orchestrator.queued_work_launch import first_enqueued_at
from orchestrator.queued_work_main_conflicts import LedgerLoad, LedgerLoadState
from orchestrator.recut_ruling import RECUT_EXECUTED_KEY, RECUT_RULING_KEY
from orchestrator.requeue_cause import RequeueCause
from orchestrator.scheduler import RequeueLane
from orchestrator.task_write import MetadataWriteFailed
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

LOCK, DEPENDENCY = 'lock', 'dependency'
_STORED_PLACE = '1700000000.0'


def _seen(view: AgentView | None) -> AgentView:
    assert view is not None, 'the dispatch never reached its first agent call'
    return view


def _interrupted(task_id: str, *files: str, on: tuple[str, ...] = (), **metadata: object) -> dict:
    """*task_id*'s pending row after the stranded reconcile's revert: its early-start mark and *metadata* kept."""
    task = pending(task_id, *files)
    task['dependencies'] = list(on)
    task['metadata'].update({EARLY_START_METADATA_KEY: early_start_mark(), **metadata})
    return task


async def _base_and_edges(rig: LaunchRig, task_id: str) -> tuple[str, set[tuple[str, str, str]]]:
    ledger = ledger_of(rig.git_ops)
    base = (await ledger.read(f'task/{task_id}')).base
    assert base is not None, f'task/{task_id} has no stack-base record'
    edges = (await ledger.edges_of(base)).edges
    return base, {(edge.task, str(edge.kind), edge.tip) for edge in edges}


def _dispatched(rig: LaunchRig, task_id: str) -> list[dict]:
    return [
        row['data'] for row in rig.store.fetch_events_by_type_all_runs(EventType.early_start_dispatched, task_id=task_id)
    ]


async def _restart(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, before: LaunchRig,
    *, requeue_cap: int | None = None,
) -> LaunchRig:
    """A fresh Scheduler and Harness over *before*'s repository and stores, after the start-up prune."""
    after = await build_launch_rig(
        schedulers, tmp_path, monkeypatch, git_ops=before.git_ops, requeue_cap=requeue_cap,
    )
    await ledger_of(after.git_ops).prune_orphans()
    return after


def _statuses(rig: LaunchRig, statuses: dict[str, str]) -> None:
    """The task store answers *statuses* to a status read."""
    async def get_statuses(ids: list[str] | None = None) -> tuple[dict[str, str], Exception | None]:
        return ({i: statuses[i] for i in (ids or list(statuses)) if i in statuses}, None)

    rig.monkeypatch.setattr(rig.scheduler, 'get_statuses', AsyncMock(side_effect=get_statuses))


def _recut_writes(rig: LaunchRig, task_id: str) -> list[dict]:
    return [
        written for written in rig.mcp.metadata_written(task_id)
        if RECUT_RULING_KEY in written or RECUT_EXECUTED_KEY in written
    ]


class TestRow34RestartWhileWorking:
    async def test_a_lock_edge_is_rebuilt_on_the_holders_new_attempt(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await first.queue('S', ('f.py',), {'f.py': 's\n'})
        s_tip = await first.tip('S')
        _seen((await first.launch(pending('N', 'f.py'))).agent.view)
        await first.commit('N', {'n.py': 'n\n'})
        n_tip = await first.tip('N')
        old_base, old_edges = await _base_and_edges(first, 'N')
        assert old_edges == {('S', LOCK, s_tip)}
        await commit_files(first.repo, {'m.py': 'm\n'}, 'main moves while N works')

        second = await _restart(schedulers, tmp_path, monkeypatch, first)
        await second.queue('S', ('f.py',), {}, workflow=False)

        assert await second.tip('N') == n_tip
        assert await _base_and_edges(second, 'N') == (old_base, old_edges)
        assignment = await second.claim(_interrupted('N', 'f.py'))
        assert assignment is not None and assignment.task_id == 'N'
        assert {edge.built_on for edge in assignment.built_on} == {second.scheduler.attempts.current('S')}
        view = _seen((await second.run_slot(assignment)).agent.view)

        new_base, new_edges = await _base_and_edges(second, 'N')
        assert new_base != old_base
        assert new_edges == {('S', LOCK, s_tip)}
        assert await second.git_ops.is_ancestor(s_tip, new_base)
        assert await second.git_ops.is_ancestor(await second.main(), new_base)
        assert await second.git_ops.is_ancestor(new_base, view.head)
        assert (view.cwd / 'n.py').read_text() == 'n\n'
        first_start, second_start = _dispatched(second, 'N')
        assert second_start['base'] == new_base != first_start['base']
        assert {edge['task_id'] for edge in second_start['edges']} == {'S'}
        assert _recut_writes(second, 'N') == []

    async def test_a_dependency_recovered_sealed_is_built_on_again_and_not_recut(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await first.queue('P', ('p.py',), {'p.py': 'p\n'})
        p_tip = await first.tip('P')
        task = _interrupted('D', 'd.py', on=('P',))
        _seen((await first.launch(task)).agent.view)
        await first.commit('D', {'d.py': 'd\n'})
        await commit_files(first.repo, {'m.py': 'm\n'}, 'main moves while D works')

        second = await _restart(schedulers, tmp_path, monkeypatch, first)
        await second.queue('P', ('p.py',), {}, workflow=False)
        _statuses(second, {'P': 'in-progress'})

        view = _seen((await second.launch(task)).agent.view)

        _, edges = await _base_and_edges(second, 'D')
        assert edges == {('P', DEPENDENCY, p_tip)}
        assert await second.git_ops.is_ancestor(p_tip, view.head)
        assert (view.cwd / 'd.py').read_text() == 'd\n'
        assert _recut_writes(second, 'D') == []


async def _built_on_a_dependency_that_failed(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, requeue_cap: int | None = None,
) -> tuple[LaunchRig, str, str]:
    """D was launched built on queued P and committed; P's request failed and P was cancelled. The restarted rig, D's tip and P's tip."""
    first = await build_launch_rig(schedulers, tmp_path, monkeypatch, requeue_cap=requeue_cap)
    request = await first.queue('P', ('p.py',), {'p.py': 'p\n'}, workflow=False)
    p_tip = await first.tip('P')
    _seen((await first.launch(_interrupted('D', 'd.py', on=('P',)))).agent.view)
    _, edges = await _base_and_edges(first, 'D')
    assert edges == {('P', DEPENDENCY, p_tip)}
    await first.commit('D', {'d.py': 'd\n'})
    await first.answer(request, ok=False)
    assert first.scheduler.attempts.current('P') is None

    second = await _restart(schedulers, tmp_path, monkeypatch, first, requeue_cap=requeue_cap)
    _statuses(second, {'P': 'cancelled'})
    return second, await second.tip('D'), p_tip


def _cancelled(task_id: str, *files: str) -> dict:
    return {**pending(task_id, *files), 'status': 'cancelled'}


class TestRow36ADependencyThatWillNeverLand:
    async def test_the_task_is_recut_fresh_off_main(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig, d_tip, p_tip = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        task = _interrupted(
            'D', 'd.py', on=('P',), retry_ledger={'merge_first_enqueued_at': _STORED_PLACE},
        )
        rig.queued['P'] = _cancelled('P', 'p.py')

        assignment = await rig.claim(task)
        assert assignment is not None and assignment.task_id == 'D'
        view = _seen((await rig.run_slot(assignment)).agent.view)

        written = rig.mcp.metadata_written('D')
        [issued] = [w[RECUT_RULING_KEY] for w in written if RECUT_RULING_KEY in w]
        [executed] = [w for w in written if RECUT_EXECUTED_KEY in w]
        assert executed[RECUT_EXECUTED_KEY]['ruling_id'] == issued['ruling_id']
        assert executed['retry_ledger']['merge_first_enqueued_at'] is None
        assert {EARLY_START_METADATA_KEY: dropped_early_start_mark()} in written
        parked = executed[RECUT_EXECUTED_KEY]['parked_branch']
        # Quarantining the worktree may snapshot what it left uncommitted on top.
        assert parked and await rig.git_ops.is_ancestor(d_tip, await rev_parse(rig.repo, parked))
        assert (await ledger_of(rig.git_ops).read('task/D')).state is StackRecordState.ABSENT
        assert await rig.git_ops.is_ancestor(await rig.main(), view.head)
        assert not await rig.git_ops.is_ancestor(p_tip, view.head)

    async def test_the_fresh_dispatch_does_not_carry_the_cleared_first_enqueue_time(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Row 47 in memory too, and the dropped mark: the workflow reads ``assignment.task``, whose in-memory ledger wins over the store's."""
        rig, _, _ = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        task = _interrupted(
            'D', 'd.py', on=('P',),
            retry_ledger={'merge_first_enqueued_at': _STORED_PLACE},
            merge_first_enqueued_at=_STORED_PLACE,
        )
        rig.queued['P'] = _cancelled('P', 'p.py')

        assignment = await rig.claim(task)
        assert assignment is not None and assignment.task_id == 'D'
        _seen((await rig.run_slot(assignment)).agent.view)

        assert first_enqueued_at('D', assignment.task, now=5.0) == 5.0
        assert has_early_start_mark(assignment.task['metadata']) is False

    @pytest.mark.defect('review:12591:f5cd15a5f5c5')
    async def test_an_unknown_landing_requeues_uncounted_and_moves_nothing(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig, d_tip, _p_tip = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        record = await ledger_of(rig.git_ops).read('task/D')
        rig.queued['P'] = _cancelled('P', 'p.py')
        task = _interrupted('D', 'd.py', on=('P',))
        assignment = await rig.claim(task)
        assert assignment is not None and assignment.task_id == 'D'

        with pytest.MonkeyPatch.context() as faults:
            fail_git_calls_starting(faults, tmp_path / 'shim', 'cherry')
            run = await rig.run_slot(assignment)

        report = run.report
        assert report is not None
        assert report.outcome == WorkflowOutcome.REQUEUED
        assert report.requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN
        assert report.counts_against_requeue_cap is False
        assert any(w.task_id == 'D' and w.status == 'pending' for w in rig.status_writes)
        assert run.agent.view is None
        assert await rig.tip('D') == d_tip
        assert await ledger_of(rig.git_ops).read('task/D') == record
        assert _recut_writes(rig, 'D') == []

        # The requeue is recorded, uncounted, with its cause.
        [requeue] = rig.scheduler.requeue_history('D')
        assert requeue.requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN
        assert requeue.lane is RequeueLane.NON_COUNTING

        # The requeue cooldown is armed: D is not offered again until it passes.
        assert await rig.claim(task) is None
        rig.past_the_requeue_cooldown()
        again = await rig.claim(task)
        assert again is not None and again.task_id == 'D'


class TestUnknownsInARow:
    async def test_past_the_streak_alert_an_unknown_requeue_counts_though_every_claim_ends_the_escape(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Each claim ends the storm escape, so the later start bounds its own unknowns (queued_work_later_start.py::UnknownStreaks)."""
        rig, _d_tip, _p_tip = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        rig.queued['P'] = _cancelled('P', 'p.py')
        task = _interrupted('D', 'd.py', on=('P',))
        alert = rig.scheduler.config.early_start.requeue_streak_alert

        reports = []
        with pytest.MonkeyPatch.context() as faults:
            fail_git_calls_starting(faults, tmp_path / 'shim', 'cherry')
            for _ in range(alert + 1):
                assignment = await rig.claim(task)
                assert assignment is not None and assignment.task_id == 'D'
                report = (await rig.run_slot(assignment)).report
                assert report is not None and report.outcome == WorkflowOutcome.REQUEUED
                reports.append(report)
                rig.past_the_requeue_cooldown()

        assert [r.counts_against_requeue_cap for r in reports] == [False] * alert + [True]
        assert reports[-1].requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN_PERSISTS
        assert [r.lane for r in rig.scheduler.requeue_history('D')] == (
            [RequeueLane.NON_COUNTING] * alert + [RequeueLane.GENUINE]
        )

    async def test_a_cap_exhausted_by_counted_unknowns_starts_the_row_again_from_zero(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Cap exhaustion clears the requeue history so a human resolution starts from zero; the row of unknowns too."""
        rig, _d_tip, _p_tip = await _built_on_a_dependency_that_failed(
            schedulers, tmp_path, monkeypatch, requeue_cap=2,
        )
        rig.queued['P'] = _cancelled('P', 'p.py')
        task = _interrupted('D', 'd.py', on=('P',))
        alert = rig.scheduler.config.early_start.requeue_streak_alert

        with pytest.MonkeyPatch.context() as faults:
            fail_git_calls_starting(faults, tmp_path / 'shim', 'cherry')
            for _ in range(alert + 2):
                assignment = await rig.claim(task)
                assert assignment is not None and assignment.task_id == 'D'
                report = (await rig.run_slot(assignment)).report
                assert report is not None and report.outcome == WorkflowOutcome.REQUEUED
                rig.past_the_requeue_cooldown()

            assert report.counts_against_requeue_cap is True
            assert any(w.task_id == 'D' and w.status == 'blocked' for w in rig.status_writes), rig.status_writes
            assert rig.scheduler.requeue_history('D') == []

            # The operator unblocks D: it is pending again.
            assignment = await rig.claim(task)
            assert assignment is not None and assignment.task_id == 'D'
            report = (await rig.run_slot(assignment)).report

        assert report is not None and report.outcome == WorkflowOutcome.REQUEUED
        assert report.counts_against_requeue_cap is False
        assert report.requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN
        assert [r.lane for r in rig.scheduler.requeue_history('D')] == [RequeueLane.NON_COUNTING]

    async def test_a_recut_whose_ruling_the_store_refuses_is_an_unknown_in_the_row(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A re-cut that cannot be issued requeues as unknown: uncounted, until the row is past the alert."""
        rig, d_tip, _p_tip = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        rig.queued['P'] = _cancelled('P', 'p.py')
        task = _interrupted('D', 'd.py', on=('P',))
        rig.scheduler.config.early_start.requeue_streak_alert = 1
        _the_store_refuses_rulings(rig)

        reports = []
        for _ in range(2):
            assignment = await rig.claim(task)
            assert assignment is not None and assignment.task_id == 'D'
            run = await rig.run_slot(assignment)
            assert run.agent.view is None
            assert run.report is not None and run.report.outcome == WorkflowOutcome.REQUEUED
            reports.append(run.report)
            rig.past_the_requeue_cooldown()

        first, second = reports
        assert first.counts_against_requeue_cap is False
        assert first.requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN
        assert first.block_detail is not None
        assert first.block_detail.startswith('issuing the re-cut for dependency P failed: '), first.block_detail
        assert any(w.task_id == 'D' and w.status == 'pending' for w in rig.status_writes)
        assert second.counts_against_requeue_cap is True
        assert second.requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN_PERSISTS
        assert [r.lane for r in rig.scheduler.requeue_history('D')] == [RequeueLane.NON_COUNTING, RequeueLane.GENUINE]
        assert await rig.tip('D') == d_tip
        assert _recut_writes(rig, 'D') == []

    async def test_a_ruling_still_to_execute_ends_the_row(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A start carrying a ruling is not asked: it gets past the question, so the next unknown is the first in a row.

        The ruling is malformed, so the gate refuses it and moves nothing: D
        is still built on P, and the next start asks again.
        """
        rig, _d_tip, _p_tip = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        rig.queued['P'] = _cancelled('P', 'p.py')
        task = _interrupted('D', 'd.py', on=('P',))
        rig.scheduler.config.early_start.requeue_streak_alert = 1

        with pytest.MonkeyPatch.context() as faults:
            fail_git_calls_starting(faults, tmp_path / 'shim', 'cherry')
            assignment = await rig.claim(task)
            assert assignment is not None and assignment.task_id == 'D'
            report = (await rig.run_slot(assignment)).report
            assert report is not None and report.counts_against_requeue_cap is False
            rig.past_the_requeue_cooldown()

            ruled = _interrupted('D', 'd.py', on=('P',), **{RECUT_RULING_KEY: {'ruling_id': 'operator-1'}})
            assignment = await rig.claim(ruled)
            assert assignment is not None and assignment.task_id == 'D'
            report = (await rig.run_slot(assignment)).report
            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED
            assert report.block_reason == 'recut_ruling_refused'
            rig.past_the_requeue_cooldown()

            assignment = await rig.claim(task)
            assert assignment is not None and assignment.task_id == 'D'
            report = (await rig.run_slot(assignment)).report

        assert report is not None and report.outcome == WorkflowOutcome.REQUEUED
        assert report.counts_against_requeue_cap is False
        assert report.requeue_cause is RequeueCause.QUEUED_WORK_LATER_START_UNKNOWN


def _the_store_refuses_rulings(rig: LaunchRig) -> None:
    """The task store refuses a metadata patch that issues a re-cut ruling, and stores every other."""
    update_task = rig.scheduler.update_task

    async def refusing(task_id: str, metadata: str | dict, **kwargs: Any) -> None:
        if isinstance(metadata, dict) and RECUT_RULING_KEY in metadata:
            raise MetadataWriteFailed.refused(
                task_id, {'error': 'refused', 'error_type': 'LockCharterViolation'},
            )
        await update_task(task_id, metadata, **kwargs)

    rig.monkeypatch.setattr(rig.scheduler, 'update_task', refusing)


class TestARulingStillToExecute:
    @pytest.mark.defect('review:12591:35b819ed78d0')
    async def test_a_pending_ruling_is_executed_and_not_requeued_by_an_unknown_landing(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig, d_tip, p_tip = await _built_on_a_dependency_that_failed(schedulers, tmp_path, monkeypatch)
        rig.queued['P'] = _cancelled('P', 'p.py')
        ruling = {'ruling_id': 'operator-restart-recut-1', 'ruled_at': '2026-12-15T00:00:00+00:00'}
        task = _interrupted('D', 'd.py', on=('P',), **{RECUT_RULING_KEY: ruling})
        assignment = await rig.claim(task)
        assert assignment is not None and assignment.task_id == 'D'

        with pytest.MonkeyPatch.context() as faults:
            fail_git_calls_starting(faults, tmp_path / 'shim', 'cherry')
            run = await rig.run_slot(assignment)

        assert run.report is None or run.report.outcome != WorkflowOutcome.REQUEUED
        view = _seen(run.agent.view)
        written = rig.mcp.metadata_written('D')
        assert not any(RECUT_RULING_KEY in w for w in written), 'the human ruling was overwritten'
        [executed] = [w for w in written if RECUT_EXECUTED_KEY in w]
        assert executed[RECUT_EXECUTED_KEY]['ruling_id'] == ruling['ruling_id']
        parked = executed[RECUT_EXECUTED_KEY]['parked_branch']
        assert parked and await rig.git_ops.is_ancestor(d_tip, await rev_parse(rig.repo, parked))
        assert await rig.git_ops.is_ancestor(await rig.main(), view.head)
        assert not await rig.git_ops.is_ancestor(p_tip, view.head)


class TestALockEdgeIsNeverAsked:
    async def test_a_holder_cancelled_since_does_not_recut_the_task(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await first.queue('S', ('f.py',), {'f.py': 's\n'})
        _seen((await first.launch(pending('N', 'f.py'))).agent.view)
        await first.commit('N', {'n.py': 'n\n'})

        second = await _restart(schedulers, tmp_path, monkeypatch, first)
        _statuses(second, {'S': 'cancelled'})

        _seen((await second.launch(_interrupted('N', 'f.py'))).agent.view)

        assert _recut_writes(second, 'N') == []


def _rows(rig: LaunchRig, event_type: EventType, task_id: str) -> list[dict]:
    return [event['data'] for event in rig.store.fetch_events_by_type(event_type) if event['task_id'] == task_id]


class TestAReplayConflictOnMainSurvivesARestart:
    async def test_the_restarted_scheduler_offers_only_ordinary_starts_until_main_reverts_the_conflict(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """task/N's own commit rewrites f.py, which main rewrote after N's branch point; sealed S holds f.py."""
        first = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await build_conflicting_replay(first.git_ops, name='N')
        await first.queue('S', ('f.py',), {S_FILE: 's\n'})
        run = await first.launch(pending('N', 'f.py'))
        assert run.report is not None and run.report.outcome == WorkflowOutcome.REQUEUED
        assert [row['recorded'] for row in _rows(first, EventType.early_start_main_conflict, 'N')] == [True]
        refused = len(_rows(first, EventType.early_start_base_refused, 'N'))

        second = await _restart(schedulers, tmp_path, monkeypatch, first)
        await second.queue('S', ('f.py',), {}, workflow=False)

        assert await second.claim(pending('N', 'f.py')) is None
        assert second.scheduler.queued_work_main_conflict_ledger() == LedgerLoad(LedgerLoadState.LOADED)
        assert second.scheduler.queued_work_refusal('N') is QueuedWorkRefusal.MAIN_REPLAY_CONFLICT
        assert len(_rows(second, EventType.early_start_base_refused, 'N')) == refused

        await commit_files(second.repo, {F_FILE: 'a\n'}, 'main reverts f.py')
        second.clock.now += second.scheduler.config.early_start.settle_poll_secs
        assignment = await second.claim(pending('N', 'f.py'))

        assert [row['reason'] for row in _rows(second, EventType.early_start_main_conflict_lifted, 'N')] == [
            'resolved',
        ]
        assert assignment is not None and assignment.task_id == 'N' and assignment.built_on
        _seen((await second.run_slot(assignment)).agent.view)
        assert len(_dispatched(second, 'N')) == 1
