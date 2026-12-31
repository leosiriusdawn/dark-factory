"""The settle at merge entry, driven through the harness (plans/start-on-queued-work-prd.md section 5.6, task 12590).

On the boundary scene of ``_queued_work_settle_rig.py``: the real claim, the
real ``Harness._run_slot`` -> ``TaskWorkflow`` over a real repository, every
agent role scripted, and a real merge lane on the harness's merge queue, so
requests really land on main.
"""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _dispatch_base_scene import is_ancestor
from _orch_helpers import wait_responsive
from _queued_work_rig import pending
from _queued_work_settle_rig import (
    PAUSED_REPLAY_BRIEF,
    AgentCall,
    BoundaryScene,
    boundary_scene,
    conflict_answer,
    install_resolving_steward,
)
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from _stacked_repo import commit_files, git, ledger_of, merge_main_resolving
from _startup_harness import merge_lane_harness_factory
from _workflow_helpers import submit_blocking_l0
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.artifacts import TaskArtifacts
from orchestrator.attempt_register import AttemptState
from orchestrator.branch_stack import (
    BASE_EDGES_REF_NAMESPACE,
    STACK_BASE_REF_NAMESPACE,
    STACKED_ON_UNLANDED_BASE_REASON_PREFIX,
    StackRecordState,
)
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.merge_lane.types import MergeOutcome
from orchestrator.queued_work_settle import (
    SETTLE_AGENT_ROLE,
    UNKNOWN_CATEGORY,
    WAIT_CATEGORY,
)
from orchestrator.requeue_ledger import RequeueLane
from orchestrator.run_reports import TaskReport
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]


def _requests_of(scene: BoundaryScene, task_id: str) -> list:
    return [request for request in scene.requests if request.task_id == task_id]


class TestAnOrdinaryTask:
    async def test_merges_as_before_with_no_settle_event_and_a_request_not_submitted_by_a_settle(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            scene.agents.work['O'] = {'o.py': 'o\n'}
            main_before = await scene.main()

            report = await wait_responsive(scene.start(pending('O', 'o.py')), label="O's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert 'o.py' in await scene.git_ops.get_changed_files(main_before, await scene.main())
            [request] = _requests_of(scene, 'O')
            assert request.submitted_by_settle is False
            types = scene.event_types('O')
            assert not {
                EventType.early_start_waiting, EventType.early_start_settled, EventType.early_start_returned,
            } & set(types)


def _first_enqueue_stamped(scene: BoundaryScene, task_id: str) -> bool:
    return any(
        (written.get('retry_ledger') or {}).get('merge_first_enqueued_at')
        for written in scene.launch.mcp.metadata_written(task_id)
    )


def _row_ids(scene: BoundaryScene, event_type: EventType, task_id: str) -> list[int]:
    return [row['id'] for row in scene.events(event_type) if row['task_id'] == task_id]


def _attempt_state(scene: BoundaryScene, task_id: str) -> AttemptState | None:
    attempt = scene.register.current(task_id)
    return None if attempt is None else scene.register.state(attempt)


def _at_merge_entry(scene: BoundaryScene, task_id: str) -> bool:
    return any(
        row['task_id'] == task_id and row.get('phase') == 'merge'
        for row in scene.events(EventType.phase_enter)
    )


class TestRows17And39AWaitThenAReplayOntoMain:
    """Rows 17 and 39, invariants 5, 6 and 11: N waits sealed for S, then lands only its own commits."""

    async def test_n_waits_sealed_without_a_request_then_replays_onto_main_and_lands(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            s_request = await scene.queue_in_lane('S', {'f.py': 's\n'}, files=('f.py',))
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            n_slot = scene.start(pending('N', 'f.py'))

            await scene.until(
                lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot,
            )
            base = (await ledger_of(scene.git_ops).read('task/N')).base
            assert base is not None
            assert _attempt_state(scene, 'N') is AttemptState.SEALED
            assert _first_enqueue_stamped(scene, 'N')
            assert _requests_of(scene, 'N') == []
            assert not s_request.result.done()
            verifies_before_landing = scene.verify.count('N')

            s_outcome = await scene.land(s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert s_outcome.status == 'done', s_outcome
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            main = await scene.main()
            assert (await git(scene.git_ops.project_root, 'show', f'{main}:f.py')).strip() == 's\nn'
            assert not is_ancestor(scene.git_ops.project_root, base, main), 'the base landed with N'
            assert scene.verify.count('N') == verifies_before_landing, 'S landed as built on: no verify'
            assert (await ledger_of(scene.git_ops).read('task/N')).state is StackRecordState.ABSENT
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
            assert s_request.submitted_by_settle is False
            [settled] = _row_ids(scene, EventType.early_start_settled, 'N')
            assert settled < min(_row_ids(scene, EventType.merge_queued, 'N'))
            for task_id in ('S', 'N'):
                finalized = min(_row_ids(scene, EventType.merge_finalized, task_id))
                assert all(released > finalized for released in _row_ids(scene, EventType.lock_released, task_id))


async def _commit_on_main(scene: BoundaryScene, writes: dict[str, str], message: str) -> str:
    """Commit *writes* on main from a scratch worktree, then carry the main
    checkout's index and tree from the old main to the new one, as a landing
    does: the lane's merge guard reads a stale main checkout as WIP."""
    root = scene.git_ops.project_root
    old_main = await scene.main()
    scratch = root.parent / f'main-commit-{old_main[:12]}'
    await git(root, 'worktree', 'add', '--detach', str(scratch), old_main)
    await git(scratch, 'config', 'user.email', 'test@test.com')
    await git(scratch, 'config', 'user.name', 'Test')
    new_main = await commit_files(scratch, writes, message)
    await git(root, 'update-ref', 'refs/heads/main', new_main, old_main)
    await git(root, 'read-tree', '-m', '-u', old_main, new_main)
    await git(root, 'worktree', 'remove', '--force', str(scratch))
    return new_main


def _reviewer_calls(scene: BoundaryScene, task_id: str) -> int:
    return len([call for call in scene.agents.calls if call.task_id == task_id and call.role.startswith('reviewer')])


class TestABranchThatMergedMainCarriesItsResolvedTree:
    """Task 14699: N merges main over a conflict after S lands; the settle carries N's resolved tree onto that main."""

    async def _n_merged_main(
        self, scene: BoundaryScene, *, then: Callable[[], Any] | None = None,
    ) -> tuple[Any, asyncio.Task[TaskReport | None], dict[str, str]]:
        """S queued holding f.py; N's work, then S lands, main writes g.py, and N merges main resolving g.py."""
        s_request = await scene.queue_in_lane('S', {'f.py': 's\n'}, files=('f.py',))
        scene.agents.work['N'] = {'f.py': 's\nn\n', 'g.py': 'n\n'}
        seen: dict[str, str] = {}

        async def merge_main(worktree: Path) -> None:
            # S lands first: on a main that moved, the lane would land S's
            # commit re-applied, and N would no longer be built on a tip that is on main.
            s_outcome = await scene.land(s_request)
            assert s_outcome.status == 'done', s_outcome
            await _commit_on_main(scene, {'g.py': 'x\n'}, 'main writes g.py')
            seen['merged_main'] = await merge_main_resolving(worktree, {'g.py': 'x\nn\n'})
            if then is not None:
                await then()

        scene.agents.after_work['N'] = merge_main
        n_slot = scene.start(pending('N', 'f.py', 'g.py'))
        return s_request, n_slot, seen

    async def test_n_lands_its_resolved_tree_without_its_base_and_without_a_merger(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            root = scene.git_ops.project_root
            _, n_slot, seen = await self._n_merged_main(scene)
            await scene.until(lambda: 'merged_main' in seen, label='N merges main', slot=n_slot)
            n_base = (await ledger_of(scene.git_ops).read('task/N')).base
            assert n_base is not None
            await scene.until(lambda: _at_merge_entry(scene, 'N'), label='N reaches merge entry', slot=n_slot)
            verifies, reviews = scene.verify.count('N'), _reviewer_calls(scene, 'N')

            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert await _on_main(scene, 'g.py') == 'x\nn\n'
            assert await _on_main(scene, 'f.py') == 's\nn\n'
            assert not is_ancestor(root, n_base, await scene.main()), 'the base landed with N'
            assert _merger_calls(scene, 'N') == []
            assert scene.verify.count('N') == verifies, 'the carried tree is the verified tree'
            assert _reviewer_calls(scene, 'N') == reviews
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
            assert _first_enqueue_stamped(scene, 'N')
            [settled_id] = _row_ids(scene, EventType.early_start_settled, 'N')
            assert settled_id < min(_row_ids(scene, EventType.merge_queued, 'N'))
            [settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'N']
            assert settled['own_work'] == 'carried'
            finalized = min(_row_ids(scene, EventType.merge_finalized, 'N'))
            assert all(released > finalized for released in _row_ids(scene, EventType.lock_released, 'N'))

    async def test_n_still_lands_after_main_advanced_past_the_main_it_merged(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            root = scene.git_ops.project_root
            landed_a: list[str] = []

            async def land_a() -> None:
                a_request = await scene.queue_in_lane('A', {'a.py': 'a\n'}, files=('a.py',))
                a_outcome = await scene.land(a_request)
                assert a_outcome.status == 'done', a_outcome
                landed_a.append(await scene.main())

            _, n_slot, seen = await self._n_merged_main(scene, then=land_a)
            await scene.until(lambda: 'merged_main' in seen, label='N merges main', slot=n_slot)
            n_base = (await ledger_of(scene.git_ops).read('task/N')).base
            assert n_base is not None

            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert landed_a and landed_a[0] != seen['merged_main']
            assert await _on_main(scene, 'a.py') == 'a\n'
            assert await _on_main(scene, 'g.py') == 'x\nn\n'
            assert not is_ancestor(root, n_base, await scene.main()), 'the base landed with N'
            [settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'N']
            assert settled['own_work'] == 'carried'


class TestRow29AGatingEscalationAtMergeEntry:
    async def test_n_is_not_sealed_and_neither_replays_nor_submits_until_it_is_resolved(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            s_request = await scene.queue_in_lane('S', {'f.py': 's\n'}, files=('f.py',))
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            gates: list[Escalation] = []

            def gate_at_review(call: AgentCall) -> None:
                if call.task_id == 'N' and call.role.startswith('reviewer') and not gates:
                    gates.append(submit_blocking_l0(
                        scene.escalations, 'N', agent_role='implementer', category='design_concern',
                        summary='a gating question',
                    ))

            scene.agents.on_call = gate_at_review
            resolved_reads: list[str] = []
            read_by_task = scene.escalations.get_by_task

            def recording_read(task_id: str, *args: Any, **kwargs: Any) -> list[Escalation]:
                found = read_by_task(task_id, *args, **kwargs)
                if task_id == 'N' and kwargs.get('status') == 'resolved':
                    resolved_reads.append(task_id)
                return found

            monkeypatch.setattr(scene.escalations, 'get_by_task', recording_read)
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: _at_merge_entry(scene, 'N'), label='N reaches merge entry', slot=n_slot)
            await scene.until(lambda: bool(resolved_reads), label='N waits on the gating escalation', slot=n_slot)
            n_tip = await scene.tip('N')
            for _ in range(20):
                await asyncio.sleep(0)
            assert _attempt_state(scene, 'N') is AttemptState.WORKING
            assert _requests_of(scene, 'N') == []
            assert _row_ids(scene, EventType.early_start_waiting, 'N') == []
            assert await scene.tip('N') == n_tip

            scene.escalations.resolve(gates[0].id, 'answered', resolved_by='test')
            await scene.until(
                lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot,
            )
            await scene.land(s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report


_TEN = tuple(f'line {number}' for number in range(1, 11))


def _text(**lines: str) -> str:
    """Ten lines, with ``l<n>=...`` replacing line *n*, so two tasks can change one file apart."""
    text = list(_TEN)
    for name, value in lines.items():
        text[int(name[1:]) - 1] = value
    return '\n'.join(text) + '\n'


async def _seed(scene: BoundaryScene, *files: str) -> None:
    await commit_files(scene.git_ops.project_root, {name: _text() for name in files}, 'seed')


async def _on_main(scene: BoundaryScene, path: str) -> str:
    return (await git(scene.git_ops.project_root, 'show', f'main:{path}')) + '\n'


class TestRow18TheWorkLandedChanged:
    async def test_n_verifies_once_more_then_submits_and_lands(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s'), 's.txt': 's\n'})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's as landed\n'}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert scene.verify.count('N') == verifies + 1
            assert await _on_main(scene, 'f.py') == _text(l1='s', l10='n')
            [settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'N']
            assert settled['edges'] == [{'task_id': 'S', 'kind': 'lock', 'outcome': 'landed_changed'}]


class TestRow22TheWorkBuiltOnWasCancelled:
    async def test_n_replays_without_s_verifies_and_lands_and_s_keeps_its_commits(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            s_tip = await scene.tip('S')
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            scene.end('S')
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert scene.verify.count('N') == verifies + 1
            assert await _on_main(scene, 'f.py') == _text(l10='n')
            assert not is_ancestor(scene.git_ops.project_root, s_tip, await scene.main())
            assert await scene.tip('S') == s_tip


class TestAMainHealthFixWaitingOnAHaltedLane:
    """Task 14732: a fix built on a request waiting undecided in a halted lane is named at once, and only a fix."""

    @pytest.mark.parametrize('heal', [True, False], ids=['main-health-fix', 'ordinary'])
    async def test_the_wait_alarm_names_the_waiters_request_at_once_only_for_a_fix(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, heal: bool,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch, lane_as_merge_worker=True) as scene:
            await _seed(scene, 'f.py')
            scene.merge_worker.halt_lane('normal', 'main is red: the normal lane waits for its fix')
            s_request = await scene.queue_in_lane('S', {'f.py': _text(l1='s')}, files=('f.py',))
            await scene.lane.until(
                lambda: scene.merge_worker.halted_lane_waiter('S') is s_request,
                label="S's request waits in the halted normal lane", unresolved=(s_request,),
            )
            n_task = pending('N', 'f.py')
            # N's own request goes to the high lane, which stays open while the normal lane is halted.
            n_task['metadata'] = {
                **n_task['metadata'], 'merge_lane': 'high',
                **({'main_health_signature': 'sig-red-main'} if heal else {}),
            }
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(n_task)
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)

            alarms = scene.escalations.get_by_task('N', status='pending', agent_role=SETTLE_AGENT_ROLE)
            if heal:
                [alarm] = alarms
                assert alarm.category == WAIT_CATEGORY == 'merge_request_stuck'
                assert alarm.level == 1
                assert 'task S attempt' in alarm.detail
                assert s_request.request_id in alarm.detail
                assert 'normal' in alarm.detail
            else:
                assert alarms == [], 'an ordinary task waits for the fix to land: only the time arm names it'

            # The waiter's request was cancelled: its attempt drops out.
            scene.end('S')
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert scene.escalations.get_by_task('N', status='pending', agent_role=SETTLE_AGENT_ROLE) == []
            assert scene.merge_worker.is_lane_halted('normal'), 'nothing unhalted or preempted the waiter\'s lane'


class TestRow42OneCancelledOneQueued:
    async def test_n_restacks_onto_main_and_s2_waits_and_lands_after_s2(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py', 'g.py')
            await scene.launch.queue('S1', ('f.py',), {'f.py': _text(l1='s1')})
            s1_tip = await scene.tip('S1')
            s2_request = await scene.queue_in_lane('S2', {'g.py': _text(l1='s2')}, files=('g.py',))
            scene.agents.work['N'] = {'f.py': _text(l1='s1', l10='n'), 'g.py': _text(l1='s2', l10='n')}
            n_slot = scene.start(pending('N', 'f.py', 'g.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            scene.end('S1')
            await scene.until(lambda: scene.verify.count('N') > verifies, label='N re-stacks and verifies', slot=n_slot)
            await scene.until(
                lambda: _attempt_state(scene, 'N') is AttemptState.SEALED, label='N waits again', slot=n_slot,
            )
            assert _requests_of(scene, 'N') == []
            await scene.land(s2_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert await _on_main(scene, 'f.py') == _text(l10='n')
            assert await _on_main(scene, 'g.py') == _text(l1='s2', l10='n')
            assert not is_ancestor(scene.git_ops.project_root, s1_tip, await scene.main())
            assert min(_row_ids(scene, EventType.merge_finalized, 'S2')) < min(_row_ids(scene, EventType.merge_queued, 'N'))


class TestRow23ADependencyDropsOut:
    async def test_n_returns_to_pending_uncounted_with_its_branch_and_record(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await scene.launch.queue('P', ('p.py',), {'p.py': 'p\n'})
            scene.agents.work['N'] = {'n.py': 'n\n'}
            n_task = pending('N', 'n.py')
            n_task['dependencies'] = ['P']
            n_slot = scene.start(n_task)
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            scene.end('P')
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.REQUEUED, report
            assert report.counts_against_requeue_cap is False
            assert report.requeue_cause.value == 'queued_work_returned'
            pending_writes = [w for w in scene.launch.status_writes if w.task_id == 'N' and w.status == 'pending']
            assert pending_writes and all(write.held for write in pending_writes)
            assert not scene.scheduler.lock_table.is_held('N')
            assert scene.scheduler.requeue_history('N')[-1].lane is RequeueLane.NON_COUNTING
            assert scene.store.fetch_events_by_type(EventType.zero_progress_requeue) == []
            [returned] = [row['data'] for row in scene.events(EventType.early_start_returned) if row['task_id'] == 'N']
            assert returned['dependency'] == 'P'
            assert await scene.tip('N') == n_tip
            assert await ledger_of(scene.git_ops).read('task/N') == record


@pytest.mark.mocks_dry_run_unblock
class TestABlockedSettle:
    async def test_a_declined_conflict_blocks_n_naming_the_paths_and_leaves_its_branch(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            filed = [esc for esc in scene.escalations.get_by_task('N') if 'f.py' in f'{esc.summary} {esc.detail}']
            assert filed, scene.escalations.get_by_task('N')
            assert await scene.tip('N') == n_tip
            assert await ledger_of(scene.git_ops).read('task/N') == record
            assert _requests_of(scene, 'N') == []

    @pytest.mark.defect('review:12590:7786c1ee7842')
    async def test_a_steward_resolved_block_requeues_n_as_pending_with_no_merge_retry_stamp(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            install_resolving_steward(monkeypatch)
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.REQUEUED, report
            n_writes = [write.status for write in scene.launch.status_writes if write.task_id == 'N']
            assert n_writes and n_writes[-1] == 'pending', n_writes
            stamped = [written for written in scene.launch.mcp.metadata_written('N') if written.get('merge_retry_pending')]
            assert stamped == [], stamped
            assert await scene.tip('N') == n_tip
            assert await ledger_of(scene.git_ops).read('task/N') == record
            assert _requests_of(scene, 'N') == []


async def _resubmit(scene: BoundaryScene, task_id: str, request: asyncio.Future, commits: dict[str, str]) -> asyncio.Future:
    """*task_id*'s request is answered failed, it commits *commits* and submits again: its attempt reseals on a new tip."""
    await scene.launch.answer(request, ok=False)
    await scene.launch.commit(task_id, commits)
    return scene.launch.open_request(task_id)


def _first_enqueue_times(scene: BoundaryScene, task_id: str) -> set[str]:
    return {
        stamped
        for written in scene.launch.mcp.metadata_written(task_id)
        if (stamped := (written.get('retry_ledger') or {}).get('merge_first_enqueued_at'))
    }


@dataclass
class _AtDebugger:
    """What held when N's debugger was called: N's attempt state, whether N had submitted, its base commit and its tip."""

    states: list[AttemptState | None] = field(default_factory=list)
    requests: list[int] = field(default_factory=list)
    bases: list[str | None] = field(default_factory=list)
    heads: list[str] = field(default_factory=list)


def _watch_debugger(scene: BoundaryScene) -> _AtDebugger:
    seen = _AtDebugger()

    def on_call(call: AgentCall) -> None:
        if call.task_id == 'N' and call.role == 'debugger':
            seen.states.append(_attempt_state(scene, 'N'))
            seen.requests.append(len(_requests_of(scene, 'N')))
            seen.bases.append(TaskArtifacts.for_task(call.cwd, 'N').read_base_commit())
            seen.heads.append(call.head)

    scene.agents.on_call = on_call
    return seen


def _reviewed_after_debugger(scene: BoundaryScene, task_id: str) -> bool:
    calls = [call for call in scene.agents.calls if call.task_id == task_id]
    debugger = max(index for index, call in enumerate(calls) if call.role == 'debugger')
    return any(
        call.role.startswith('reviewer') and call.head != calls[debugger].head for call in calls[debugger + 1:]
    )


@dataclass(frozen=True)
class _NWaitsOnS:
    """Row 28's opening: N, built on queued S, waits at merge entry, with a verify red at the settle and in its debug loop."""

    s_request: asyncio.Future
    at_debugger: _AtDebugger
    n_slot: asyncio.Task[TaskReport | None]
    stamped: set[str]


async def _n_waits_on_s(scene: BoundaryScene) -> _NWaitsOnS:
    """S is queued; N edits S's file, is green at its task verify, and waits at merge entry on S."""
    await _seed(scene, 'f.py')
    s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
    scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
    # Green at the task verify, red at the settle, red again in the debug loop until the debugger fixes it.
    scene.verify.script['N'] = [True, False, False]
    at_debugger = _watch_debugger(scene)
    n_slot = scene.start(pending('N', 'f.py'))
    await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
    stamped = _first_enqueue_times(scene, 'N')
    return _NWaitsOnS(s_request, at_debugger, n_slot, stamped)


@dataclass(frozen=True)
class _WayBackAfterTheReplay:
    """How N's way back after the replay went: what held at its debugger, its first-enqueue stamps, S's landing and N's report."""

    at_debugger: _AtDebugger
    stamped: set[str]
    s_landed: str
    report: TaskReport | None


async def _go_back_after_the_replay(scene: BoundaryScene) -> _WayBackAfterTheReplay:
    """S lands changed while N waits; N's verify after the replay onto main is red, so N goes back to its debug loop, then lands."""
    waiting = await _n_waits_on_s(scene)

    s_landed = await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's as landed\n'}, waiting.s_request)
    report = await wait_responsive(waiting.n_slot, label="N's slot ends")
    return _WayBackAfterTheReplay(waiting.at_debugger, waiting.stamped, s_landed, report)


@dataclass(frozen=True)
class _WayBackAfterARestack:
    """How N's way back after a re-stack went: what held at its debugger, its first-enqueue stamps, S's resubmitted tip,
    N's request count while it waited again, and N's report."""

    at_debugger: _AtDebugger
    stamped: set[str]
    s_resubmitted: str
    n_requests_while_waiting_again: int
    report: TaskReport | None


async def _go_back_after_a_restack(scene: BoundaryScene) -> _WayBackAfterARestack:
    """S resubmits on a new tip while N waits; N's verify after the re-stack onto it is red, so N goes back to its debug
    loop, waits again at merge entry, then lands once S does."""
    waiting = await _n_waits_on_s(scene)
    at_debugger, n_slot = waiting.at_debugger, waiting.n_slot

    s_request = await _resubmit(scene, 'S', waiting.s_request, {'s.txt': 's again\n'})
    s_resubmitted = await scene.tip('S')
    await scene.until(lambda: bool(at_debugger.states), label='N goes back to its debugger', slot=n_slot)
    await scene.until(
        lambda: _attempt_state(scene, 'N') is AttemptState.SEALED and _at_merge_entry(scene, 'N'),
        label='N waits again at merge entry', slot=n_slot,
    )
    n_requests_while_waiting_again = len(_requests_of(scene, 'N'))
    await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's again\n'}, s_request)
    report = await wait_responsive(n_slot, label="N's slot ends")
    return _WayBackAfterARestack(at_debugger, waiting.stamped, s_resubmitted, n_requests_while_waiting_again, report)


def _debug_loop_green(scene: BoundaryScene) -> dict[str, Any]:
    """The data of N's last implement-site workflow_verify row: the debug loop's green."""
    greens = [
        row['data'] for row in scene.events(EventType.workflow_verify)
        if row['task_id'] == 'N' and row['data']['site'] == 'implement'
    ]
    return greens[-1]



class TestTheSettleVerifyRunsOutsideThePreEnqueueWindow:
    """Task 15057, 8438's shape: S resubmits on a new tip while N implements, so N re-stacks at merge entry.

    The re-stack's task-role verify must run with no pre-enqueue stamp held:
    Scheduler.merge_phase_ages is what
    orchestrator/src/orchestrator/harness.py::Harness._recover_stranded_merge_phases reads, and
    its threshold excludes a task-role verify.

    The boundary scene leaves config.pre_merge_reverify off, so every verify of N after its merge-phase entry
    is one of the settle's: the re-stack's, then the replay's verify_rerun once S lands changed.
    """

    async def test_the_restack_verify_holds_no_pre_enqueue_stamp(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            resubmitted: list[asyncio.Future] = []

            async def resubmit_s(_worktree: Path) -> None:
                resubmitted.append(await _resubmit(scene, 'S', s_request, {'s.txt': 's again\n'}))

            scene.agents.after_work['N'] = resubmit_s
            stamped_at_merge_phase_verify: list[bool] = []

            def on_verify(task_id: str) -> None:
                if task_id == 'N' and _at_merge_entry(scene, 'N'):
                    stamped_at_merge_phase_verify.append('N' in scene.scheduler.merge_phase_ages())

            scene.verify.on_call = on_verify
            n_slot = scene.start(pending('N', 'f.py'))

            await scene.until(
                lambda: _attempt_state(scene, 'N') is AttemptState.SEALED and _at_merge_entry(scene, 'N'),
                label='N re-stacks and waits on S at merge entry', slot=n_slot,
            )
            # The re-stack's verify only: S has not landed yet, so there is no replay.
            assert stamped_at_merge_phase_verify == [False], stamped_at_merge_phase_verify

            [s_again] = resubmitted
            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's again\n'}, s_again)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            [settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'N']
            assert settled['restacks'] == 1
            # The re-stack's verify, then the replay's verify_rerun onto the main S landed on changed.
            assert stamped_at_merge_phase_verify == [False, False], stamped_at_merge_phase_verify

class TestRow28TheWayBackToTheDebugLoop:
    """Row 28, PRD 5.6 step 5: a red verify at the settle sends the task back to its debug loop, not out of its slot."""

    async def test_a_red_verify_after_a_restack_goes_back_to_the_debugger_then_settles_and_lands(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            way_back = await _go_back_after_a_restack(scene)

            report = way_back.report
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert way_back.n_requests_while_waiting_again == 0
            assert way_back.at_debugger.states == [AttemptState.WORKING]
            assert way_back.at_debugger.requests == [0]
            assert _reviewed_after_debugger(scene, 'N')
            assert await _on_main(scene, 'f.py') == _text(l1='s', l10='n')
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
            assert _first_enqueue_times(scene, 'N') == way_back.stamped and len(way_back.stamped) == 1

    @pytest.mark.defect('followup:14114:e91dfd6f0e07b1c4')
    async def test_a_red_verify_after_a_restack_leaves_the_base_commit_on_the_new_stack_base_for_the_debug_loop(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The re-stack put the branch on a new stack base that carries S's resubmitted tip, so that is the base.

        Both copies of the base are read: the artifacts' at the debugger call,
        and the workflow's own on the workflow_verify row of the debug loop's green.
        """
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            way_back = await _go_back_after_a_restack(scene)

            report = way_back.report
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            root = scene.git_ops.project_root
            [base] = way_back.at_debugger.bases
            [head] = way_back.at_debugger.heads
            assert base is not None
            # On the history of the tip the debug loop works on, and carrying S's resubmitted tip, which neither the
            # dispatch-time stacked base nor main has.
            assert is_ancestor(root, base, head), (base, head)
            assert is_ancestor(root, way_back.s_resubmitted, base), (way_back.s_resubmitted, base)
            green = _debug_loop_green(scene)
            # The debug loop's green: its tip is the debugger's work on the tip the debugger was handed.
            assert green['tip_sha'] != head and is_ancestor(root, head, green['tip_sha']), green
            assert is_ancestor(root, green['base_sha'], green['tip_sha']), green

    async def test_a_red_verify_after_the_replay_goes_back_and_the_later_submission_is_the_settles(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            way_back = await _go_back_after_the_replay(scene)

            report = way_back.report
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert way_back.at_debugger.states == [AttemptState.WORKING]
            assert way_back.at_debugger.requests == [0]
            assert _reviewed_after_debugger(scene, 'N')
            assert await _on_main(scene, 'f.py') == _text(l1='s', l10='n')
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
            assert _first_enqueue_times(scene, 'N') == way_back.stamped and len(way_back.stamped) == 1

    @pytest.mark.defect('followup:12590:5dde09c7693b593b')
    async def test_a_red_verify_after_the_replay_leaves_the_base_commit_on_main_for_the_debug_loop(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The replay put the branch on main and dropped the stack-base record, so the base is main's, not the stacked base.

        Both copies of the base are read: the artifacts' at the debugger call,
        and the workflow's own on the workflow_verify row of the debug loop's green.
        """
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            way_back = await _go_back_after_the_replay(scene)

            report = way_back.report
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            root = scene.git_ops.project_root
            [base] = way_back.at_debugger.bases
            [head] = way_back.at_debugger.heads
            assert base is not None
            # On the history of the tip the debug loop works on, and no older than S's landing on main.
            assert is_ancestor(root, base, head), (base, head)
            assert is_ancestor(root, way_back.s_landed, base), (way_back.s_landed, base)
            green = _debug_loop_green(scene)
            # The debug loop's green: its tip is the debugger's work on the tip the debugger was handed.
            assert green['tip_sha'] != head and is_ancestor(root, head, green['tip_sha']), green
            assert is_ancestor(root, green['base_sha'], green['tip_sha']), green

    @pytest.mark.mocks_dry_run_unblock
    async def test_a_verify_budget_spent_on_the_way_back_blocks_n_as_verification_attempts_exhausted(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            scene.verify.script['N'] = [True] + [False] * 20
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)

            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's as landed\n'}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            assert 'debugger' in scene.agents.roles('N')
            assert any(
                'Verification attempts exhausted' in esc.summary for esc in scene.escalations.get_by_task('N')
            ), scene.escalations.get_by_task('N')
            assert _requests_of(scene, 'N') == []


def _merger_calls(scene: BoundaryScene, task_id: str) -> list[AgentCall]:
    return [call for call in scene.agents.calls if call.task_id == task_id and call.role == 'merger']


class TestRows26And27TheMergeConflictAgentAtTheSettle:
    """Rows 26 and 27: N's own commit conflicts with what S landed; the merger resolves the paused replay in place, or declines."""

    async def test_the_merger_resolves_the_paused_replay_and_n_verifies_submits_and_lands(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            scene.agents.resolutions['N'] = _text(l1='s', l9='x', l10='n')
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            [merger] = _merger_calls(scene, 'N')
            assert merger.cwd == scene.git_ops.worktree_base / 'N'
            assert merger.rebasing, 'the merger works inside the paused replay'
            assert merger.prompt.startswith(PAUSED_REPLAY_BRIEF), merger.prompt
            assert 'f.py' in merger.prompt
            assert scene.verify.count('N') == verifies + 1
            assert await _on_main(scene, 'f.py') == _text(l1='s', l9='x', l10='n')
            [settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'N']
            assert settled['conflict_resolved'] is True
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True

    @pytest.mark.mocks_dry_run_unblock
    async def test_a_declined_merger_blocks_n_naming_the_paths_with_its_branch_and_record_as_before(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            [merger] = _merger_calls(scene, 'N')
            assert merger.rebasing and merger.prompt.startswith(PAUSED_REPLAY_BRIEF), merger
            filed = [esc for esc in scene.escalations.get_by_task('N') if 'f.py' in f'{esc.summary} {esc.detail}']
            assert filed, scene.escalations.get_by_task('N')
            assert await scene.tip('N') == n_tip
            assert await ledger_of(scene.git_ops).read('task/N') == record
            assert _requests_of(scene, 'N') == []


class TestThePausedReplayBrief:
    """The brief the merger gets at the settle: resolve in place, stage, and nothing else."""

    async def test_it_names_the_paths_onto_the_task_and_the_disposition_tool(
        self, tmp_path: Path,
    ) -> None:
        briefing = BriefingAssembler(OrchestratorConfig(project_root=tmp_path))

        prompt = await briefing.build_paused_replay_prompt(('a.py', 'b/c.py'), 'abc123', 'Task: do it')

        for text in ('a.py', 'b/c.py', 'abc123', 'Task: do it', 'submit_merge_disposition', 'git add'):
            assert text in prompt, text


def _record_now(scene: BoundaryScene, task_id: str) -> str:
    """*task_id*'s stack-base record as it stands, read synchronously (from an agent-call hook)."""
    return subprocess.run(
        ['git', 'for-each-ref', '--format=%(objectname)', f'{STACK_BASE_REF_NAMESPACE}task/{task_id}'],
        cwd=scene.git_ops.project_root, capture_output=True, text=True, check=True,
    ).stdout.strip()


def _move_main_now(scene: BoundaryScene) -> None:
    """Main takes an empty commit, synchronously (from an agent-call hook)."""
    subprocess.run(
        ['git', '-c', 'user.email=test@test.com', '-c', 'user.name=Test', 'commit', '--allow-empty', '-m', 'main moves'],
        cwd=scene.git_ops.project_root, capture_output=True, check=True,
    )


@dataclass
class _LateRecord:
    """A branch's stack-base record as a late write leaves it: gone at the merge-entry read, back just after it."""

    base: str | None = None
    tip_at_entry: str | None = None


def _git_now(root: Path, *args: str) -> str:
    """``git <args>`` in *root*, synchronously (from an agent-call or scheduler hook)."""
    return subprocess.run(['git', *args], cwd=root, capture_output=True, text=True, check=True).stdout


def _write_record_late(
    scene: BoundaryScene, monkeypatch: pytest.MonkeyPatch, task_id: str, *, drop_edges: bool = False,
) -> _LateRecord:
    """*task_id*'s record is gone from its first review until its merge phase is entered.

    The record is forgotten when the first reviewer is called, and written
    back when the workflow notes its merge phase entered
    (Scheduler.note_merge_phase_entered), just after its merge-entry read.  So
    that read sees no record, and everything after it sees the record.  With
    *drop_edges* the edges of its base are gone too, so the record names no
    edge.
    """
    late = _LateRecord()
    root = scene.git_ops.project_root
    ref = f'{STACK_BASE_REF_NAMESPACE}task/{task_id}'

    def forget_at_review(call: AgentCall) -> None:
        if call.task_id != task_id or not call.role.startswith('reviewer') or late.base is not None:
            return
        late.base = _record_now(scene, task_id)
        assert late.base, f'task/{task_id} was not built on queued work'
        _git_now(root, 'update-ref', '-d', ref)
        if drop_edges:
            for edge_ref in _git_now(root, 'for-each-ref', '--format=%(refname)', f'{BASE_EDGES_REF_NAMESPACE}{late.base}/').split():
                _git_now(root, 'update-ref', '-d', edge_ref)

    entered = scene.scheduler.note_merge_phase_entered

    def write_back_at_merge_entry(entering: str, *args: Any, **kwargs: Any) -> Any:
        if entering == task_id and late.base is not None and late.tip_at_entry is None:
            _git_now(root, 'update-ref', ref, late.base)
            late.tip_at_entry = _git_now(root, 'rev-parse', f'task/{task_id}').strip()
        return entered(entering, *args, **kwargs)

    scene.agents.on_call = forget_at_review
    monkeypatch.setattr(scene.scheduler, 'note_merge_phase_entered', write_back_at_merge_entry)
    return late


async def _queue_s_and_start_n_with_a_late_record(
    scene: BoundaryScene, monkeypatch: pytest.MonkeyPatch,
    then: Callable[[_LateRecord], object] | None = None,
) -> tuple[Any, _LateRecord, asyncio.Task[TaskReport | None]]:
    """S queued on f.py, N built on it with a late record, started and settling after the lane's refusal.

    *then* runs once the late record is arranged, before N starts.
    """
    s_request = await scene.launch.queue('S', ('f.py',), {'f.py': 's\n'})
    scene.agents.work['N'] = {'f.py': 's\nn\n'}
    late = _write_record_late(scene, monkeypatch, 'N')
    if then is not None:
        then(late)
    n_slot = scene.start(pending('N', 'f.py'))
    await scene.until(
        lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')),
        label='N settles after the lane refuses its branch', slot=n_slot,
    )
    return s_request, late, n_slot


def _record_refs_at_merge_entry(
    scene: BoundaryScene, monkeypatch: pytest.MonkeyPatch, task_id: str, late: _LateRecord,
) -> dict[str, str]:
    """*task_id*'s record and its base's edge refs (refname -> object), as written back at its first merge entry."""
    snapshot: dict[str, str] = {}
    root = scene.git_ops.project_root
    entered = scene.scheduler.note_merge_phase_entered

    def snapshot_after_write_back(entering: str, *args: Any, **kwargs: Any) -> Any:
        result = entered(entering, *args, **kwargs)
        if entering == task_id and late.base is not None and late.tip_at_entry is not None and not snapshot:
            listed = _git_now(
                root, 'for-each-ref', '--format=%(refname) %(objectname)',
                f'{STACK_BASE_REF_NAMESPACE}task/{task_id}', f'{BASE_EDGES_REF_NAMESPACE}{late.base}/',
            )
            for line in listed.splitlines():
                ref, _, obj = line.partition(' ')
                snapshot[ref] = obj
        return result

    monkeypatch.setattr(scene.scheduler, 'note_merge_phase_entered', snapshot_after_write_back)
    return snapshot


def _restore_refs_at_next_put(
    scene: BoundaryScene, monkeypatch: pytest.MonkeyPatch, task_id: str, refs: dict[str, str],
) -> None:
    """At *task_id*'s next merge request from now on, *refs* are written back before the request is put."""
    root = scene.git_ops.project_root
    put = scene.merge_queue.put_nowait
    restored: list[str] = []

    def restoring_put(item: Any) -> None:
        if getattr(item, 'task_id', None) == task_id and not restored:
            restored.append(task_id)
            for ref, obj in refs.items():
                _git_now(root, 'update-ref', ref, obj)
        put(item)

    monkeypatch.setattr(scene.merge_queue, 'put_nowait', restoring_put)


class TestRow32TheBackstop:
    """Row 32, PRD 5.8 first paragraph: a branch that reaches the lane still built on unlanded work settles in its slot."""

    @pytest.mark.defect('followup:12590:cb58effb0bf2e54c')
    async def test_the_lanes_refusal_files_no_escalation_and_n_settles_resubmits_and_lands(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """On N's only merge attempt: the backstop settle is not counted against max_merge_retries."""
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            monkeypatch.setattr(scene.launch.harness.config, 'max_merge_retries', 1)
            s_request, late, n_slot = await _queue_s_and_start_n_with_a_late_record(scene, monkeypatch)
            [refused] = _requests_of(scene, 'N')
            answer = refused.result.result()
            assert answer.status == 'blocked' and answer.reason.startswith(STACKED_ON_UNLANDED_BASE_REASON_PREFIX), answer
            assert refused.submitted_by_settle is False
            assert scene.escalations.get_by_task('N') == []

            await scene.land_changed('S', {'f.py': 's\n'}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert scene.escalations.get_by_task('N') == []
            assert await _on_main(scene, 'f.py') == 's\nn\n'
            assert late.base is not None and not is_ancestor(scene.git_ops.project_root, late.base, await scene.main())
            [_, settled] = _requests_of(scene, 'N')
            assert settled.submitted_by_settle is True
            assert (await ledger_of(scene.git_ops).read('task/N')).state is StackRecordState.ABSENT

    async def test_a_second_refusal_as_stacked_in_one_merge_phase_blocks_n_naming_it_without_a_third_submission(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            monkeypatch.setattr(scene.launch.harness.config, 'max_merge_retries', 1)
            snapshots: list[dict[str, str]] = []
            s_request, _late, n_slot = await _queue_s_and_start_n_with_a_late_record(
                scene, monkeypatch,
                then=lambda late: snapshots.append(_record_refs_at_merge_entry(scene, monkeypatch, 'N', late)),
            )
            [refs] = snapshots
            assert f'{STACK_BASE_REF_NAMESPACE}task/N' in refs and len(refs) > 1, refs
            scene.answers['N'] = [MergeOutcome(
                'blocked',
                reason=f'{STACKED_ON_UNLANDED_BASE_REASON_PREFIX}: task/N carries commits of an unlanded base (scripted second refusal)',
            )]
            _restore_refs_at_next_put(scene, monkeypatch, 'N', refs)

            await scene.land_changed('S', {'f.py': 's\n'}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            [_, resubmitted] = _requests_of(scene, 'N')
            assert resubmitted.submitted_by_settle is True
            assert len(_row_ids(scene, EventType.early_start_settled, 'N')) == 1
            filed = scene.escalations.get_by_task('N')
            assert not any('Merge retries exhausted' in f'{esc.summary} {esc.detail}' for esc in filed), filed
            assert any(STACKED_ON_UNLANDED_BASE_REASON_PREFIX in esc.summary for esc in filed), filed
            # The record still standing is what shows the second-refusal block
            # ran: the ordinary blocked path settles again and drops it.
            assert (await ledger_of(scene.git_ops).read('task/N')).state is not StackRecordState.ABSENT

    @pytest.mark.mocks_dry_run_unblock
    async def test_a_record_naming_no_edge_keeps_todays_blocked_handling(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await scene.launch.queue('S', ('f.py',), {'f.py': 's\n'})
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            _write_record_late(scene, monkeypatch, 'N', drop_edges=True)

            report = await wait_responsive(scene.start(pending('N', 'f.py')), label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            filed = scene.escalations.get_by_task('N')
            assert any(STACKED_ON_UNLANDED_BASE_REASON_PREFIX in f'{esc.summary} {esc.detail}' for esc in filed), filed
            assert len(_requests_of(scene, 'N')) == 1
            assert _row_ids(scene, EventType.early_start_waiting, 'N') == []


class TestNoWholeBranchRebaseWhileARecordIsPresent:
    """While N's branch has a record, the settle's replay is the only replay of its own commits."""

    async def test_the_architects_blocking_dependency_recovery_leaves_the_tip_and_record(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': 's\n'})
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            scene.agents.blocking_dependencies['N'] = 'D'
            get_status = scene.scheduler.get_status

            async def d_is_done(task_id: str, *args: Any, **kwargs: Any) -> str | None:
                return 'done' if task_id == 'D' else await get_status(task_id, *args, **kwargs)

            monkeypatch.setattr(scene.scheduler, 'get_status', d_is_done)
            at_architect: list[tuple[str, str]] = []

            def on_call(call: AgentCall) -> None:
                if call.task_id == 'N' and call.role == 'architect':
                    at_architect.append((call.head, _record_now(scene, 'N')))
                    if len(at_architect) == 1:
                        _move_main_now(scene)

            scene.agents.on_call = on_call
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: len(at_architect) == 2, label='N plans again after the recovery', slot=n_slot)

            assert at_architect[1] == at_architect[0], 'the recovery rebased the whole branch'
            assert at_architect[0][1], 'N was built on queued work'
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            await scene.land_changed('S', {'f.py': 's\n'}, s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert await _on_main(scene, 'f.py') == 's\nn\n'

    @pytest.mark.mocks_dry_run_unblock
    async def test_the_conflict_path_of_a_resubmission_leaves_the_tip_and_record(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            await scene.launch.queue('S', ('f.py',), {'f.py': 's\n'})
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            late = _write_record_late(scene, monkeypatch, 'N')
            scene.answers['N'] = [conflict_answer('f.py conflicts with main')]

            report = await wait_responsive(scene.start(pending('N', 'f.py')), label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            [merger] = _merger_calls(scene, 'N')
            assert merger.head == late.tip_at_entry, 'the conflict path rebased the whole branch'
            assert await scene.tip('N') == late.tip_at_entry
            assert (await ledger_of(scene.git_ops).read('task/N')).base == late.base


def _alarm(queue: EscalationQueue, task_id: str, category: str, *, agent_role: str = SETTLE_AGENT_ROLE) -> str:
    return queue.submit(Escalation(
        id=queue.make_id(task_id), task_id=task_id, agent_role=agent_role, severity='blocking',
        category=category, summary=f'{category} of task {task_id}', detail='filed by a prior run', level=1,
    ))


class TestTheRestartDisposition:
    """PRD 5.8's restart table: a wait does not survive a restart, so neither do its alarms."""

    async def test_start_up_resolves_the_settles_pending_alarms_and_leaves_other_l1s(self, tmp_path: Path) -> None:
        make = merge_lane_harness_factory(tmp_path, real_steps=frozenset({'1c-settle-alarms'}))
        prior = EscalationQueue(tmp_path / 'escalations')
        waited = _alarm(prior, 'N', WAIT_CATEGORY)
        unknown = _alarm(prior, 'M', UNKNOWN_CATEGORY)
        other = _alarm(prior, 'N', WAIT_CATEGORY, agent_role='orchestrator')

        await make().run(prd_path=None, dry_run=True)

        after = EscalationQueue(tmp_path / 'escalations')
        for alarm in (waited, unknown):
            record = after.get(alarm)
            assert record is not None and record.status != 'pending', record
        kept = after.get(other)
        assert kept is not None and kept.status == 'pending', kept


class TestRow30AChain:
    """Row 30: M built on N built on S; each lands after what it was built on, M re-stacking once onto N's new tip."""

    async def test_s_then_n_then_m_land_in_order_and_m_restacks_once(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            s_request = await scene.queue_in_lane('S', {'f.py': 's\n'}, files=('f.py',))
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            scene.agents.work['M'] = {'f.py': 's\nn\nm\n'}
            # N's request waits in the lane until M has re-stacked onto it.
            scene.lane_verifier.held['N'] = asyncio.Event()
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            assert _attempt_state(scene, 'N') is AttemptState.SEALED
            m_slot = scene.start(pending('M', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'M')), label='M waits', slot=m_slot)
            m_verifies = scene.verify.count('M')

            await scene.land(s_request)
            await scene.until(lambda: bool(_requests_of(scene, 'N')), label='N settles and submits', slot=n_slot)
            await scene.until(
                lambda: scene.verify.count('M') > m_verifies and _attempt_state(scene, 'M') is AttemptState.SEALED,
                label='M re-stacks onto N and waits again', slot=m_slot,
            )
            assert _requests_of(scene, 'M') == []
            scene.lane_verifier.held['N'].set()
            n_report = await wait_responsive(n_slot, label="N's slot ends")
            m_report = await wait_responsive(m_slot, label="M's slot ends")

            assert n_report is not None and n_report.outcome == WorkflowOutcome.DONE, n_report
            assert m_report is not None and m_report.outcome == WorkflowOutcome.DONE, m_report
            assert await _on_main(scene, 'f.py') == 's\nn\nm\n'
            [m_settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'M']
            assert m_settled['restacks'] == 1, m_settled
            for task_id, built_on in (('N', ('S',)), ('M', ('S', 'N'))):
                first_queued = min(_row_ids(scene, EventType.merge_queued, task_id))
                for predecessor in built_on:
                    assert min(_row_ids(scene, EventType.merge_finalized, predecessor)) < first_queued, (task_id, predecessor)


def _point_record_at_a_blob(scene: BoundaryScene, task_id: str) -> None:
    """*task_id*'s stack-base ref names a blob, synchronously (from an agent-call hook): an unreadable record."""
    root = scene.git_ops.project_root
    blob = subprocess.run(
        ['git', 'hash-object', '-w', '--stdin'], input='not a commit\n', cwd=root,
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    subprocess.run(
        ['git', 'update-ref', f'{STACK_BASE_REF_NAMESPACE}task/{task_id}', blob], cwd=root, capture_output=True, check=True,
    )


def _settle_alarms(scene: BoundaryScene, task_id: str, category: str) -> list[Escalation]:
    return [
        esc for esc in scene.escalations.get_by_task(task_id, agent_role=SETTLE_AGENT_ROLE)
        if esc.category == category
    ]


class TestAnUnreadableEntryAtMergeEntry:
    """PRD 5.6 step 3, invariant 5: a marked task whose record cannot be read asks again; it never replays onto main."""

    @pytest.mark.defect('review:12590:6d8658acdc6d')
    async def test_n_files_the_unknown_streak_alarm_without_moving_then_waits_and_lands_once_readable(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            s_request = await scene.queue_in_lane('S', {'f.py': 's\n'}, files=('f.py',))
            scene.agents.work['N'] = {'f.py': 's\nn\n'}
            recorded: list[str] = []
            heads: list[str] = []

            def corrupt_at_review(call: AgentCall) -> None:
                if call.task_id == 'N' and call.role.startswith('reviewer'):
                    if not recorded:
                        recorded.append(_record_now(scene, 'N'))
                    heads.append(call.head)
                    _point_record_at_a_blob(scene, 'N')

            scene.agents.on_call = corrupt_at_review
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(
                lambda: bool(_settle_alarms(scene, 'N', UNKNOWN_CATEGORY)),
                label='N files the unknown-streak alarm', slot=n_slot,
            )

            assert recorded and recorded[0], 'N was built on queued work'
            assert _requests_of(scene, 'N') == []
            assert await scene.tip('N') == heads[-1]
            assert _row_ids(scene, EventType.early_start_waiting, 'N') == []
            assert _row_ids(scene, EventType.early_start_settled, 'N') == []

            await git(scene.git_ops.project_root, 'update-ref', f'{STACK_BASE_REF_NAMESPACE}task/N', recorded[0])
            await scene.until(
                lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot,
            )
            assert _requests_of(scene, 'N') == []
            await scene.land(s_request)
            report = await wait_responsive(n_slot, label="N's slot ends")

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert await _on_main(scene, 'f.py') == 's\nn\n'
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
