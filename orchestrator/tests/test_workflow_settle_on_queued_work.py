"""The settle at merge entry, driven through the harness (plans/start-on-queued-work-prd.md section 5.6, task 12590).

On the boundary scene of ``_queued_work_settle_rig.py``: the real claim, the
real ``Harness._run_slot`` -> ``TaskWorkflow`` over a real repository, every
agent role scripted, and a real merge lane on the harness's merge queue, so
requests really land on main.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from _dispatch_base_scene import is_ancestor
from _queued_work_rig import pending
from _queued_work_settle_rig import PAUSED_REPLAY_BRIEF, AgentCall, BoundaryScene, boundary_scene
from _stacked_repo import commit_files, git, ledger_of
from _workflow_helpers import submit_blocking_l0
from escalation.models import Escalation

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.attempt_register import AttemptState
from orchestrator.branch_stack import StackRecordState
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.scheduler import RequeueLane
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]


def _requests_of(scene: BoundaryScene, task_id: str) -> list:
    return [request for request in scene.requests if request.task_id == task_id]


class TestAnOrdinaryTask:
    async def test_merges_as_before_with_no_settle_event_and_a_request_not_submitted_by_a_settle(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            scene.agents.work['O'] = {'o.py': 'o\n'}
            main_before = await scene.main()

            report = await asyncio.wait_for(scene.start(pending('O', 'o.py')), 60)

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
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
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
            report = await asyncio.wait_for(n_slot, 60)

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


class TestRow29AGatingEscalationAtMergeEntry:
    async def test_n_is_not_sealed_and_neither_replays_nor_submits_until_it_is_resolved(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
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
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: _at_merge_entry(scene, 'N'), label='N reaches merge entry', slot=n_slot)
            n_tip = await scene.tip('N')
            for _ in range(10):
                await asyncio.sleep(0.05)
            assert _attempt_state(scene, 'N') is AttemptState.WORKING
            assert _requests_of(scene, 'N') == []
            assert _row_ids(scene, EventType.early_start_waiting, 'N') == []
            assert await scene.tip('N') == n_tip

            scene.escalations.resolve(gates[0].id, 'answered', resolved_by='test')
            await scene.until(
                lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot,
            )
            await scene.land(s_request)
            report = await asyncio.wait_for(n_slot, 60)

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
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s'), 's.txt': 's\n'})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's as landed\n'}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert scene.verify.count('N') == verifies + 1
            assert await _on_main(scene, 'f.py') == _text(l1='s', l10='n')
            [settled] = [row['data'] for row in scene.events(EventType.early_start_settled) if row['task_id'] == 'N']
            assert settled['edges'] == [{'task_id': 'S', 'kind': 'lock', 'outcome': 'landed_changed'}]


class TestRow22TheWorkBuiltOnWasCancelled:
    async def test_n_replays_without_s_verifies_and_lands_and_s_keeps_its_commits(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            s_tip = await scene.tip('S')
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            scene.end('S')
            report = await asyncio.wait_for(n_slot, 60)

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert scene.verify.count('N') == verifies + 1
            assert await _on_main(scene, 'f.py') == _text(l10='n')
            assert not is_ancestor(scene.git_ops.project_root, s_tip, await scene.main())
            assert await scene.tip('S') == s_tip


class TestRow42OneCancelledOneQueued:
    async def test_n_restacks_onto_main_and_s2_waits_and_lands_after_s2(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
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
            report = await asyncio.wait_for(n_slot, 60)

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert await _on_main(scene, 'f.py') == _text(l10='n')
            assert await _on_main(scene, 'g.py') == _text(l1='s2', l10='n')
            assert not is_ancestor(scene.git_ops.project_root, s1_tip, await scene.main())
            assert min(_row_ids(scene, EventType.merge_finalized, 'S2')) < min(_row_ids(scene, EventType.merge_queued, 'N'))


class TestRow23ADependencyDropsOut:
    async def test_n_returns_to_pending_uncounted_with_its_branch_and_record(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await scene.launch.queue('P', ('p.py',), {'p.py': 'p\n'})
            scene.agents.work['N'] = {'n.py': 'n\n'}
            n_task = pending('N', 'n.py')
            n_task['dependencies'] = ['P']
            n_slot = scene.start(n_task)
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            scene.end('P')
            report = await asyncio.wait_for(n_slot, 60)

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
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

            assert report is not None and report.outcome == WorkflowOutcome.BLOCKED, report
            filed = [esc for esc in scene.escalations.get_by_task('N') if 'f.py' in f'{esc.summary} {esc.detail}']
            assert filed, scene.escalations.get_by_task('N')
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
    """What held when N's debugger was called: N's attempt state and whether N had submitted."""

    states: list[AttemptState | None] = field(default_factory=list)
    requests: list[int] = field(default_factory=list)


def _watch_debugger(scene: BoundaryScene) -> _AtDebugger:
    seen = _AtDebugger()

    def on_call(call: AgentCall) -> None:
        if call.task_id == 'N' and call.role == 'debugger':
            seen.states.append(_attempt_state(scene, 'N'))
            seen.requests.append(len(_requests_of(scene, 'N')))

    scene.agents.on_call = on_call
    return seen


def _reviewed_after_debugger(scene: BoundaryScene, task_id: str) -> bool:
    calls = [call for call in scene.agents.calls if call.task_id == task_id]
    debugger = max(index for index, call in enumerate(calls) if call.role == 'debugger')
    return any(
        call.role.startswith('reviewer') and call.head != calls[debugger].head for call in calls[debugger + 1:]
    )


class TestRow28TheWayBackToTheDebugLoop:
    """Row 28, PRD 5.6 step 5: a red verify at the settle sends the task back to its debug loop, not out of its slot."""

    async def test_a_red_verify_after_a_restack_goes_back_to_the_debugger_then_settles_and_lands(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            # Green at the task verify, red at the settle, red again in the debug loop until the debugger fixes it.
            scene.verify.script['N'] = [True, False, False]
            at_debugger = _watch_debugger(scene)
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            stamped = _first_enqueue_times(scene, 'N')

            s_request = await _resubmit(scene, 'S', s_request, {'s.txt': 's again\n'})
            await scene.until(lambda: bool(at_debugger.states), label='N goes back to its debugger', slot=n_slot)
            await scene.until(
                lambda: _attempt_state(scene, 'N') is AttemptState.SEALED and _at_merge_entry(scene, 'N'),
                label='N waits again at merge entry', slot=n_slot,
            )
            assert _requests_of(scene, 'N') == []
            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's again\n'}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert at_debugger.states == [AttemptState.WORKING]
            assert at_debugger.requests == [0]
            assert _reviewed_after_debugger(scene, 'N')
            assert await _on_main(scene, 'f.py') == _text(l1='s', l10='n')
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
            assert _first_enqueue_times(scene, 'N') == stamped and len(stamped) == 1

    async def test_a_red_verify_after_the_replay_goes_back_and_the_later_submission_is_the_settles(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            # Green at the task verify, red at the settle, red again in the debug loop until the debugger fixes it.
            scene.verify.script['N'] = [True, False, False]
            at_debugger = _watch_debugger(scene)
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            stamped = _first_enqueue_times(scene, 'N')

            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's as landed\n'}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
            assert at_debugger.states == [AttemptState.WORKING]
            assert at_debugger.requests == [0]
            assert _reviewed_after_debugger(scene, 'N')
            assert await _on_main(scene, 'f.py') == _text(l1='s', l10='n')
            [n_request] = _requests_of(scene, 'N')
            assert n_request.submitted_by_settle is True
            assert _first_enqueue_times(scene, 'N') == stamped and len(stamped) == 1

    @pytest.mark.mocks_dry_run_unblock
    async def test_a_verify_budget_spent_on_the_way_back_blocks_n_as_verification_attempts_exhausted(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            scene.verify.script['N'] = [True] + [False] * 20
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)

            await scene.land_changed('S', {'f.py': _text(l1='s'), 's.txt': 's as landed\n'}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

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
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            scene.agents.resolutions['N'] = _text(l1='s', l9='x', l10='n')
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            verifies = scene.verify.count('N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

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
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(tmp_path, monkeypatch) as scene:
            await _seed(scene, 'f.py')
            s_request = await scene.launch.queue('S', ('f.py',), {'f.py': _text(l1='s')})
            scene.agents.work['N'] = {'f.py': _text(l1='s', l10='n')}
            n_slot = scene.start(pending('N', 'f.py'))
            await scene.until(lambda: bool(_row_ids(scene, EventType.early_start_waiting, 'N')), label='N waits', slot=n_slot)
            n_tip = await scene.tip('N')
            record = await ledger_of(scene.git_ops).read('task/N')

            await scene.land_changed('S', {'f.py': _text(l1='s', l10='x')}, s_request)
            report = await asyncio.wait_for(n_slot, 60)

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

    async def test_it_names_the_paths_and_onto_and_forbids_a_merge_a_whole_branch_rebase_and_an_abort(
        self, tmp_path: Path,
    ) -> None:
        briefing = BriefingAssembler(OrchestratorConfig(project_root=tmp_path))

        prompt = await briefing.build_paused_replay_prompt(('a.py', 'b/c.py'), 'abc123', 'Task: do it')

        for text in ('a.py', 'b/c.py', 'abc123', 'Task: do it', 'submit_merge_disposition', 'git add'):
            assert text in prompt, text
        for forbidden in ('git merge', 'git rebase --abort', 'whole branch'):
            assert forbidden in prompt, f'the brief names what it forbids: {forbidden}'
