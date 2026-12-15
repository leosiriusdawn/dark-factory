"""The settle at merge entry, driven through the harness (plans/start-on-queued-work-prd.md section 5.6, task 12590).

On the boundary scene of ``_queued_work_settle_rig.py``: the real claim, the
real ``Harness._run_slot`` -> ``TaskWorkflow`` over a real repository, every
agent role scripted, and a real merge lane on the harness's merge queue, so
requests really land on main.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _dispatch_base_scene import is_ancestor
from _queued_work_rig import pending
from _queued_work_settle_rig import AgentCall, BoundaryScene, boundary_scene
from _stacked_repo import git, ledger_of
from _workflow_helpers import submit_blocking_l0
from escalation.models import Escalation

from orchestrator.attempt_register import AttemptState
from orchestrator.branch_stack import StackRecordState
from orchestrator.event_store import EventType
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
