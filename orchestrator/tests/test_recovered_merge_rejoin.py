"""A recovered merge request that fails fixably sends its task back to its own workflow at the merge phase.

Boundary rows 20-23 of plans/one-merge-request-per-task-prd.md, driven through the
real step 1c0a (``Harness._recover_pending_merges``) over a real merge journal,
git repository and merge worker, and a real Scheduler and lock table whose task
store applies its writes.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module: it reads harness privates, which the merge-lane ratchet
(``scripts/merge_lane_metrics.py``) would count against any lane-importing file.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import make_task
from _startup_harness import (
    CONTENT_CONFLICT_OUTCOME,
    MERGE_SCREEN_OUTCOME,
    MERGE_WORKER_SHUTDOWN_OUTCOME,
    RejoinScene,
    drain_background_tasks,
    journal_merge_request,
    rejoin_scene,
)
from _workflow_helpers import _make
from shared.merge_rejoin_record import MERGE_REJOIN_METADATA_KEY, MergeRejoinRecord

from orchestrator.background_service import BackgroundService
from orchestrator.module_charter import derive_modules
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.real_dispatch_row_refresh]

_TID = '40'
_PINNED = '41'
# Not .md: the scene's config gives root-level markdown unlimited holders.
_JOURNALLED = ['a.py']
_DECLARED = ['a.py', 'b.py']


def _row(status: str = 'in-progress', **metadata: Any) -> dict:
    row = make_task(_TID, 'medium', _DECLARED, status=status)
    row['metadata'].update(metadata)
    return row


def _keys(scene: RejoinScene, files: list[str], task_id: str = _TID) -> frozenset[str]:
    return frozenset(derive_modules(files, scene.harness.config.lock_depth, task_id=task_id))


def _held(scene: RejoinScene, task_id: str = _TID) -> frozenset[str]:
    return frozenset(scene.scheduler.lock_table.held_modules(task_id))


def _events(scene: RejoinScene, name: str, task_id: str = _TID) -> list[dict]:
    return [e['data'] for e in scene.store.fetch_events_by_type(name) if e['task_id'] == task_id]


def _record(scene: RejoinScene) -> MergeRejoinRecord:
    return MergeRejoinRecord.from_metadata(scene.session.row(_TID)['metadata'])


def _task_writes(scene: RejoinScene) -> list[tuple[str, dict]]:
    return [(name, args) for name, args in scene.session.writes if str(args.get('id')) == _TID]


def _metadata_of(arguments: dict) -> dict:
    incoming = arguments['metadata']
    return json.loads(incoming) if isinstance(incoming, str) else incoming


def _l1s(scene: RejoinScene) -> list:
    queue = scene.harness._escalation_queue
    assert queue is not None
    return queue.get_by_task(_TID, status='pending', level=1)


async def _recovered(scene: RejoinScene) -> Any:
    """Journal the task's merge request, run step 1c0a, and return the request it recovered."""
    await journal_merge_request(scene.harness, _TID, task_files=_JOURNALLED)
    report = await scene.harness._recover_pending_merges()
    [request] = report['requests']
    return request


async def _settle(scene: RejoinScene, request: Any, outcome: Any) -> None:
    request.result.set_result(outcome)
    await drain_background_tasks(scene.harness)


async def _stamped(tmp_path: Path, *, pinned: tuple[str, ...] = (), rows: tuple[dict, ...] = ()
                   ) -> tuple[RejoinScene, Any]:
    scene = await rejoin_scene(tmp_path, [_row(), *rows], pinned=pinned)
    request = await _recovered(scene)
    await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)
    assert scene.session.row(_TID)['status'] == 'pending'
    return scene, request


@pytest.mark.asyncio
class TestRow20AFixableFailureRejoinsTheWorkflow:
    async def test_the_stamp_is_written_before_the_task_is_pended(self, tmp_path: Path) -> None:
        scene = await rejoin_scene(tmp_path, [_row()])
        request = await _recovered(scene)
        before = len(_task_writes(scene))

        await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)

        writes = _task_writes(scene)[before:]
        stamp_at = next(
            i for i, (name, args) in enumerate(writes)
            if name == 'update_task' and MERGE_REJOIN_METADATA_KEY in _metadata_of(args)
        )
        pend_at = next(
            i for i, (name, args) in enumerate(writes)
            if name == 'set_task_status' and args['status'] == 'pending'
        )
        assert stamp_at < pend_at
        record = _record(scene)
        assert record.count == 1 and record.stamp is not None
        assert record.stamp.request_id == request.request_id
        assert record.stamp.files == tuple(_JOURNALLED)
        assert record.stamp.tip == await scene.harness.git_ops.resolve_branch_sha(f'task/{_TID}')
        assert _l1s(scene) == []

    async def test_the_restored_hold_is_kept_through_the_dispatch_and_widened(
        self, tmp_path: Path,
    ) -> None:
        scene = await rejoin_scene(tmp_path, [_row()])
        request = await _recovered(scene)
        restored = _keys(scene, _JOURNALLED)
        assert _held(scene) == restored

        await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)
        assert _held(scene) == restored

        scene.scheduler.finish_startup()
        assignment = await scene.scheduler.acquire_next()

        assert assignment is not None and assignment.task_id == _TID
        assert _held(scene) == restored | _keys(scene, _DECLARED)
        assert _events(scene, 'lock_released') == []

    async def test_the_dispatched_workflow_enters_the_merge_phase(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        scene, request = await _stamped(tmp_path)
        project_root = scene.harness.git_ops.project_root
        f = _make(worktree=request.worktree, project_root=project_root, task_id=_TID)
        wf = f.wf
        wf.task['metadata'] = dict(scene.session.row(_TID)['metadata'])
        wf.git_ops.is_ancestor = scene.harness.git_ops.is_ancestor
        f.artifacts.write_plan({'task_id': _TID, 'title': 'T', 'files': _DECLARED, 'steps': []})
        plan = AsyncMock(side_effect=AssertionError('a rejoin must not plan'))
        merge_and_finalise = AsyncMock(return_value=WorkflowOutcome.DONE)
        monkeypatch.setattr(wf, '_plan', plan)
        monkeypatch.setattr(wf, '_merge_and_finalise', merge_and_finalise)

        assert await wf._resume_rejoin_if_stamped(_TID) == WorkflowOutcome.DONE

        merge_and_finalise.assert_awaited_once_with(_TID)
        plan.assert_not_called()


@pytest.mark.asyncio
class TestRow21AnUnfixableOrBoundedFailureBlocks:
    async def test_an_outcome_outside_rejoin_on_blocks_and_files_one_l1(self, tmp_path: Path) -> None:
        scene = await rejoin_scene(tmp_path, [_row()])
        request = await _recovered(scene)

        await _settle(scene, request, MERGE_SCREEN_OUTCOME)

        assert scene.session.row(_TID)['status'] == 'blocked'
        [esc] = _l1s(scene)
        assert esc.category == 'merge_screen'
        assert MERGE_REJOIN_METADATA_KEY not in scene.session.row(_TID)['metadata']

    async def test_a_task_at_the_rejoin_bound_blocks_and_files_one_l1(self, tmp_path: Path) -> None:
        row = _row()
        row['metadata'][MERGE_REJOIN_METADATA_KEY] = MergeRejoinRecord(count=2).to_metadata()
        scene = await rejoin_scene(tmp_path, [row])
        request = await _recovered(scene)

        await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)

        assert scene.session.row(_TID)['status'] == 'blocked'
        assert len(_l1s(scene)) == 1
        assert _record(scene) == MergeRejoinRecord(count=2)


@pytest.mark.asyncio
async def test_row22_a_shutdown_while_draining_leaves_the_task_for_the_next_start(
    tmp_path: Path,
) -> None:
    scene = await rejoin_scene(tmp_path, [_row()])
    request = await _recovered(scene)
    before = len(_task_writes(scene))
    scene.harness._draining = True

    await _settle(scene, request, MERGE_WORKER_SHUTDOWN_OUTCOME)

    assert [name for name, _args in _task_writes(scene)[before:]] == []
    assert _l1s(scene) == []
    assert MERGE_REJOIN_METADATA_KEY not in scene.session.row(_TID)['metadata']
    assert request.request_id in {r.request_id for r in scene.harness._merge_store.load()}

    restarted = await scene.restarted()
    await restarted.harness._recover_pending_merges()

    assert _held(restarted) == _keys(restarted, _JOURNALLED)


@pytest.mark.asyncio
async def test_row23_a_rejoin_left_undispatched_too_long_files_one_l1_and_keeps_the_hold(
    tmp_path: Path,
) -> None:
    scene, _request = await _stamped(tmp_path)
    h = scene.harness
    h.config.merge_rejoin.max_wait_secs = 1e-6
    h._build_lifecycle_registry()
    assert h._lifecycle is not None
    [wait] = [
        service for service in h._lifecycle.services
        if isinstance(service, BackgroundService) and service.name == 'rejoin-wait'
    ]

    await wait.pass_fn()
    await wait.pass_fn()

    [esc] = _l1s(scene)
    assert (esc.category, esc.agent_role) == ('merge_request_stuck', 'harness-rejoin-wait')
    assert _held(scene) == _keys(scene, _JOURNALLED)


@pytest.mark.asyncio
async def test_a_restart_between_stamp_and_dispatch_restores_the_hold_from_the_stamp(
    tmp_path: Path,
) -> None:
    scene, request = await _stamped(tmp_path)
    scene.harness._merge_store.remove(request.request_id)

    for _start in range(2):
        scene = await scene.restarted()
        await scene.harness._recover_pending_merges()

        assert _held(scene) == _keys(scene, _JOURNALLED)

    reasons = [event['reason'] for event in _events(scene, 'lock_acquired')]
    assert reasons.count('rejoin_stamp') == 2


@pytest.mark.asyncio
async def test_a_pin_blocked_by_the_restored_hold_does_not_stop_the_rejoiner(
    tmp_path: Path,
) -> None:
    scene, _request = await _stamped(
        tmp_path, pinned=(_PINNED,), rows=(make_task(_PINNED, 'high', _JOURNALLED),),
    )
    scene.scheduler.finish_startup()

    assignment = await scene.scheduler.acquire_next()

    assert assignment is not None and assignment.task_id == _TID
    scene.scheduler.release(_TID)
    later = await scene.scheduler.acquire_next()
    assert later is not None and later.task_id == _PINNED
    assert _keys(scene, _JOURNALLED, _PINNED) <= _held(scene, _PINNED)
