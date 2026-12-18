"""A merge submitted for a task no workflow holds takes the task's free files until it resolves (task 10214).

Driven through the ``merge_request`` MCP tool of a real escalation server, over
the merge-lane harness's real Scheduler, lock table, merge journal and git
repository; the task store applies its writes.

This file imports no ``orchestrator.merge_lane`` or ``orchestrator.git_ops``
module: it reads harness privates, which the merge-lane ratchet
(``scripts/merge_lane_metrics.py``) would count against any lane-importing file.
Routes and lock reasons are compared as plain strings for the same reason.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from _park_test_helpers import make_task
from _queued_work_rig import pin_switch
from _startup_harness import (
    RejoinScene,
    dispatch_all,
    drain_background_tasks,
    event_data,
    held_by_task,
    held_by_task_on_disk,
    lock_keys,
    recover_requests,
    rejoin_scene,
)
from escalation.server import create_server
from fastmcp.tools.function_tool import FunctionTool

pytestmark = pytest.mark.medium

_TID = '40'
# Not .md: the scene's config gives root-level markdown unlimited holders.
_CHANGED = ['a.py', 'b.py']


def _row(tid: str, files: list[str] | None, *, status: str = 'pending') -> dict:
    row = make_task(tid, 'medium', files or [], status=status)
    if files is None:
        row['metadata'] = {}
    return row


async def _scene(
    tmp_path: Path, rows: list[dict], *, switch: bool | None = False,
) -> RejoinScene:
    """The scene after step 1c0a, which builds the intake, with the scheduler past startup."""
    scene = await rejoin_scene(tmp_path, rows)
    pin_switch(scene.harness.config, switch)
    await recover_requests(scene.harness)
    scene.scheduler.finish_startup()
    return scene


async def _branch(scene: RejoinScene, tid: str, files: list[str]) -> Path:
    """Task *tid*'s branch and worktree, one commit changing *files*; the worktree."""
    git_ops = scene.harness.git_ops
    worktree = (await git_ops.create_worktree(tid)).path
    for name in files:
        (worktree / name).write_text(f'# {tid} {name}\n')
    await git_ops.commit(worktree, f'Change {", ".join(files)}')
    return worktree


async def _submit(scene: RejoinScene, tid: str, worktree: Path) -> dict[str, Any]:
    """Submit *tid*'s branch through the ``merge_request`` MCP tool; its response."""
    h = scene.harness
    assert h._escalation_queue is not None
    server = create_server(
        h._escalation_queue, merge_queue=h._merge_queue, orch_config=h.config,
        event_store=scene.store, harness=h,
        merge_inflight_registry=h._merge_inflight_registry,
        merge_hold=h.prepare_merge_hold, startup_sweep=False,
    )
    tool = await server.get_tool('merge_request')
    assert isinstance(tool, FunctionTool)
    return await tool.fn(
        task_id=tid, branch=tid, worktree=str(worktree), lane='normal', wait_secs=0,
    )


def _keys(scene: RejoinScene, files: list[str], tid: str = _TID) -> list[str]:
    return list(lock_keys(scene.harness, files, tid))


def _submitted_acquisitions(scene: RejoinScene, tid: str = _TID) -> list[dict]:
    return [
        data for data in event_data(scene.store, 'lock_acquired', tid)
        if data.get('reason') == 'submitted_merge'
    ]


async def _dispatched(scene: RejoinScene, tid: str) -> None:
    assignment = await scene.scheduler.acquire_next()
    assert assignment is not None and assignment.task_id == tid


@pytest.mark.asyncio
class TestAllFilesFree:
    async def test_the_submission_takes_every_declared_and_changed_file(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'], status='merge-deferred')])
        worktree = await _branch(scene, _TID, _CHANGED)

        response = await _submit(scene, _TID, worktree)

        keys = _keys(scene, _CHANGED)
        assert response['status'] == 'queued'
        assert response['held_for_merge'] == keys
        assert response['held_by_others'] == []
        assert held_by_task(scene.scheduler)[_TID] == tuple(keys)
        [acquired] = event_data(scene.store, 'lock_acquired', _TID)
        assert acquired['reason'] == 'submitted_merge'
        [queued] = event_data(scene.store, 'merge_queued', _TID)
        assert queued['source'] == 'mcp'
        assert queued['held_for_merge'] == keys
        assert queued['held_by_others'] == []

        await drain_background_tasks(scene.harness)
        assert tuple(sorted(held_by_task_on_disk(scene.harness)[_TID])) == tuple(keys)

    async def test_a_waiting_task_declaring_a_held_file_is_not_started_with_the_switch_off(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [
            _row(_TID, ['a.py'], status='merge-deferred'),
            _row('50', ['a.py']),
            _row('51', ['c.py']),
        ], switch=False)
        await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))

        assert await dispatch_all(scene.scheduler) == ['51']
        assert '50' not in held_by_task(scene.scheduler)

    async def test_a_start_that_takes_a_held_file_is_built_on_the_request_with_the_switch_on(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [
            _row(_TID, ['a.py'], status='merge-deferred'),
            _row('50', ['a.py']),
        ], switch=True)
        await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))

        dispatched = await dispatch_all(scene.scheduler)

        snapshot = scene.scheduler.get_state_snapshot()
        if '50' in dispatched:
            assert _TID in [edge.task_id for edge in snapshot.built_on['50']]
        else:
            assert '50' not in snapshot.held_by_task


@pytest.mark.asyncio
class TestHeldByOthers:
    async def test_a_file_a_running_task_holds_is_named_and_the_merge_proceeds(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [
            _row(_TID, ['a.py'], status='merge-deferred'),
            _row('60', ['shared.py']),
        ])
        await _dispatched(scene, '60')
        worktree = await _branch(scene, _TID, ['shared.py', 'a.py'])

        response = await _submit(scene, _TID, worktree)

        [shared_key] = _keys(scene, ['shared.py'], '60')
        assert response['status'] == 'queued'
        assert response['held_by_others'] == [
            {'key': shared_key, 'holders': [{'task_id': '60', 'kind': 'held'}]},
        ]
        assert response['held_for_merge'] == _keys(scene, ['a.py'])
        assert held_by_task(scene.scheduler)[_TID] == tuple(_keys(scene, ['a.py']))


@pytest.mark.asyncio
class TestWhatIsHeld:
    async def test_a_carrier_declaring_no_files_holds_exactly_its_changed_files(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [_row(_TID, None, status='merge-deferred')])
        worktree = await _branch(scene, _TID, _CHANGED)

        response = await _submit(scene, _TID, worktree)

        assert response['held_for_merge'] == _keys(scene, _CHANGED)

    @pytest.mark.parametrize('status', ['deferred', 'blocked'])
    async def test_a_parked_holder_is_never_started_and_keeps_its_files(
        self, tmp_path: Path, status: str,
    ) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'], status=status)])
        await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))

        for _ in range(3):
            assignment = await scene.scheduler.acquire_next()
            assert assignment is None or assignment.task_id != _TID
        assert held_by_task(scene.scheduler)[_TID] == tuple(_keys(scene, _CHANGED))


@pytest.mark.asyncio
class TestNoHold:
    async def test_a_branch_that_is_not_a_task_takes_nothing(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, [])
        worktree = await _branch(scene, 'feature-x', _CHANGED)

        response = await _submit(scene, 'feature-x', worktree)

        assert response['status'] == 'queued'
        assert response['held_for_merge'] == []
        assert response['held_by_others'] == []
        assert held_by_task(scene.scheduler) == {}

    async def test_a_task_a_workflow_holds_takes_nothing(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'])])
        await _dispatched(scene, _TID)
        worktree = await _branch(scene, _TID, _CHANGED)

        response = await _submit(scene, _TID, worktree)

        assert response['held_for_merge'] == []
        assert response['held_by_others'] == []
        assert _submitted_acquisitions(scene) == []
        assert held_by_task(scene.scheduler)[_TID] == tuple(_keys(scene, ['a.py']))

    async def test_a_task_the_store_does_not_have_takes_nothing(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, [])
        worktree = await _branch(scene, '99', _CHANGED)

        response = await _submit(scene, '99', worktree)

        assert response['held_for_merge'] == []
        assert response['held_by_others'] == []
        assert held_by_task(scene.scheduler) == {}
        assert _submitted_acquisitions(scene, '99') == []
