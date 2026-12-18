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

import asyncio
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT, running_merge_worker
from _orch_helpers import wait_responsive
from _park_test_helpers import make_task
from _queued_work_rig import pin_switch
from _scene_git import commit
from _startup_harness import (
    MERGE_SCREEN_OUTCOME,
    RejoinScene,
    dispatch_all,
    drain_background_tasks,
    drain_until_settled,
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


async def _tool(
    scene: RejoinScene, name: str, *, merge_hold: Callable[..., Any] | None = None,
) -> FunctionTool:
    """The MCP tool *name* of an escalation server over *scene*'s harness.

    *merge_hold* defaults to the harness's ``prepare_merge_hold``.
    """
    h = scene.harness
    assert h._escalation_queue is not None
    server = create_server(
        h._escalation_queue, merge_queue=h._merge_queue, orch_config=h.config,
        event_store=scene.store, harness=h,
        merge_inflight_registry=h._merge_inflight_registry,
        merge_hold=merge_hold or h.prepare_merge_hold, startup_sweep=False,
    )
    tool = await server.get_tool(name)
    assert isinstance(tool, FunctionTool)
    return tool


async def _submit(
    scene: RejoinScene, tid: str, worktree: Path, *, merge_hold: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Submit *tid*'s branch through the ``merge_request`` MCP tool; its response.

    Then await the background work the submission scheduled, such as the
    snapshot flush after a take, so none of it outlives the test.
    """
    tool = await _tool(scene, 'merge_request', merge_hold=merge_hold)
    response = await tool.fn(
        task_id=tid, branch=tid, worktree=str(worktree), lane='normal', wait_secs=0,
    )
    await drain_background_tasks(scene.harness)
    return response


def _request_future(scene: RejoinScene, tid: str) -> asyncio.Future:
    """The outcome future of task *tid*'s in-flight merge request."""
    entry = scene.harness._merge_inflight_registry.entry(tid)
    assert entry is not None and entry.primary_future is not None
    return entry.primary_future


async def _merged(scene: RejoinScene, tid: str) -> Any:
    """Run the real merge worker until task *tid*'s request finalizes, then settle; its outcome."""
    future = _request_future(scene, tid)
    worker = scene.harness._merge_worker
    assert worker is not None
    async with running_merge_worker(worker):
        outcome = await wait_responsive(
            asyncio.shield(future), timeout=REAL_GIT_MERGE_RESULT_TIMEOUT,
            label=f'task {tid} merge outcome',
        )
        await drain_until_settled(scene.harness)
    await drain_until_settled(scene.harness)
    return outcome


def _l1s(scene: RejoinScene, tid: str) -> list[Any]:
    queue = scene.harness._escalation_queue
    assert queue is not None
    return queue.get_by_task(tid, status='pending', level=1)


def _keys(scene: RejoinScene, files: list[str], tid: str = _TID) -> list[str]:
    return list(lock_keys(scene.harness, files, tid))


def _submitted_acquisitions(scene: RejoinScene, tid: str = _TID) -> list[dict]:
    return [
        data for data in event_data(scene.store, 'lock_acquired', tid)
        if data.get('reason') == 'submitted_merge'
    ]


async def _dispatch_all(scene: RejoinScene) -> list[str]:
    """``dispatch_all`` over *scene*'s scheduler, then stop the background work a start began.

    A start may poll the scheduler's continuity probe, whose refresh would
    otherwise outlive the test.
    """
    dispatched = await dispatch_all(scene.scheduler)
    await scene.scheduler.aclose()
    return dispatched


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

        assert await _dispatch_all(scene) == ['51']
        assert '50' not in held_by_task(scene.scheduler)

    async def test_a_start_that_takes_a_held_file_is_built_on_the_request_with_the_switch_on(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [
            _row(_TID, ['a.py'], status='merge-deferred'),
            _row('50', ['a.py']),
        ], switch=True)
        await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))

        dispatched = await _dispatch_all(scene)

        assert dispatched == ['50']
        built_on = scene.scheduler.get_state_snapshot().built_on['50']
        assert [edge.task_id for edge in built_on] == [_TID]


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

    async def test_a_hold_that_raises_while_preparing_never_refuses_the_merge(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'], status='merge-deferred')])

        async def raising_hold(task_id: str, branch: object) -> None:
            raise RuntimeError('hold preparation exploded')

        response = await _submit(
            scene, _TID, await _branch(scene, _TID, _CHANGED), merge_hold=raising_hold,
        )

        assert response['status'] == 'queued'
        assert response['held_for_merge'] == []
        assert response['held_by_others'] == []
        assert _TID not in held_by_task(scene.scheduler)
        assert _submitted_acquisitions(scene) == []

    async def test_a_task_the_store_does_not_have_takes_nothing(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, [])
        worktree = await _branch(scene, '99', _CHANGED)

        response = await _submit(scene, '99', worktree)

        assert response['held_for_merge'] == []
        assert response['held_by_others'] == []
        assert held_by_task(scene.scheduler) == {}
        assert _submitted_acquisitions(scene, '99') == []


@pytest.mark.asyncio
class TestTheOutcomeEndsTheHold:
    async def test_a_landed_carrier_is_marked_merged_and_its_files_go_to_an_ordinary_start(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [
            _row(_TID, ['a.py'], status='merge-deferred'),
            _row('50', ['a.py']),
        ], switch=False)
        await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))
        assert held_by_task(scene.scheduler)[_TID] == tuple(_keys(scene, _CHANGED))

        outcome = await _merged(scene, _TID)

        assert outcome.status == 'done'
        assert scene.session.row(_TID)['status'] == 'done'
        [done_write] = [
            args for name, args in scene.session.writes
            if name == 'set_task_status' and str(args.get('id')) == _TID
            and args.get('status') == 'done'
        ]
        assert done_write['done_provenance']['kind'] == 'merged'
        assert _TID not in held_by_task(scene.scheduler)
        assert await _dispatch_all(scene) == ['50']
        assert not scene.scheduler.get_state_snapshot().built_on.get('50')

    async def test_a_landed_pending_task_is_done_before_its_hold_is_released(
        self, tmp_path: Path,
    ) -> None:
        tid = '70'
        released_at_done: list[int] = []

        async def note_done(arguments: dict) -> None:
            if str(arguments.get('id')) == tid and arguments.get('status') == 'done':
                released_at_done.append(len(event_data(scene.store, 'lock_released', tid)))

        scene = await _scene(tmp_path, [_row(tid, ['a.py'])])
        scene.session.before_reply['set_task_status'] = note_done
        await _submit(scene, tid, await _branch(scene, tid, _CHANGED))

        await _merged(scene, tid)

        assert scene.session.row(tid)['status'] == 'done'
        assert released_at_done == [0]
        assert event_data(scene.store, 'lock_released', tid)
        assert tid not in held_by_task(scene.scheduler)

    async def test_a_conflict_with_a_moved_main_releases_a_blocked_tasks_hold_and_files_nothing(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'], status='blocked')])
        await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))
        commit(Path(scene.harness.config.project_root), 'main moves a.py', {'a.py': '# main\n'})

        outcome = await _merged(scene, _TID)

        assert outcome.status == 'blocked'
        assert _TID not in held_by_task(scene.scheduler)
        assert scene.session.row(_TID)['status'] == 'blocked'
        assert _l1s(scene, _TID) == []

    async def test_a_resubmission_after_a_failed_request_takes_the_files_again(
        self, tmp_path: Path,
    ) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'], status='blocked')])
        worktree = await _branch(scene, _TID, _CHANGED)
        await _submit(scene, _TID, worktree)
        commit(Path(scene.harness.config.project_root), 'main moves a.py', {'a.py': '# main\n'})
        assert (await _merged(scene, _TID)).status == 'blocked'

        response = await _submit(scene, _TID, worktree)

        assert response['status'] == 'queued'
        assert len(_submitted_acquisitions(scene)) == 2
        assert held_by_task(scene.scheduler)[_TID] == tuple(_keys(scene, _CHANGED))

    async def test_cancelling_the_queued_request_releases_the_hold(self, tmp_path: Path) -> None:
        scene = await _scene(tmp_path, [_row(_TID, ['a.py'], status='merge-deferred')])
        response = await _submit(scene, _TID, await _branch(scene, _TID, _CHANGED))

        cancel = await _tool(scene, 'merge_cancel')
        cancelled = await cancel.fn(request_id=response['request_id'])
        await drain_until_settled(scene.harness)

        assert cancelled['cancelled'] is True
        assert _TID not in held_by_task(scene.scheduler)

    async def test_a_durable_failure_blocks_an_unheld_in_progress_task_with_one_l1_naming_the_route(
        self, tmp_path: Path,
    ) -> None:
        tid = '70'
        scene = await _scene(tmp_path, [_row(tid, ['a.py'], status='in-progress')])
        await _submit(scene, tid, await _branch(scene, tid, _CHANGED))

        _request_future(scene, tid).set_result(MERGE_SCREEN_OUTCOME)
        await drain_until_settled(scene.harness)

        assert scene.session.row(tid)['status'] == 'blocked'
        assert tid not in held_by_task(scene.scheduler)
        [l1] = _l1s(scene, tid)
        assert l1.agent_role == 'harness-recovered-merge-owner'
        assert 'mcp' in l1.detail
        assert 'merge journal' not in l1.detail
