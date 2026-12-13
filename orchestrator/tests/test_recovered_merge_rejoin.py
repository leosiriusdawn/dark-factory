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

import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from _orch_helpers import wait_responsive
from _park_test_helpers import make_task
from _rejoin_workflow_rig import RejoinWorkflowRig
from _startup_harness import (
    CONTENT_CONFLICT_OUTCOME,
    MERGE_SCREEN_OUTCOME,
    MERGE_WORKER_SHUTDOWN_OUTCOME,
    RejoinScene,
    drain_background_tasks,
    journal_merge_request,
    rejoin_scene,
    run_startup_steps,
)
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RejoinKind,
    RejoinStamp,
)

from orchestrator.background_service import BackgroundService
from orchestrator.claimant_lease import lease_claimant_run_id
from orchestrator.merge_rejoin import RejoinStep
from orchestrator.module_charter import derive_modules
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.real_dispatch_row_refresh]

_TID = '40'
_PINNED = '41'
# Not .md: the scene's config gives root-level markdown unlimited holders.
_JOURNALLED = ['a.py']
_DECLARED = ['a.py', 'b.py']
_WAITING_HOLD_DEFECT = 'review:10216:8d4800a3ff46'
_STAMPED_LONG_AGO = '2020-01-01T00:00:00+00:00'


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
        rig = RejoinWorkflowRig(
            worktree=request.worktree, project_root=scene.harness.git_ops.project_root,
            escalations_dir=tmp_path / 'workflow-escalations', monkeypatch=monkeypatch,
            task_files=_DECLARED, task_id=_TID, is_ancestor=scene.harness.git_ops.is_ancestor,
        )
        rig.wf.task['metadata'] = dict(scene.session.row(_TID)['metadata'])
        rig.artifacts.write_plan({'task_id': _TID, 'title': 'T', 'files': _DECLARED, 'steps': []})

        assert await rig.run() == WorkflowOutcome.DONE

        rig.plan.assert_not_called()
        assert [r.task_files for r in rig.requests] == [_DECLARED]
        assert [e['step'] for e in rig.rejoin_events()] == [RejoinStep.ENTERED_MERGE_PHASE.value]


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
    scene, request = await _stamped(tmp_path)
    scene.harness._merge_store.remove(request.request_id)
    record = _record(scene)
    assert record.stamp is not None
    long_ago = record.stamp.model_copy(update={'stamped_at': _STAMPED_LONG_AGO})
    scene.session.row(_TID)['metadata'][MERGE_REJOIN_METADATA_KEY] = (
        MergeRejoinRecord(count=record.count, stamp=long_ago).to_metadata()
    )
    scene = await scene.restarted()
    h = scene.harness
    await h._recover_pending_merges()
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
@pytest.mark.defect(_WAITING_HOLD_DEFECT)
async def test_a_restart_between_stamp_and_dispatch_restores_the_hold_from_the_stamp(
    tmp_path: Path,
) -> None:
    scene, request = await _stamped(tmp_path)
    scene.harness._merge_store.remove(request.request_id)

    for _start in range(2):
        scene = await scene.restarted(real_steps=frozenset({'1c0a1'}))
        await run_startup_steps(scene.harness, '1c0a', '1c0a1')

        assert _held(scene) == _keys(scene, _JOURNALLED)

    reasons = [event['reason'] for event in _events(scene, 'lock_acquired')]
    assert reasons.count('rejoin_stamp') == 2
    await _starts_the_task(scene)
    assert _claimant(scene) is None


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


_LEASE_STEPS = frozenset({'1c0a1', '2d'})
_STALE_BEAT = '2020-01-01T00:00:00+00:00'


def _claimant(scene: RejoinScene) -> str | None:
    return scene.session.row(_TID).get('claimant_run_id')


async def _starts_the_task(scene: RejoinScene) -> None:
    if not scene.scheduler.started:
        scene.scheduler.finish_startup()
    assignment = await scene.scheduler.acquire_next()
    assert assignment is not None and assignment.task_id == _TID


async def _lease_stamped_recovery(scene: RejoinScene) -> Any:
    """Restart 1: step 1c0a recovers the journalled request, then step 1c0a1 runs."""
    request = await _recovered(scene)
    await run_startup_steps(scene.harness, '1c0a1')
    return request


@pytest.mark.asyncio
@pytest.mark.defect(_WAITING_HOLD_DEFECT)
class TestALeaseNeverStampsAHoldWaitingForStart:
    async def test_two_restarts_start_the_task_with_no_claimant(self, tmp_path: Path) -> None:
        scene = await rejoin_scene(tmp_path, [_row()], real_steps=_LEASE_STEPS)
        request = await _lease_stamped_recovery(scene)
        assert _claimant(scene) == lease_claimant_run_id('run-rejoin-1')
        await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)
        scene.harness._merge_store.remove(request.request_id)

        scene = await scene.restarted(real_steps=_LEASE_STEPS)
        await run_startup_steps(scene.harness, '1c0a', '1c0a1', '2d')

        await _starts_the_task(scene)
        assert _claimant(scene) is None

    async def test_a_failed_first_lease_write_does_not_stamp_the_settled_task(
        self, tmp_path: Path,
    ) -> None:
        scene = await rejoin_scene(tmp_path, [_row()], real_steps=_LEASE_STEPS)
        scene.session.failing = {'set_task_claimant'}
        request = await _lease_stamped_recovery(scene)
        await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)
        scene.session.failing = set()

        await scene.harness._claimant_lease().reconcile()

        await _starts_the_task(scene)
        assert _claimant(scene) is None

    async def test_a_lease_stamp_landing_after_the_pend_is_cleared(self, tmp_path: Path) -> None:
        scene = await rejoin_scene(tmp_path, [_row()], real_steps=_LEASE_STEPS)
        request = await _recovered(scene)
        reached, settled = asyncio.Event(), asyncio.Event()

        async def hold_back_the_lease_stamp(arguments: dict) -> None:
            if arguments.get('claimant_run_id') is not None:
                reached.set()
                await settled.wait()

        scene.session.before_reply['set_task_claimant'] = hold_back_the_lease_stamp
        stamping = asyncio.create_task(run_startup_steps(scene.harness, '1c0a1'))
        await wait_responsive(reached.wait(), label='the startup lease stamp to reach set_task_claimant')
        await _settle(scene, request, CONTENT_CONFLICT_OUTCOME)
        settled.set()
        await stamping
        assert _claimant(scene) == lease_claimant_run_id('run-rejoin-1')

        await scene.harness._claimant_lease().reconcile()

        await _starts_the_task(scene)
        assert _claimant(scene) is None


async def _stamped_in_progress(tmp_path: Path, **claimant: str) -> RejoinScene:
    """An in-progress row carrying a rejoin stamp, its branch and worktree present and no request journalled."""
    row = _row()
    row.update(claimant)
    scene = await rejoin_scene(tmp_path, [row], real_steps=_LEASE_STEPS)
    request_id = await journal_merge_request(scene.harness, _TID, task_files=_JOURNALLED)
    scene.harness._merge_store.remove(request_id)
    stamp = RejoinStamp(
        request_id=request_id, outcome_kind=RejoinKind.CONTENT_CONFLICT, reason='rebase conflict',
        tip=None, stamped_at='2026-12-09T10:00:00+00:00', files=tuple(_JOURNALLED),
    )
    scene.session.row(_TID)['metadata'][MERGE_REJOIN_METADATA_KEY] = (
        MergeRejoinRecord(count=1, stamp=stamp).to_metadata()
    )
    return scene


@pytest.mark.asyncio
@pytest.mark.defect(_WAITING_HOLD_DEFECT)
class TestAStrandedRowWithAStampIsPendedKeepingItsHold:
    @pytest.mark.parametrize('claimant', [
        pytest.param({}, id='no_claimant'),
        pytest.param({'claimant_run_id': 'run-dead/x/pid=1', 'heartbeat_at': _STALE_BEAT}, id='stale_claimant'),
    ])
    async def test_it_is_pended_and_started(self, tmp_path: Path, claimant: dict) -> None:
        scene = await _stamped_in_progress(tmp_path, **claimant)

        await run_startup_steps(scene.harness, '1c0a', '1c0a1', '2d')

        assert scene.session.row(_TID)['status'] == 'pending'
        assert _held(scene) == _keys(scene, _JOURNALLED)
        assert scene.harness._resolve_task_worktree(_TID).exists()
        assert _record(scene).stamp is not None
        await _starts_the_task(scene)

    async def test_a_live_claimant_of_another_run_is_left_until_its_heartbeat_goes_stale(
        self, tmp_path: Path,
    ) -> None:
        scene = await _stamped_in_progress(
            tmp_path, claimant_run_id='run-other/x/pid=1', heartbeat_at=datetime.now(UTC).isoformat(),
        )

        await run_startup_steps(scene.harness, '1c0a', '1c0a1', '2d')
        assert scene.session.row(_TID)['status'] == 'in-progress'

        scene.session.row(_TID)['heartbeat_at'] = _STALE_BEAT
        scene.scheduler.finish_startup()
        await scene.harness._reconcile_stranded_in_progress(mid_run=True)

        assert scene.session.row(_TID)['status'] == 'pending'
        await _starts_the_task(scene)


@pytest.mark.asyncio
@pytest.mark.defect('review:10216:d4944251cf02')
async def test_a_stamped_row_set_blocked_before_a_restart_has_its_hold_restored(
    tmp_path: Path,
) -> None:
    scene, request = await _stamped(tmp_path)
    scene.harness._merge_store.remove(request.request_id)
    scene.session.set_status(_TID, 'blocked')

    scene = await scene.restarted()
    await scene.harness._recover_pending_merges()

    assert _held(scene) == _keys(scene, _JOURNALLED)
