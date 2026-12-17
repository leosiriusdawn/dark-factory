"""The runtime state names what a start on queued work is built on and waits on (task 12593).

plans/start-on-queued-work-prd.md sections 5.2 and 5.6, read through the real
``Harness.task_runtime_snapshot`` while a start runs.  Task ids are numeric,
because the snapshot enumerates numeric worktree dirs only
(``orchestrator/src/orchestrator/task_runtime.py::_extract_task_id``).
"""

from __future__ import annotations

import copy
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from _orch_helpers import wait_responsive
from _queued_work_launch_rig import build_launch_rig, pending
from _queued_work_settle_rig import boundary_scene
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers
from shared.built_on_edge import EdgeKind

from orchestrator.attempt_register import AttemptState
from orchestrator.event_store import EventType
from orchestrator.queued_work_view import BuiltOnView
from orchestrator.task_runtime import TaskRuntimeState
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio, pytest.mark.medium]

S, N = '701', '702'


def _entry(runtime: tuple[TaskRuntimeState, ...] | list[TaskRuntimeState], task_id: str) -> TaskRuntimeState:
    [entry] = [entry for entry in runtime if entry.task_id == int(task_id)]
    return entry


class TestAStartBuiltOnASealedHolder:
    async def test_the_runtime_state_names_the_edge_and_the_sealed_holder(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        rig = await build_launch_rig(schedulers, tmp_path, monkeypatch)
        await rig.queue(S, ('f.py',), {'f.py': 's\n'})
        s_attempt = rig.scheduler.attempts.current(S)
        assert s_attempt is not None

        view = (await rig.launch(pending(N, 'f.py'))).agent.view

        assert view is not None, 'the dispatch never reached its first agent call'
        facet = _entry(view.runtime, N).queued_work
        assert facet is not None
        assert facet.built_on == (
            BuiltOnView(task_id=S, attempt=s_attempt.serial, kind=EdgeKind.LOCK, state=AttemptState.SEALED),
        )
        assert dict(facet.sealed_holders) == {'f.py': (S,)}
        assert facet.merge_entry_wait == ()


class TestAWaitAtMergeEntry:
    async def test_the_runtime_state_names_the_live_attempt_it_waits_on(
        self, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        async with boundary_scene(schedulers, tmp_path, monkeypatch) as scene:
            s_request = await scene.queue_in_lane(S, {'f.py': 's\n'}, files=('f.py',))
            s_attempt = scene.register.current(S)
            assert s_attempt is not None
            scene.agents.work[N] = {'f.py': 's\nn\n'}
            n_row = pending(N, 'f.py')
            # A numeric id is a real task id, so the merge entry re-reads N's
            # row for its scope check; the hermetic session has none to give.
            monkeypatch.setattr(
                scene.scheduler, 'get_task',
                AsyncMock(side_effect=lambda task_id: copy.deepcopy(n_row) if task_id == N else None),
            )
            n_slot = scene.start(n_row)

            await scene.until(
                lambda: any(row['task_id'] == N for row in scene.events(EventType.early_start_waiting)),
                label=f'{N} waits', slot=n_slot,
            )
            facet = _entry(scene.launch.harness.task_runtime_snapshot(), N).queued_work

            expected = BuiltOnView(task_id=S, attempt=s_attempt.serial, kind=EdgeKind.LOCK, state=AttemptState.SEALED)
            assert facet is not None
            assert facet.merge_entry_wait == (expected,)
            assert facet.built_on == (expected,)

            s_outcome = await scene.land(s_request)
            report = await wait_responsive(n_slot, label=f"{N}'s slot ends")

            assert s_outcome.status == 'done', s_outcome
            assert report is not None and report.outcome == WorkflowOutcome.DONE, report
