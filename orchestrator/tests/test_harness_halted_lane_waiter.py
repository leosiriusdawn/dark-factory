"""The scheduler's halted-lane merge-waiter lookup, as the Harness wires it (task 12013).

The lookup is late-bound to ``Harness._merge_worker``, so it answers None until
a merge worker exists and then names the request buffered in a halted lane.
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _merge_lane_fakes import lane_scene_config, make_lane, running_lane
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.harness import Harness
from orchestrator.merge_lane import MergeRequest
from orchestrator.starvation_watchdog import HaltedLaneWaiter


class TestHaltedLaneMergeWaiterWiring:
    """The scheduler's halted-lane waiter lookup reads the harness's merge worker (task 12013)."""

    def test_the_lookup_is_wired_and_answers_none_without_a_merge_worker(
        self, tmp_path: Path,
    ) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))
        lookup = harness.scheduler.callbacks.halted_lane_merge_waiter

        assert lookup is not None
        assert lookup('W') is None

    @pytest.mark.medium
    @pytest.mark.asyncio
    async def test_a_request_buffered_in_the_halted_normal_lane_is_named(
        self, tmp_path: Path,
    ) -> None:
        harness = Harness(OrchestratorConfig(project_root=tmp_path))
        git_config = GitConfig(
            main_branch='main', branch_prefix='task/', remote='origin',
            worktree_dir='.worktrees', push_after_advance=False,
        )
        git_ops = GitOps(git_config, seed_repo(tmp_path / 'repo'))
        merge_queue: asyncio.Queue[MergeRequest] = asyncio.Queue()
        lane = make_lane(git_ops, merge_queue)
        lane.halt_lane('normal', 'red main')
        request = MergeRequest(
            task_id='W',
            branch=QueuedBranch.parse('W', git_config.branch_prefix),
            worktree=git_ops.project_root,
            pre_rebased=False,
            task_files=None,
            module_configs=[],
            config=lane_scene_config(git_ops.project_root, git_config),
            result=asyncio.get_running_loop().create_future(),
        )

        async with running_lane(lane) as run:
            await merge_queue.put(request)
            # The census's 'queued' also covers a request still on the external
            # queue, so wait on the worker's own read of the halted lane's buffer.
            await run.until(
                lambda: lane.halted_lane_waiter('W') is request,
                label='request buffered in the halted lane', unresolved=(request,),
            )
            harness._merge_worker = lane
            lookup = harness.scheduler.callbacks.halted_lane_merge_waiter
            assert lookup is not None

            assert lookup('W') == HaltedLaneWaiter(
                task_id='W', request_id=request.request_id, lane='normal',
            )
            assert lookup('other') is None
