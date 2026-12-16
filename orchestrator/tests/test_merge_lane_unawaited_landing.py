"""The merge lane tells an unawaited-landing sink about each single request no
workflow awaits that landed, or that it found already on main (task 13019).

``MergeIntake.buffer_owned_request`` is the merger's first sighting of every
single request this process merges. There it registers a done-callback that
hands the sink an ``UnawaitedLanding`` when the request settled ``done`` with a
merge commit (``LANDED``) or ``already_merged`` (``ALREADY_ON_MAIN``), unless a
workflow awaits the request (``awaited_by_workflow``). The harness's sink marks
a parked carrier task done; this file pins only what the lane reports.

Only public seams are driven: a real ``SpeculativeMergeWorker`` over a real
repository, requests submitted through
``merge_lane/intake.py::coalesce_or_enqueue_merge_request``, and the request
futures.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import README_SEED, seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT, running_merge_worker
from _merge_intake_fixtures import INTAKE_GIT, settled
from _merge_lane_fakes import lane_scene_config, make_lane
from _orch_helpers import wait_responsive
from _parked_task_store import single_request, submit_single
from _scene_git import commit, git, gitops_task_branch

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import (
    InFlightMergeRegistry,
    MergeLane,
    MergeOutcome,
    MergeRequest,
    UnawaitedLanding,
    UnawaitedLandingKind,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


class RecordingLandingSink:
    def __init__(self) -> None:
        self.landings: list[UnawaitedLanding] = []

    def note_unawaited_landing(self, landing: UnawaitedLanding) -> None:
        self.landings.append(landing)


@dataclass
class _Scene:
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig
    sink: RecordingLandingSink
    queue: asyncio.Queue[Any]
    lane: MergeLane
    registry: InFlightMergeRegistry = field(default_factory=InFlightMergeRegistry)

    async def carrier(
        self, tid: str, *, files: dict[str, str] | None = None, awaited_by_workflow: bool = False,
    ) -> MergeRequest:
        """Cut *tid*'s branch off main with one commit, and submit its single request."""
        await gitops_task_branch(
            self.git_ops, tid, files or {f'{tid}.txt': f'# {tid}\n'}, f'Add {tid}',
        )
        req = single_request(self.config, tid, awaited_by_workflow=awaited_by_workflow)
        await submit_single(self.registry, req, self.queue)
        return req

    def advance_main(self, name: str, content: str = 'unrelated\n') -> str:
        return commit(self.repo, f'main: {name}', {name: content})

    def main_tip(self) -> str:
        return git(self.repo, 'rev-parse', 'main')

    async def settle(self, req: MergeRequest) -> MergeOutcome:
        """Run the lane until *req* settles, then let its done-callbacks run."""
        async with running_merge_worker(self.lane):
            outcome = await wait_responsive(
                req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT,
                label=f'{req.task_id} merge outcome',
            )
        await settled()
        return outcome


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo', README_SEED)
    git_ops = GitOps(INTAKE_GIT, repo)
    sink = RecordingLandingSink()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    return _Scene(
        repo=repo,
        git_ops=git_ops,
        config=lane_scene_config(repo, INTAKE_GIT, merge_verify_min_free_disk_bytes=0),
        sink=sink,
        queue=queue,
        lane=make_lane(git_ops, queue, unawaited_landing_sink=sink),
    )


def _landing(req: MergeRequest, kind: UnawaitedLandingKind, merge_sha: str | None) -> UnawaitedLanding:
    return UnawaitedLanding(
        task_id=req.task_id, request_id=req.request_id, branch=req.branch.full_name,
        kind=kind, merge_sha=merge_sha,
    )


async def test_an_unawaited_request_landed_by_a_merge_commit_is_reported_once(
    scene: _Scene,
) -> None:
    req = await scene.carrier('c1')
    scene.advance_main('unrelated.txt')

    outcome = await scene.settle(req)

    assert outcome.status == 'done', outcome
    assert outcome.merge_sha == scene.main_tip()
    assert scene.sink.landings == [_landing(req, UnawaitedLandingKind.LANDED, outcome.merge_sha)]


async def test_a_request_a_workflow_awaits_is_never_reported(scene: _Scene) -> None:
    req = await scene.carrier('c2', awaited_by_workflow=True)
    scene.advance_main('unrelated.txt')

    outcome = await scene.settle(req)

    assert outcome.status == 'done', outcome
    assert scene.sink.landings == []


async def test_a_tip_main_already_contains_is_reported_already_on_main(scene: _Scene) -> None:
    req = await scene.carrier('c3')
    git(scene.repo, 'merge', '--ff-only', 'task/c3')

    outcome = await scene.settle(req)

    assert outcome.status == 'already_merged', outcome
    assert scene.sink.landings == [_landing(req, UnawaitedLandingKind.ALREADY_ON_MAIN, None)]


async def test_a_patch_equivalent_landing_is_reported_already_on_main(scene: _Scene) -> None:
    req = await scene.carrier('c4')
    tip = git(scene.repo, 'rev-parse', 'task/c4')
    scene.advance_main('unrelated.txt')
    git(scene.repo, 'cherry-pick', tip)
    assert not await scene.git_ops.is_ancestor(tip, 'main')

    outcome = await scene.settle(req)

    assert outcome.status == 'already_merged', outcome
    assert scene.sink.landings == [_landing(req, UnawaitedLandingKind.ALREADY_ON_MAIN, None)]


async def test_a_conflicting_request_is_never_reported(scene: _Scene) -> None:
    req = await scene.carrier('c5', files={'clash.txt': 'carrier\n'})
    scene.advance_main('clash.txt', 'main\n')

    outcome = await scene.settle(req)

    # The lane answers a real rebase conflict as blocked, naming the clash.
    assert outcome.status == 'blocked', outcome
    assert outcome.conflict_evidence is not None
    assert outcome.conflict_evidence.conflicted_paths == ('clash.txt',)
    assert scene.sink.landings == []


class TestUnawaitedLandingShape:
    """A landing names its merge commit exactly when the lane made one."""

    async def test_landed_without_a_merge_sha_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r"kind='landed'.*merge_sha=None"):
            UnawaitedLanding(
                task_id='t', request_id='mr-1', branch='task/t',
                kind=UnawaitedLandingKind.LANDED, merge_sha=None,
            )

    async def test_already_on_main_with_a_merge_sha_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r"kind='already_on_main'.*merge_sha='abc'"):
            UnawaitedLanding(
                task_id='t', request_id='mr-1', branch='task/t',
                kind=UnawaitedLandingKind.ALREADY_ON_MAIN, merge_sha='abc',
            )
