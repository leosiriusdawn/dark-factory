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
``merge_lane/intake.py::dedupe_merge_request``, and the request
futures.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _git_fixtures import README_SEED, RepoSeed, seed_repo
from _live_merge_worker import REAL_GIT_MERGE_RESULT_TIMEOUT, running_merge_worker
from _merge_intake_fixtures import INTAKE_GIT, settled
from _merge_lane_fakes import lane_scene_config, make_lane
from _narrow_gate_fixtures import REGISTERED_MODULE, scene_config_with_registry
from _orch_helpers import wait_responsive
from _parked_task_store import single_request, submit_single
from _recording_event_store import _RecordingEventStore
from _scene_git import commit, git, gitops_task_branch, task_branch_worktree
from shared.branch_names import QueuedBranch

from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import (
    GroupMergeRequest,
    InFlightMergeRegistry,
    MergeLane,
    MergeOutcome,
    MergeRequest,
    UnawaitedLanding,
    UnawaitedLandingKind,
)
from orchestrator.narrow_gate_config import NarrowMergeGateConfig

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


class RecordingLandingSink:
    def __init__(self, *, raise_first: int = 0) -> None:
        self.landings: list[UnawaitedLanding] = []
        self.raise_first = raise_first

    def note_unawaited_landing(self, landing: UnawaitedLanding) -> None:
        if self.raise_first:
            self.raise_first -= 1
            raise RuntimeError(f'sink refused {landing.request_id}')
        self.landings.append(landing)


@dataclass
class _Scene:
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig
    sink: RecordingLandingSink
    queue: asyncio.Queue[Any]
    lane: MergeLane
    events: _RecordingEventStore
    registry: InFlightMergeRegistry = field(default_factory=InFlightMergeRegistry)
    members_marked_done: dict[str, str] = field(default_factory=dict)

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

    async def train(self, train_id: str, member_ids: Sequence[str]) -> GroupMergeRequest:
        """Stack one commit per member, each branch cut off the one before, and queue the train.

        Every member reads merge-deferred, and each member done-write the
        train's own callback makes is recorded in *members_marked_done*.
        """
        prefix = self.git_ops.config.branch_prefix
        base = self.git_ops.config.main_branch
        for mid in member_ids:
            await task_branch_worktree(
                self.repo, branch=f'{prefix}{mid}', worktree=self.git_ops.worktree_base / mid,
                files={f'{mid}.txt': f'# {mid}\n'}, message=f'Add {mid}', base=base,
            )
            base = f'{prefix}{mid}'
        tip = member_ids[-1]

        async def all_parked(ids: list[str]) -> dict[str, str]:
            return dict.fromkeys(ids, 'merge-deferred')

        async def mark_member_done(mid: str, merge_sha: str) -> None:
            self.members_marked_done[mid] = merge_sha

        req = GroupMergeRequest(
            task_id=tip, branch=QueuedBranch.parse(f'{prefix}{tip}', prefix),
            worktree=self.git_ops.worktree_base / tip, pre_rebased=False, task_files=None,
            module_configs=[], config=self.config,
            result=asyncio.get_running_loop().create_future(),
            train_id=train_id, member_task_ids=list(member_ids),
            tip_branch=QueuedBranch.parse(f'{prefix}{tip}', prefix), tip_task_id=tip,
            status_check=all_parked, mark_member_done=mark_member_done,
        )
        await self.queue.put(req)
        return req

    def advance_main(self, name: str, content: str = 'unrelated\n') -> str:
        return commit(self.repo, f'main: {name}', {name: content})

    def main_tip(self) -> str:
        return git(self.repo, 'rev-parse', 'main')

    async def settle(self, req: MergeRequest) -> MergeOutcome:
        """Run the lane until *req* settles, then let its done-callbacks run."""
        [outcome] = await self.settle_all(req)
        return outcome

    async def settle_all(self, *reqs: MergeRequest) -> list[MergeOutcome]:
        """Run the lane until every one of *reqs* settles, then let their done-callbacks run."""
        async with running_merge_worker(self.lane):
            outcomes = [
                await wait_responsive(
                    req.result, timeout=REAL_GIT_MERGE_RESULT_TIMEOUT,
                    label=f'{req.task_id} merge outcome',
                )
                for req in reqs
            ]
        await settled()
        return outcomes


def _plain_config(repo: Path) -> OrchestratorConfig:
    return lane_scene_config(repo, INTAKE_GIT, merge_verify_min_free_disk_bytes=0)


def _build_scene(
    tmp_path: Path, *, sink: RecordingLandingSink | None = None, seed: RepoSeed = README_SEED,
    config: Callable[[Path], OrchestratorConfig] = _plain_config,
) -> _Scene:
    """A lane over a fresh repository seeded with *seed*, whose unawaited landings go to *sink*."""
    repo = seed_repo(tmp_path / 'repo', seed)
    git_ops = GitOps(INTAKE_GIT, repo)
    sink = RecordingLandingSink() if sink is None else sink
    queue: asyncio.Queue[Any] = asyncio.Queue()
    events = _RecordingEventStore()
    return _Scene(
        repo=repo,
        git_ops=git_ops,
        config=config(repo),
        sink=sink,
        queue=queue,
        lane=make_lane(git_ops, queue, unawaited_landing_sink=sink, event_store=events),
        events=events,
    )


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    return _build_scene(tmp_path)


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


async def test_a_train_that_lands_is_never_reported(scene: _Scene) -> None:
    # A train carries no awaited_by_workflow and is named for its tip task, so
    # only its own exclusion keeps the sink from racing the train's member
    # done-writes on that tip.
    req = await scene.train('train-g', ['g1', 'g2'])
    scene.advance_main('unrelated.txt')

    outcome = await scene.settle(req)

    assert outcome.status == 'done', outcome
    assert req.awaited_by_workflow is False
    assert set(scene.members_marked_done) == {'g1', 'g2'}
    assert scene.sink.landings == []


async def test_a_docs_only_request_landed_by_the_docs_lane_is_reported(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The docs lane settles its request as a decided passthrough, not on the
    # head path, so this pins that the chokepoint sees that landing too. Its
    # gate runs only with a discovered module registry, hence the seed.
    def docs_gate_config(repo: Path) -> OrchestratorConfig:
        monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
        return scene_config_with_registry(
            tmp_path / 'dark-factory-orchestrator.yaml', repo, INTAKE_GIT,
            narrow_merge_gate=NarrowMergeGateConfig(enabled=True, docs_paths=['*.md', 'docs/**']),
            merge_verify_min_free_disk_bytes=0,
        )

    scene = _build_scene(
        tmp_path, config=docs_gate_config,
        seed=RepoSeed(files=(*README_SEED.files, *REGISTERED_MODULE.items()), message='seed'),
    )
    req = await scene.carrier('d1', files={'docs/d1.md': '# d1\n'})
    assert req.lane == 'docs'
    scene.advance_main('docs/unrelated.md')

    outcome = await scene.settle(req)

    assert outcome.status == 'done', outcome
    decided_by = [
        record['data']['decided_by'] for name, record in scene.events.events
        if name == str(EventType.merge_gate_resolution) and record['task_id'] == 'd1'
    ]
    assert decided_by == ['docs_lane']
    assert scene.sink.landings == [_landing(req, UnawaitedLandingKind.LANDED, outcome.merge_sha)]


async def test_a_raising_sink_disturbs_neither_the_request_nor_the_lane(
    tmp_path: Path, caplog: pytest.LogCaptureFixture,
) -> None:
    scene = _build_scene(tmp_path, sink=RecordingLandingSink(raise_first=1))
    first = await scene.carrier('r1')
    second = await scene.carrier('r2')
    scene.advance_main('unrelated.txt')
    loop = asyncio.get_running_loop()
    loop_faults: list[dict[str, Any]] = []
    previous_handler = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, ctx: loop_faults.append(ctx))

    try:
        with caplog.at_level(logging.ERROR, logger='orchestrator.merge_lane'):
            first_outcome, second_outcome = await scene.settle_all(first, second)
    finally:
        loop.set_exception_handler(previous_handler)

    assert (first_outcome.status, second_outcome.status) == ('done', 'done')
    assert 'telling the unawaited-landing sink about request' in caplog.text
    assert loop_faults == []
    assert scene.sink.landings == [
        _landing(second, UnawaitedLandingKind.LANDED, second_outcome.merge_sha),
    ]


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
