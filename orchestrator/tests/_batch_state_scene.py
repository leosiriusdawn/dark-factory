"""The deep-chain lane scenes the merge lane's batch-state rows run in (task 11051).

A scene is a ``RestartScene`` (one repo, one events db, one merge journal) whose
config switches deep chains on and verifies every tree on the local host, so one
verify runs at a time and the order of verdicts follows the order of requests.
Verdicts are keyed on the verified tree's ``*.txt`` files (``TreeKeyedVerifier``),
so a member is red because of its file. Everything is read through public
seams: request futures, ``snapshot()``, ``lane.batch_state`` and the events db.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any

from _git_fixtures import README_SEED, seed_repo
from _merge_intake_fixtures import INTAKE_GIT
from _merge_lane_fakes import (
    LaneRun,
    RestartScene,
    TreeKeyedVerifier,
    TreeTest,
    TreeVerdict,
    branch_merge_request,
    fails,
    lane_scene_config,
    no_tree,
    passes,
    pinned_batch_size,
    running_lane,
    worktree_tree,
)

from orchestrator.config import MergeDeepConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import AdvanceOutcome, GitOps
from orchestrator.merge_lane import MergeLane, MergeRequest
from orchestrator.merge_lane.intake import enqueue_merge_request
from orchestrator.verify import VerifyResult

__all__ = [
    'CasFailsAtGitOps',
    'HoldingTreeVerifier',
    'Running',
    'batch_rows',
    'chain_depth_reasons',
    'chain_items',
    'deep_scene',
    'first_call',
    'first_verdict',
    'nth_call',
    'observation_ids',
    'red_with',
    'running',
    'task_request',
    'tree_tips',
]

_EVERY_ROW = 100_000


class CasFailsAtGitOps(GitOps):
    """The real GitOps, except that advance call number *at* answers ``cas_failed`` and moves nothing."""

    def __init__(self, config: Any, project_root: Path, *, at: int) -> None:
        super().__init__(config, project_root)
        self.at = at
        self.advances = 0

    async def advance_main(self, merge_sha: str, *args: Any, **kwargs: Any) -> AdvanceOutcome:
        self.advances += 1
        if self.advances == self.at:
            return AdvanceOutcome('cas_failed')
        return await super().advance_main(merge_sha, *args, **kwargs)


def deep_scene(
    tmp_path: Path, *, chain_cap: int = 4, advance_fails_at: int | None = None, **overrides: Any,
) -> RestartScene:
    """A scene whose head chains up to *chain_cap* items, every verify on the local host;
    with *advance_fails_at*, that advance of main answers ``cas_failed``.

    A *chain_cap* of 2 or more pins every batch at *chain_cap* items
    (``pinned_batch_size``) unless *overrides* name ``merge_evidence``.
    """
    repo = seed_repo(tmp_path / 'repo', README_SEED)
    deep = MergeDeepConfig(
        chain_cap=chain_cap, chain_build_timeout_secs=300.0,
        chain_reservation_timeout_secs=1e9,
    )
    config = lane_scene_config(
        repo, INTAKE_GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
        merge_verify_min_free_disk_bytes=0, merge_deep=deep,
        **{**_pinned_size(chain_cap), **overrides},
    )
    assert config.merge_deep.model_dump() == deep.model_dump(), 'an operational yaml reached the scene config'
    git_ops = (
        GitOps(INTAKE_GIT, repo) if advance_fails_at is None
        else CasFailsAtGitOps(INTAKE_GIT, repo, at=advance_fails_at)
    )
    return RestartScene(
        git_ops=git_ops, config=config,
        events_db=tmp_path / 'events.db', journal=tmp_path / 'merge_queue.json',
    )


def _pinned_size(chain_cap: int) -> dict[str, Any]:
    return {'merge_evidence': pinned_batch_size(chain_cap)} if chain_cap >= 2 else {}


async def task_request(scene: RestartScene, name: str, **fields: Any) -> MergeRequest:
    """Task *name*'s request: a branch adding ``<name>.txt``, with any MergeRequest *fields* replaced."""
    request = await branch_merge_request(scene.git_ops, scene.config, name, filename=f'{name}.txt')
    return dataclasses.replace(request, **fields) if fields else request


def red_with(*names: str) -> TreeVerdict:
    """Red (a test failure) for any tree holding one of *names*' files; green otherwise."""
    red_files = frozenset(f'{name}.txt' for name in names)

    def verdict(files: frozenset[str]) -> VerifyResult:
        if files & red_files:
            return fails(category='test', summary=f'red: {sorted(files & red_files)}').result
        return passes().result
    return verdict


class HoldingTreeVerifier(TreeKeyedVerifier):
    """A ``TreeKeyedVerifier`` whose verify of a tree *hold* selects sets ``entered``
    and waits for ``release`` first; a verify never released waits until it is cancelled."""

    def __init__(self, verdict: TreeVerdict, *, hold: TreeTest, raising: TreeTest = no_tree) -> None:
        super().__init__(verdict, raising=raising)
        self.hold = hold
        self.entered, self.release = asyncio.Event(), asyncio.Event()

    async def run_scoped(
        self, worktree: Path, config: Any, module_configs: list[Any],
        task_files: list[str] | None = None, **options: Any,
    ) -> VerifyResult:
        if self.hold(worktree_tree(worktree)):
            self.entered.set()
            await self.release.wait()
        return await super().run_scoped(worktree, config, module_configs, task_files, **options)


@dataclasses.dataclass(frozen=True)
class Running:
    """A running lane and the queue it takes requests from."""

    lane: MergeLane
    queue: asyncio.Queue[Any]
    run: LaneRun

    def put(self, *requests: MergeRequest) -> None:
        for request in requests:
            self.queue.put_nowait(request)

    async def submit(self, events: EventStore, *requests: MergeRequest) -> None:
        """Enqueue *requests* as the harness does: each writes its merge_queued row now, its merge_finalized row when it resolves."""
        for request in requests:
            await enqueue_merge_request(self.queue, request, events)


@contextlib.asynccontextmanager
async def running(
    scene: RestartScene, verifier: TreeKeyedVerifier, *, run_id: str = 'first',
    speculation_depth: int = 1, remote_runners: Sequence[Any] = (), **lane_kwargs: Any,
) -> AsyncIterator[Running]:
    """A first-process lane over *scene*, run for the block: local host only unless given *remote_runners*."""
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = scene.lane(
        queue, run_id=run_id, verifier=verifier, speculation_depth=speculation_depth,
        remote_runners=list(remote_runners), **lane_kwargs,
    )
    async with running_lane(lane) as run:
        yield Running(lane, queue, run)


def _rows(scene: RestartScene, event_type: EventType) -> list[dict[str, Any]]:
    return scene.events('reader').fetch_events_after([event_type], 0, _EVERY_ROW)


def batch_rows(scene: RestartScene, change: str) -> list[dict[str, Any]]:
    """The data of every ``merge_batch_state`` row of *change*, from every run, oldest first."""
    return [row['data'] for row in _rows(scene, EventType.merge_batch_state) if row['data']['change'] == change]


def chain_items(scene: RestartScene, task_id: str) -> list[int]:
    """The ``chain_items`` of every verify *task_id* owned, from every run, in order."""
    return [
        row['data']['chain_items'] for row in _rows(scene, EventType.merge_verify)
        if row['task_id'] == task_id
    ]


def chain_depth_reasons(scene: RestartScene, task_id: str) -> list[dict[str, Any] | None]:
    """The ``chain_depth_reason`` of every verify *task_id* owned, from every run, in order."""
    return [
        row['data']['chain_depth_reason'] for row in _rows(scene, EventType.merge_verify)
        if row['task_id'] == task_id
    ]


def observation_ids(scene: RestartScene, task_id: str) -> list[str]:
    """The observation id of every verdict of a verify *task_id* owned, in order."""
    return [
        row['data']['observation_id'] for row in _rows(scene, EventType.merge_observation)
        if row['task_id'] == task_id
    ]


def nth_call(n: int, test: TreeTest) -> TreeTest:
    """*test*, true only the *n*-th time it holds."""
    held: list[bool] = []

    def nth(files: frozenset[str]) -> bool:
        if not test(files):
            return False
        held.append(True)
        return len(held) == n
    return nth


def tree_tips(scene: RestartScene, task_id: str) -> dict[str, str]:
    """Each member's tip, by request id, in the tree of the first verify *task_id* owned."""
    row = next(
        row for row in _rows(scene, EventType.merge_observation) if row['task_id'] == task_id
    )
    return {member['request_id']: member['tip'] for member in row['data']['tree']['members']}


def first_call(test: TreeTest) -> TreeTest:
    """*test*, true at most once: for a fault that is transient, not caused by the tree."""
    return nth_call(1, test)


def first_verdict(first: VerifyResult, then: TreeVerdict) -> TreeVerdict:
    """*first* for the first verify, *then* of the tree for every later one."""
    taken = first_call(lambda files: True)
    return lambda files: first if taken(files) else then(files)

