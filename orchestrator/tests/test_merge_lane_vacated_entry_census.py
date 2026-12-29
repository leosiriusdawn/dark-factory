"""A vacated in-flight entry is invisible to the lane's census (task 4582)
and is never re-parked by the head-failure cascade (task 4151), driven
through public submission over a real tmp git repo (task 6342).
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any, Literal, assert_never

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    LaneRun,
    RecordingEscalations,
    TreeKeyedRemote,
    TreeVerdict,
    VerifyScript,
    commit_tree,
    fails,
    hangs_until,
    healthy_verify_clock,
    lane_entry,
    lane_scene_config,
    lane_state,
    make_lane,
    passes,
    raises_after,
    running_lane,
    slot_states,
)
from _orch_helpers import wait_responsive
from _spec_lane_scene import always_green
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps, MergeVerifyLeaseContended
from orchestrator.merge_lane import MergeLane, MergeRequest
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import HostAllocator, HostLease

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
_SEED = RepoSeed(files=(('README.md', '# Test\n'),), message='Initial commit')
_HEAD_HOST = 'head-host'
_VerifyExit = Literal['lane_contended', 'no_progress', 'abandon']
_REQUEUE_TRIGGERS: tuple[_VerifyExit, ...] = ('lane_contended', 'no_progress')
_POLL_SECS = 0.005
_SETTLE_POLLS = 200


@dataclasses.dataclass(frozen=True)
class _Scene:
    git_ops: GitOps
    config: OrchestratorConfig
    repo: Path


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo', _SEED)
    config = lane_scene_config(
        repo, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
    )
    return _Scene(git_ops=GitOps(_GIT, repo), config=config, repo=repo)


async def _request(scene: _Scene, name: str) -> MergeRequest:
    worktree = (await scene.git_ops.create_worktree(name)).path
    (worktree / f'{name}.txt').write_text(f'{name}\n')
    await scene.git_ops.commit(worktree, f'{name}: own work')
    return MergeRequest(
        task_id=name,
        branch=QueuedBranch.parse(name, _GIT.branch_prefix),
        worktree=worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
        lane='normal',
    )


async def _until(predicate: Callable[[], bool]) -> None:
    while not predicate():
        await asyncio.sleep(_POLL_SECS)


async def _settle(predicate: Callable[[], bool]) -> None:
    """Give the lane up to ``_SETTLE_POLLS`` short turns to make *predicate*
    hold, and return either way: the caller's assertion, not a timeout,
    then reports what is still there.
    """
    for _ in range(_SETTLE_POLLS):
        if predicate():
            return
        await asyncio.sleep(_POLL_SECS)


@dataclasses.dataclass(frozen=True)
class _VacatedScene:
    """A running lane whose head H still verifies, after R's verify exited."""

    lane: MergeLane
    run: LaneRun
    queue: asyncio.Queue[Any]
    verifier: FakeVerifier
    remote: TreeKeyedRemote
    escalations: RecordingEscalations
    head_release: asyncio.Event
    head: MergeRequest
    req: MergeRequest
    main_sha: str


@dataclasses.dataclass(frozen=True)
class _VacateReleaseFault:
    """Makes the first cancel-release of a local lease raise, so a vacate
    leaves its entry un-vacated, lease and all; ``raised`` is set as it does."""

    monkeypatch: pytest.MonkeyPatch
    raised: asyncio.Event = dataclasses.field(default_factory=asyncio.Event)

    def install(self, allocator: HostAllocator) -> None:
        real = allocator.cancel_and_release

        async def cancel_and_release(lease: HostLease | None, **kwargs: Any) -> bool:
            if lease is not None and lease.is_local and not self.raised.is_set():
                self.raised.set()
                raise OSError('test: the vacate lease release fails')
            return await real(lease, **kwargs)

        self.monkeypatch.setattr(allocator, 'cancel_and_release', cancel_and_release)


def _r_script(trigger: _VerifyExit, release: asyncio.Event, entered: asyncio.Event) -> VerifyScript:
    """R's verify: 'lane_contended' raises the lease contention once *release*
    is set; every other trigger hangs until then."""
    if trigger == 'lane_contended':
        contended = MergeVerifyLeaseContended(Path('/x/_merge-verify.lock'), 300.0)
        return raises_after(release, contended, entered=entered)
    if trigger == 'no_progress' or trigger == 'abandon':
        return hangs_until(release, entered=entered)
    assert_never(trigger)


@contextlib.asynccontextmanager
async def _vacated_scene(
    scene: _Scene, trigger: _VerifyExit, *, head_verdict: TreeVerdict = always_green,
    release_fault: _VacateReleaseFault | None = None,
) -> AsyncIterator[_VacatedScene]:
    """Run a lane until R's verify has exited through *trigger*.

    H's remote verify is held until the scene's ``head_release`` is set, and
    then answers with *head_verdict* of the merge commit's tree.

    'lane_contended' and 'no_progress' requeue R, and ``halt_admission()``
    (taken before R's verify exits) holds it in its lane buffer; 'abandon'
    cancels R's outcome, and the lane drops it.

    After an abandon the scene waits for R's 'local' lease to come back, read
    from the hosts census rather than from the filter under test, and only
    then lets the retire that follows settle. A vacated entry that still
    renders therefore fails the test's own assertion, which names it, rather
    than timing out this wait. With a *release_fault* that lease is never
    handed back, so the scene waits for the fault to fire instead.
    """
    head = await _request(scene, 'head')
    req = await _request(scene, 'req')
    main_sha = await scene.git_ops.get_main_sha()
    clock = healthy_verify_clock()
    head_entered = asyncio.Event()
    head_release = asyncio.Event()
    remote = TreeKeyedRemote(
        _HEAD_HOST, scene.repo, verdict=head_verdict, hold=lambda files: True,
        release=head_release, entered=head_entered,
    )
    r_release = asyncio.Event()
    r_entered = asyncio.Event()
    verifier = FakeVerifier(scripts={req.task_id: _r_script(trigger, r_release, r_entered)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    escalations = RecordingEscalations()
    lane = make_lane(
        scene.git_ops, queue,
        verifier=verifier, clock=clock, escalation_queue=escalations,
        speculation_depth=2, remote_runners=[remote],
    )
    if release_fault is not None:
        release_fault.install(lane.ensure_host_allocator(scene.config))

    async with running_lane(lane) as run:
        await queue.put(head)
        await wait_responsive(head_entered.wait(), label='head verify under way on the remote')
        await queue.put(req)
        await wait_responsive(r_entered.wait(), label='R verify under way on local')
        assert slot_states(lane).get('local') == 'busy', lane.snapshot()['hosts']
        if trigger == 'abandon' and release_fault is not None:
            req.result.cancel()
            await wait_responsive(
                release_fault.raised.wait(), label="abandoned R's vacate failed its lease release",
            )
        elif trigger == 'abandon':
            req.result.cancel()
            await wait_responsive(
                _until(lambda: slot_states(lane).get('local') == 'free'),
                label="abandoned R's verify handed its local lease back",
            )
            await _settle(lambda: lane_state(lane, req.request_id) is None)
        else:
            lane.halt_admission('test: hold the requeued request')
            if trigger == 'lane_contended':
                r_release.set()
            elif trigger == 'no_progress':
                clock.content_tick = 0.0
            else:
                assert_never(trigger)
            await wait_responsive(
                _until(lambda: req.request_id in lane.unfrozen_suffix()),
                label=f'R requeued by {trigger} into its lane buffer',
            )
        yield _VacatedScene(
            lane=lane, run=run, queue=queue, verifier=verifier, remote=remote,
            escalations=escalations,
            head_release=head_release, head=head, req=req, main_sha=main_sha,
        )


class TestVacatedInflightEntryRendersAtMostOnce:
    """R's vacated entry is invisible to every in-flight reader: a requeued R
    renders exactly once, as queued, and never in the frozen prefix; a
    dropped R does not render at all (task 4582).

    Scene: head H verifies without end on the remote 'head-host'. R, merged
    speculatively behind it (``speculation_depth=2``), verifies on 'local',
    so R's entry sits behind H in the pipeline and cannot reach head of line
    while H verifies. R's verify then exits, leaving its vacated entry there.

    ``snapshot()`` keeps one row per request_id, the head-of-line copy
    (worker.py::_first_copy_per_request), so a leaked vacated entry never
    shows as a second row. It shows as R's one row carrying the corpse's
    in-flight state instead of 'queued', which is what the requeue test's
    state assertion catches.

    Read through the public seams only: ``snapshot()`` (entries, depth,
    occupancy, verify_in_progress, frozen_prefix, the hosts census),
    ``frozen_prefix()``, ``unfrozen_suffix()`` and
    ``check_frozen_prefix_invariant()``.
    """

    @pytest.mark.parametrize('trigger', _REQUEUE_TRIGGERS)
    async def test_requeued_request_renders_once_as_queued(
        self, scene: _Scene, trigger: _VerifyExit,
    ) -> None:
        async with _vacated_scene(scene, trigger) as vacated:
            lane = vacated.lane
            rid = vacated.req.request_id
            head = vacated.head
            snap = lane.snapshot()
            entries = snap['entries']

            assert [e['state'] for e in entries if e['request_id'] == rid] == ['queued'], (
                f'the requeued request must render once, as its lane-buffer copy, '
                f'not as its vacated in-flight entry: {entries!r}'
            )
            assert rid not in lane.frozen_prefix(), (
                f'a vacated entry is not frozen: {lane.frozen_prefix()!r} {entries!r}'
            )
            assert rid in lane.unfrozen_suffix(), f'{lane.unfrozen_suffix()!r} {entries!r}'
            assert lane.check_frozen_prefix_invariant(vacated.main_sha) == [], (
                f'{lane.check_frozen_prefix_invariant(vacated.main_sha)!r} {entries!r}'
            )
            assert snap['depth'] == 2 == len(entries), (
                f'depth must count the two live requests: depth={snap["depth"]} {entries!r}'
            )
            assert snap['occupancy']['inflight_by_host'] == {_HEAD_HOST: [head.task_id]}, (
                f'{snap["occupancy"]!r} {entries!r}'
            )
            assert snap['occupancy']['inflight_total'] == 1, f'{snap["occupancy"]!r} {entries!r}'
            assert snap['verify_in_progress'] is not None, f'{entries!r}'
            assert snap['verify_in_progress']['task_id'] == head.task_id, (
                f'{snap["verify_in_progress"]!r} {entries!r}'
            )
            assert snap['frozen_prefix']['request_ids'] == [head.request_id], (
                f'{snap["frozen_prefix"]!r} {entries!r}'
            )
            assert slot_states(lane).get('local') == 'free', (
                f'the vacate must hand R\'s local lease back: {snap["hosts"]!r} {entries!r}'
            )

    async def test_dropped_request_does_not_render(self, scene: _Scene) -> None:
        async with _vacated_scene(scene, 'abandon') as vacated:
            lane = vacated.lane
            rid = vacated.req.request_id
            snap = lane.snapshot()
            entries = snap['entries']

            assert lane_entry(lane, rid) is None, (
                f'a dropped request must not render as its vacated entry: {entries!r}'
            )
            assert rid not in lane.frozen_prefix(), f'{lane.frozen_prefix()!r} {entries!r}'
            assert snap['depth'] == 1, f'{entries!r}'
            assert snap['occupancy']['inflight_by_host'] == {_HEAD_HOST: [vacated.head.task_id]}, (
                f'{snap["occupancy"]!r} {entries!r}'
            )
            assert snap['verify_in_progress'] is not None, f'{entries!r}'
            assert snap['verify_in_progress']['task_id'] == vacated.head.task_id, (
                f'{snap["verify_in_progress"]!r} {entries!r}'
            )
            assert slot_states(lane).get('local') == 'free', (
                f'the drop must hand R\'s local lease back: {snap["hosts"]!r} {entries!r}'
            )
            assert lane.check_frozen_prefix_invariant(vacated.main_sha) == [], (
                f'{lane.check_frozen_prefix_invariant(vacated.main_sha)!r} {entries!r}'
            )


def _red_iff_head(files: frozenset[str]) -> VerifyResult:
    if 'head.txt' in files:
        return fails(category='test_failure', summary='red head').result
    return passes().result


class TestDroppedEntryStaysDroppedThroughHeadFailure:
    """R's verify dropped R (sole-waiter abandon), and its vacated entry still
    sits behind H. When H then fails, the head-failure cascade must dispose
    of that entry, not re-park or re-merge a request already retired to
    TERMINAL (task 4151).

    A third request landing is the barrier: its verify can only be
    dispatched once the cascade iteration has ended, whereas H's outcome
    resolves before the cascade runs and the lane's stop drains in-flight
    entries.

    'release_fails' covers the entry that only its DROPPED status marks as
    settled: R's vacate could not release its lease, so the entry is not
    vacated when the cascade tears it down.
    """

    @pytest.mark.parametrize('vacate', ['releases', 'release_fails'])
    async def test_a_dropped_request_is_not_reparked_when_the_head_fails(
        self, scene: _Scene, monkeypatch: pytest.MonkeyPatch, vacate: str,
    ) -> None:
        fault = _VacateReleaseFault(monkeypatch) if vacate == 'release_fails' else None
        async with _vacated_scene(
            scene, 'abandon', head_verdict=_red_iff_head, release_fault=fault,
        ) as vacated:
            vacated.head_release.set()
            head_outcome = await vacated.run.outcome(vacated.head)
            zed = await _request(scene, 'zed')
            await vacated.queue.put(zed)
            zed_outcome = await vacated.run.outcome(zed)

            rejected = [
                e for e in vacated.escalations.filed
                if e.category == 'merge_lifecycle_transition_rejected'
            ]
            assert rejected == [], (
                f'the cascade re-entered the dropped request from TERMINAL: '
                f'{[e.summary for e in rejected]!r}'
            )
            assert vacated.verifier.verified.count(vacated.req.task_id) == 1, (
                f"R's own verify ran once, locally: {vacated.verifier.verified!r}"
            )
            remote_trees = [await commit_tree(scene.repo, sha) for sha in vacated.remote.calls]
            assert not [t for t in remote_trees if 'req.txt' in t], (
                f'the dropped request must never be re-verified remotely: '
                f'{[sorted(t) for t in remote_trees]!r}'
            )
            on_main = await commit_tree(scene.repo, 'main')
            assert 'req.txt' not in on_main, f'{sorted(on_main)!r}'
            assert 'head.txt' not in on_main, f'{sorted(on_main)!r}'
            assert head_outcome.status == 'blocked', f'{head_outcome!r}'
            assert zed_outcome.status == 'done', f'{zed_outcome!r}'
