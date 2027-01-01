"""A train's verify reaches the lane's injected ``VerifyPort`` and runs on a
leased verify host (task 6160).

Every scene drives a stacked train through the lane's own queue over a real
tmp git repo, with the verify scripted by ``FakeVerifier``.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any
from unittest.mock import DEFAULT, AsyncMock, call

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeClock,
    FakeRemoteRunner,
    FakeVerifier,
    LaneRun,
    fails,
    hangs_until,
    healthy_verify_clock,
    lane_scene_config,
    lane_state,
    make_lane,
    merge_through_lane,
    running_lane,
    slot_states,
)
from _orch_helpers import wait_responsive
from _recording_event_store import _RecordingEventStore
from _stacked_repo import stack_branches
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import (
    TRAIN_VERIFY_FAILED_REASON_PREFIX,
    GroupMergeRequest,
    MergeLane,
    MergeRequest,
    is_merge_worker_shutdown,
)
from orchestrator.merge_lane.inline_host import INLINE_HOST_POLL_SECS
from orchestrator.verify_runner import HostAllocator, HostLease, RunnerUnavailable

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
_SEED = RepoSeed(files=(('README.md', '# Test\n'),), message='Initial commit')


@dataclasses.dataclass(frozen=True)
class _Scene:
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo', _SEED)
    return _Scene(repo=repo, git_ops=GitOps(_GIT, repo), config=lane_scene_config(repo, _GIT))


@pytest.fixture
def remote_scene(tmp_path: Path) -> _Scene:
    """A scene whose lane prefers a free remote host and, as DF's own config
    does, adopts a remote green without a local cross-check."""
    repo = seed_repo(tmp_path / 'repo', _SEED)
    config = lane_scene_config(
        repo, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
    )
    return _Scene(repo=repo, git_ops=GitOps(_GIT, repo), config=config)


async def _branch(scene: _Scene, name: str) -> Path:
    worktree = (await scene.git_ops.create_worktree(name)).path
    (worktree / f'{name}.txt').write_text(f'{name}\n')
    await scene.git_ops.commit(worktree, f'{name}: own work')
    return worktree


@dataclasses.dataclass(frozen=True)
class _Train:
    """A stacked train's request and the member callbacks it was built with."""

    request: GroupMergeRequest
    status_check: AsyncMock
    mark_member_done: AsyncMock

    @property
    def tip(self) -> str:
        return self.request.tip_task_id


async def _stacked_train(
    scene: _Scene, members: int, *, train_id: str = 'train-6160',
) -> _Train:
    names = [f'tr-{index}' for index in range(members)]
    worktrees = [await _branch(scene, name) for name in names]
    await stack_branches(scene.git_ops, *names)
    tip = QueuedBranch.parse(names[-1], _GIT.branch_prefix)
    status_check = AsyncMock(return_value=dict.fromkeys(names, 'merge-deferred'))
    mark_member_done = AsyncMock()
    request = GroupMergeRequest(
        task_id=names[-1],
        branch=tip,
        worktree=worktrees[-1],
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
        train_id=train_id,
        member_task_ids=names,
        tip_branch=tip,
        tip_task_id=names[-1],
        status_check=status_check,
        mark_member_done=mark_member_done,
    )
    return _Train(request, status_check, mark_member_done)


async def _single(scene: _Scene, name: str) -> MergeRequest:
    return MergeRequest(
        task_id=name,
        branch=QueuedBranch.parse(name, _GIT.branch_prefix),
        worktree=await _branch(scene, name),
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
    )


def _in_flight(lane: MergeLane, task_id: str) -> list[dict[str, Any]]:
    """The restart drain's in-flight verify records for *task_id*."""
    records = lane.snapshot()['restart_drain']['verifies_in_flight']
    return [record for record in records if record['task_id'] == task_id]


# ─── The train verify obeys the lane's injected verifier ────────────────────


async def test_a_red_verify_on_the_lanes_verifier_derails_the_train(scene: _Scene) -> None:
    train = await _stacked_train(scene, 2)
    verifier = FakeVerifier(default=fails(category='pytest', summary='red train verify'))
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)
    main_before = await scene.git_ops.get_main_sha()

    outcome = await merge_through_lane(lane, queue, train.request)

    assert outcome.status == 'blocked', outcome
    assert outcome.reason.startswith(TRAIN_VERIFY_FAILED_REASON_PREFIX), outcome
    assert outcome.failure_category == 'pytest'
    assert await scene.git_ops.get_main_sha() == main_before
    assert verifier.verified == [train.tip]
    train.mark_member_done.assert_not_awaited()


async def test_the_lanes_disk_guard_skips_the_train_verify(scene: _Scene) -> None:
    train = await _stacked_train(scene, 2)
    verifier = FakeVerifier(disk_reason='disk guard: test reason')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)
    main_before = await scene.git_ops.get_main_sha()

    outcome = await merge_through_lane(lane, queue, train.request)

    assert outcome.status == 'blocked', outcome
    assert outcome.reason == 'disk guard: test reason'
    assert outcome.verify_skipped is True
    assert verifier.verified == []
    assert await scene.git_ops.get_main_sha() == main_before


# ─── Remote verify hosts, given to the lane directly ────────────────────────


async def test_a_lane_given_remote_runners_verifies_a_single_on_a_free_remote_under_prefer_remote(
    remote_scene: _Scene,
) -> None:
    single = await _single(remote_scene, 'solo')
    remote = FakeRemoteRunner()
    verifier = FakeVerifier()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        remote_scene.git_ops, queue,
        verifier=verifier, remote_runners=[remote],
    )

    outcome = await merge_through_lane(lane, queue, single)

    assert outcome.status == 'done', outcome
    assert len(remote.calls) == 1
    assert verifier.verified == []


# ─── A train verifies on a host it leases from the lane ─────────────────────


async def test_a_train_verify_holds_the_local_host_slot_until_it_lands(scene: _Scene) -> None:
    train = await _stacked_train(scene, 2)
    entered = asyncio.Event()
    release = asyncio.Event()
    verifier = FakeVerifier(scripts={train.tip: hangs_until(release, entered=entered)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(entered.wait(), label='train verify under way')
        while_verifying = slot_states(lane).get('local')
        release.set()
        outcome = await run.outcome(train.request)
        after_landing = slot_states(lane).get('local')

    assert while_verifying == 'busy'
    assert outcome.status == 'done', outcome
    assert after_landing == 'free'


async def test_a_two_member_train_verifies_on_a_free_remote_under_prefer_remote(
    remote_scene: _Scene,
) -> None:
    train = await _stacked_train(remote_scene, 2)
    entered = asyncio.Event()
    release = asyncio.Event()
    remote = FakeRemoteRunner(release=release, entered=entered)
    verifier = FakeVerifier()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        remote_scene.git_ops, queue,
        verifier=verifier, remote_runners=[remote],
    )

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(entered.wait(), label='train verify under way on the remote')
        while_verifying = slot_states(lane).get('laptop')
        records = _in_flight(lane, train.tip)
        release.set()
        outcome = await run.outcome(train.request)
        after_landing = slot_states(lane).get('laptop')

    assert while_verifying == 'busy'
    assert [(r['host'], r['kind']) for r in records] == [('laptop', 'train')]
    assert outcome.status == 'done', outcome
    assert after_landing == 'free'
    assert len(remote.calls) == 1
    assert verifier.verified == []


@dataclasses.dataclass(frozen=True)
class _Unwound:
    """A remote's host census row, whether its verify was still live, and the
    verifies the snapshot still reports in flight, read the moment a
    cancelled lane's ``run()`` finished."""

    host: dict[str, Any]
    verify_live: bool
    inflight_total: int


async def _abort_a_train_verifying_on(scene: _Scene, remote: FakeRemoteRunner) -> _Unwound:
    """Cancel the lane's ``run()`` while a two-member train verifies on
    *remote*, as a lane crash or a hard shutdown does."""
    assert remote.entered is not None and remote.release is not None
    train = await _stacked_train(scene, 2)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue,
        verifier=FakeVerifier(), remote_runners=[remote],
    )

    with pytest.raises(asyncio.CancelledError):
        async with running_lane(lane) as run:
            await queue.put(train.request)
            await wait_responsive(remote.entered.wait(), label='train verify under way on the remote')
            run.task.cancel()
            await wait_responsive(asyncio.wait({run.task}), label='lane run() unwound')
            snap = lane.snapshot()
            (row,) = [host for host in snap['hosts'] if host['name'] == remote.name]
            unwound = _Unwound(
                host=row, verify_live=remote.live,
                inflight_total=snap['occupancy']['inflight_total'],
            )

    assert not remote.release.is_set()
    return unwound


async def test_cancelling_a_train_mid_verify_aborts_its_remote_verify_while_it_is_live(
    remote_scene: _Scene,
) -> None:
    """A train's verify runs inline in the merger, so cancelling the lane must
    abort the remote verify through the worker's teardown chokepoint before
    the local verify unwinds, and then free the slot."""
    remote = FakeRemoteRunner(release=asyncio.Event(), entered=asyncio.Event())

    unwound = await _abort_a_train_verifying_on(remote_scene, remote)

    assert remote.cancels[:1] == [True], (
        'the abort must precede the local cancel, or the remote verify-merge '
        f'process is orphaned (task 1757); cancels found live: {remote.cancels}'
    )
    assert unwound.verify_live is False
    assert (unwound.host['slot_state'], unwound.host['quarantined']) == ('free', False)
    assert unwound.inflight_total == 0


async def test_a_refused_cancel_parks_the_aborted_trains_remote_until_it_probes_clean(
    remote_scene: _Scene,
) -> None:
    """A remote that refuses the cancel may still be running the verify, so
    its slot is parked and freed only once the host probes clean."""
    remote = FakeRemoteRunner(release=asyncio.Event(), entered=asyncio.Event(), cancel_rc=1)

    unwound = await _abort_a_train_verifying_on(remote_scene, remote)

    assert remote.clean_probes == 1
    assert (unwound.host['slot_state'], unwound.host['quarantined']) == ('free', False)


async def test_a_three_member_train_verifies_on_a_free_remote_under_prefer_remote(
    remote_scene: _Scene,
) -> None:
    """A train's member count does not decide its verify host, so a
    three-member train takes a free remote under prefer_remote as a
    two-member one does."""
    train = await _stacked_train(remote_scene, 3)
    remote = FakeRemoteRunner()
    verifier = FakeVerifier()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        remote_scene.git_ops, queue,
        verifier=verifier, remote_runners=[remote],
    )

    outcome = await merge_through_lane(lane, queue, train.request)

    assert outcome.status == 'done', outcome
    assert len(remote.calls) == 1
    assert verifier.verified == []
    assert train.mark_member_done.await_args_list == [
        call(member, outcome.merge_sha) for member in train.request.member_task_ids
    ]


async def _until(predicate: Callable[[], bool]) -> None:
    while not predicate():
        await asyncio.sleep(0)


async def test_a_train_whose_hosts_are_all_taken_verifies_unleased_instead_of_waiting(
    scene: _Scene,
) -> None:
    """A predecessor's held verify keeps the one host. On the fake clock the
    train's park behind that predecessor runs out at once, and the train
    must then verify unleased on local rather than wait for the slot.

    The train lands, flipping its members, while the predecessor is still
    held; its outcome resolves only after the predecessor's, because the
    lane resolves outcomes in merge order.
    """
    pred = await _single(scene, 'pred')
    train = await _stacked_train(scene, 2)
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)

    async with running_lane(lane) as run:
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train.request)
        await wait_responsive(
            _until(lambda: train.mark_member_done.await_count == 2),
            label='train landed while its predecessor holds the host',
        )
        pred_held = not pred.result.done()
        release_pred.set()
        pred_outcome = await run.outcome(pred)
        train_outcome = await run.outcome(train.request)

    assert pred_held
    assert verifier.verified == ['pred', train.tip, 'pred'], (
        "the train's landing moved main under pred, so pred's gate re-verifies on the lane's verifier"
    )
    assert pred_outcome.status == 'done', pred_outcome
    assert train_outcome.status == 'done', train_outcome


async def test_a_remote_green_the_local_cross_check_contradicts_benches_the_remote(
    tmp_path: Path,
) -> None:
    """With the cross-check on, a train's remote green is re-run on local; a
    red local verdict withholds the land, quarantines the remote for
    divergence and halts the lane, exactly as for a single."""
    repo = seed_repo(tmp_path / 'repo', _SEED)
    scene = _Scene(
        repo=repo, git_ops=GitOps(_GIT, repo),
        config=lane_scene_config(
            repo, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=True,
        ),
    )
    train = await _stacked_train(scene, 2)
    remote = FakeRemoteRunner()
    verifier = FakeVerifier(default=fails(category='pytest', summary='red on local'))
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue,
        verifier=verifier, remote_runners=[remote],
    )
    main_before = await scene.git_ops.get_main_sha()

    async with running_lane(lane) as run:
        await queue.put(train.request)
        outcome = await run.outcome(train.request)
        halted = lane.is_wip_halted

    assert outcome.status == 'blocked', outcome
    assert outcome.reason.startswith(TRAIN_VERIFY_FAILED_REASON_PREFIX), outcome
    assert await scene.git_ops.get_main_sha() == main_before
    assert len(remote.calls) == 1
    assert verifier.verified == [train.tip]
    (laptop,) = [host for host in lane.snapshot()['hosts'] if host['name'] == 'laptop']
    assert (laptop['quarantined'], laptop['quarantine_class']) == (True, 'divergence')
    assert halted is True


async def test_an_unreachable_remote_moves_the_train_verify_to_local(
    remote_scene: _Scene,
) -> None:
    """A transport fault on the remote is never a derail: the remote is benched
    for reprobe and the same verify re-runs on local."""
    train = await _stacked_train(remote_scene, 2, train_id='train-6160')
    remote = FakeRemoteRunner(unreachable=True)
    verifier = FakeVerifier()
    store = _RecordingEventStore()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        remote_scene.git_ops, queue,
        verifier=verifier, remote_runners=[remote],
        event_store=store,
    )

    outcome = await merge_through_lane(lane, queue, train.request)

    assert outcome.status == 'done', outcome
    assert len(remote.calls) == 1
    assert verifier.verified == [train.tip]
    assert train.mark_member_done.await_args_list == [
        call(member, outcome.merge_sha) for member in train.request.member_task_ids
    ]
    assert [name for name, _ in store.events if name == 'train_derailed'] == []
    (laptop,) = [host for host in lane.snapshot()['hosts'] if host['name'] == 'laptop']
    assert (laptop['quarantined'], laptop['quarantine_class'], laptop['slot_state']) == (
        True, 'ru', 'free',
    )


# ─── The snapshot reports a train's verify while it runs (task 5245) ────────

_VERIFY_IN_PROGRESS_KEYS = {'task_id', 'phase', 'age_secs', 'verify_age_secs'}


def _heartbeats(store: _RecordingEventStore) -> list[dict[str, Any]]:
    return [record['data'] for name, record in store.events if name == str(EventType.merge_heartbeat)]


def _heartbeat_lines(records: list[logging.LogRecord]) -> list[str]:
    messages = (record.getMessage() for record in records)
    return [message for message in messages if message.startswith('merge queue heartbeat: ') and ' in pipeline' in message]


async def test_a_train_verifying_on_local_is_verify_in_progress_and_occupies_local(
    scene: _Scene,
) -> None:
    train = await _stacked_train(scene, 2)
    entered = asyncio.Event()
    release = asyncio.Event()
    verifier = FakeVerifier(scripts={train.tip: hangs_until(release, entered=entered)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(entered.wait(), label='train verify under way')
        snap = lane.snapshot()
        while_verifying = slot_states(lane).get('local')
        release.set()
        outcome = await run.outcome(train.request)

    verifying = snap['verify_in_progress']
    assert verifying is not None, snap['occupancy']
    assert set(verifying) == _VERIFY_IN_PROGRESS_KEYS
    assert (verifying['task_id'], verifying['phase']) == (train.tip, 'verifying')
    occupancy = snap['occupancy']
    assert occupancy['inflight_by_host'] == {'local': [train.tip]}
    assert occupancy['by_host'] == {'local': train.tip}
    assert (occupancy['hosts_busy'], occupancy['inflight_total']) == (1, 1)
    assert occupancy['verifying_by_host'] == {'local': [train.tip]}
    assert occupancy['leases'] == [{
        'host': 'local', 'task_id': train.tip, 'request_id': train.request.request_id,
        'activity': 'verifying', 'host_quarantined': False,
    }]
    assert while_verifying == 'busy'
    assert outcome.status == 'done', outcome
    after_landing = lane.snapshot()
    assert after_landing['verify_in_progress'] is None
    assert after_landing['occupancy']['inflight_total'] == 0


async def test_a_train_verifying_on_a_remote_occupies_that_remote(remote_scene: _Scene) -> None:
    train = await _stacked_train(remote_scene, 2)
    entered = asyncio.Event()
    release = asyncio.Event()
    remote = FakeRemoteRunner(release=release, entered=entered)
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        remote_scene.git_ops, queue,
        verifier=FakeVerifier(), remote_runners=[remote],
    )

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(entered.wait(), label='train verify under way on the remote')
        snap = lane.snapshot()
        while_verifying = slot_states(lane).get('laptop')
        release.set()
        outcome = await run.outcome(train.request)

    verifying = snap['verify_in_progress']
    assert verifying is not None, snap['occupancy']
    assert verifying['task_id'] == train.tip
    assert snap['occupancy']['inflight_by_host'] == {'laptop': [train.tip]}
    assert while_verifying == 'busy'
    assert outcome.status == 'done', outcome


async def test_a_train_verify_moved_off_an_unreachable_remote_is_reported_on_local(
    remote_scene: _Scene,
) -> None:
    """The fallback verify runs on local, so it is reported there and never on the benched remote."""
    train = await _stacked_train(remote_scene, 2)
    entered = asyncio.Event()
    release = asyncio.Event()
    remote = FakeRemoteRunner(unreachable=True)
    verifier = FakeVerifier(scripts={train.tip: hangs_until(release, entered=entered)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        remote_scene.git_ops, queue,
        verifier=verifier, remote_runners=[remote],
    )

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(entered.wait(), label='fallback train verify under way on local')
        snap = lane.snapshot()
        records = _in_flight(lane, train.tip)
        release.set()
        outcome = await run.outcome(train.request)

    assert len(remote.calls) == 1
    occupancy = snap['occupancy']
    assert occupancy['inflight_by_host'] == {'local': [train.tip]}
    assert [row['host'] for row in occupancy['leases']] == ['local']
    assert snap['verify_in_progress'] is not None
    assert snap['verify_in_progress']['task_id'] == train.tip
    assert [(r['host'], r['kind']) for r in records] == [('local', 'train')]
    assert outcome.status == 'done', outcome


async def test_a_train_flipping_its_members_after_its_verify_reports_no_verify(
    scene: _Scene,
) -> None:
    """Once its verify returns, a train's landing is no verify, though the item stays held until its members flip."""
    train = await _stacked_train(scene, 2)
    flipping = asyncio.Event()
    release_flip = asyncio.Event()

    async def held_flip(member_id: str, merge_sha: str) -> None:
        flipping.set()
        await release_flip.wait()

    train.mark_member_done.side_effect = held_flip
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=FakeVerifier())

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(flipping.wait(), label='train landed, flipping its members')
        snap = lane.snapshot()
        records = _in_flight(lane, train.tip)
        slot = slot_states(lane).get('local')
        release_flip.set()
        outcome = await run.outcome(train.request)

    assert snap['verify_in_progress'] is None, snap['occupancy']
    occupancy = snap['occupancy']
    assert occupancy['inflight_by_host'] == {}
    assert occupancy['inflight_total'] == 0
    assert occupancy['verifying_by_host'] == {}
    assert slot == 'free'
    assert [(r['host'], r['kind']) for r in records] == [(None, 'train')]
    assert outcome.status == 'done', outcome


def _parked_behind(records: list[logging.LogRecord], pred_task_id: str) -> bool:
    return any(
        f'parking behind unadvanced predecessor {pred_task_id} ' in record.getMessage()
        for record in records
    )


async def test_a_train_parked_behind_its_predecessor_occupies_no_host(
    scene: _Scene, caplog: pytest.LogCaptureFixture,
) -> None:
    """Until its own verify starts, a train parked behind an unadvanced
    predecessor names no host: only the predecessor occupies one."""
    pred = await _single(scene, 'pred')
    train = await _stacked_train(scene, 2)
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    # The production clock: the park polls against a ~2 h deadline, which a
    # fake clock's free sleeps would exhaust at once.
    lane = MergeLane(scene.git_ops, queue, verifier=verifier)

    with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
        async with running_lane(lane) as run:
            await queue.put(pred)
            await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
            await queue.put(train.request)
            await wait_responsive(
                _until(lambda: _parked_behind(caplog.records, 'pred')),
                label='train parked behind its predecessor',
            )
            state = lane_state(lane, train.request.request_id)
            snap = lane.snapshot()
            records = _in_flight(lane, train.tip)
            release_pred.set()
            pred_outcome = await run.outcome(pred)
            train_outcome = await run.outcome(train.request)

    assert state == 'merging'

    assert snap['occupancy']['inflight_by_host'] == {'local': ['pred']}
    assert snap['occupancy']['inflight_total'] == 1
    assert snap['verify_in_progress'] is not None
    assert snap['verify_in_progress']['task_id'] == 'pred'
    assert [(r['host'], r['kind']) for r in records] == [(None, 'train')]
    assert pred_outcome.status == 'done', pred_outcome
    assert train_outcome.status == 'done', train_outcome


async def test_a_train_verifying_unleased_behind_a_held_predecessor_is_listed_after_it(
    scene: _Scene,
) -> None:
    """On the fake clock the train's park runs out at once and it verifies
    unleased on local, beside the predecessor that holds local's slot."""
    pred = await _single(scene, 'pred')
    train = await _stacked_train(scene, 2)
    release_pred = asyncio.Event()
    release_train = asyncio.Event()
    train_entered = asyncio.Event()
    verifier = FakeVerifier(scripts={
        'pred': hangs_until(release_pred),
        train.tip: hangs_until(release_train, entered=train_entered),
    })
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)

    async with running_lane(lane) as run:
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train.request)
        await wait_responsive(train_entered.wait(), label='train verifying unleased on local')
        snap = lane.snapshot()
        release_train.set()
        release_pred.set()
        pred_outcome = await run.outcome(pred)
        train_outcome = await run.outcome(train.request)

    assert snap['verify_in_progress'] is not None
    assert snap['verify_in_progress']['task_id'] == 'pred'
    occupancy = snap['occupancy']
    assert occupancy['inflight_by_host'] == {'local': ['pred', train.tip]}
    assert (occupancy['inflight_total'], occupancy['hosts_busy']) == (2, 1)
    assert pred_outcome.status == 'done', pred_outcome
    assert train_outcome.status == 'done', train_outcome


async def test_a_dispatched_single_still_reports_as_before(scene: _Scene) -> None:
    """The ordinary in-flight path, which always reported its verify (task 4374's shape)."""
    solo = await _single(scene, 'solo')
    entered = asyncio.Event()
    release = asyncio.Event()
    verifier = FakeVerifier(scripts={'solo': hangs_until(release, entered=entered)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)

    async with running_lane(lane) as run:
        await queue.put(solo)
        await wait_responsive(entered.wait(), label='single verify under way')
        snap = lane.snapshot()
        release.set()
        outcome = await run.outcome(solo)

    verifying = snap['verify_in_progress']
    assert verifying is not None
    assert set(verifying) == _VERIFY_IN_PROGRESS_KEYS
    assert (verifying['task_id'], verifying['phase']) == ('solo', 'verifying')
    occupancy = snap['occupancy']
    assert occupancy['inflight_by_host'] == {'local': ['solo']}
    assert occupancy['inflight_total'] == 1
    assert [(row['activity'], row['request_id']) for row in occupancy['leases']] == [
        ('verifying', solo.request_id),
    ]
    assert outcome.status == 'done', outcome


async def test_the_heartbeat_names_a_train_verifying_on_local(
    scene: _Scene, caplog: pytest.LogCaptureFixture,
) -> None:
    train = await _stacked_train(scene, 2)
    entered = asyncio.Event()
    release = asyncio.Event()
    verifier = FakeVerifier(scripts={train.tip: hangs_until(release, entered=entered)})
    store = _RecordingEventStore()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier, event_store=store)

    with caplog.at_level(logging.INFO, logger='orchestrator.merge_lane'):
        async with running_lane(lane) as run:
            await queue.put(train.request)
            await wait_responsive(entered.wait(), label='train verify under way')
            before = len(_heartbeats(store))
            await wait_responsive(
                _until(lambda: len(_heartbeats(store)) > before),
                label='a heartbeat built mid train verify',
            )
            beat = _heartbeats(store)[-1]
            line = _heartbeat_lines(caplog.records)[-1]
            release.set()
            outcome = await run.outcome(train.request)

    verifying = beat['verify_in_progress']
    assert verifying is not None, beat['occupancy']
    assert verifying['task_id'] == train.tip
    assert beat['occupancy']['inflight_total'] == 1
    assert f' | verifying 1/1 hosts: local={train.tip}' in line
    assert outcome.status == 'done', outcome


# ─── Under local_last_resort a train waits for a remote, not the workstation ─


@pytest.fixture
def last_resort_scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo', _SEED)
    config = lane_scene_config(
        repo, _GIT, verify_host_policy='local_last_resort',
        verify_host_local_last_resort_after_secs=600.0, verify_cross_check_remote_green=False,
    )
    return _Scene(repo=repo, git_ops=GitOps(_GIT, repo), config=config)


async def _waits_for_a_host(clock: FakeClock) -> None:
    """Return once the train has polled for a host three times, every other lane wait being of another length."""
    await wait_responsive(
        _until(lambda: clock.sleeps.count(INLINE_HOST_POLL_SECS) >= 3), label='the train polls for a host',
    )


@dataclasses.dataclass(frozen=True)
class _HostWait:
    """A train that has merged and polls for a host, its lane's only remote held by the test."""

    lane: MergeLane
    run: LaneRun
    train: _Train
    remote: FakeRemoteRunner
    verifier: FakeVerifier
    allocator: HostAllocator
    held: HostLease
    main_before: str

    @property
    def state(self) -> str | None:
        return lane_state(self.lane, self.train.request.request_id)

    @property
    def verifies(self) -> tuple[list[Any], list[str | None]]:
        """What ran on the remote, and what ran on local."""
        return list(self.remote.calls), list(self.verifier.verified)

    async def free_the_remote(self) -> None:
        await self.allocator.release(self.held)


@contextlib.asynccontextmanager
async def _train_waiting_for_the_remote(
    scene: _Scene, *, event_store: Any = None,
) -> AsyncIterator[_HostWait]:
    train = await _stacked_train(scene, 2)
    remote = FakeRemoteRunner()
    verifier = FakeVerifier()
    clock = healthy_verify_clock()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue, verifier=verifier, clock=clock, remote_runners=[remote],
        event_store=event_store,
    )
    allocator = lane.ensure_host_allocator(scene.config)
    held = allocator.acquire_remote()
    assert held is not None
    main_before = await scene.git_ops.get_main_sha()

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await _waits_for_a_host(clock)
        yield _HostWait(lane, run, train, remote, verifier, allocator, held, main_before)


async def test_under_local_last_resort_a_train_waits_for_the_busy_remote(
    last_resort_scene: _Scene,
) -> None:
    async with _train_waiting_for_the_remote(last_resort_scene) as wait:
        while_waiting = (slot_states(wait.lane), wait.verifies)
        await wait.free_the_remote()
        outcome = await wait.run.outcome(wait.train.request)

    assert while_waiting == ({'local': 'free', 'laptop': 'busy'}, ([], []))
    assert outcome.status == 'done', outcome
    assert len(wait.remote.calls) == 1
    assert wait.verifier.verified == []


async def test_a_train_cancelled_while_it_waits_for_a_host_is_dropped(
    last_resort_scene: _Scene,
) -> None:
    events = _RecordingEventStore()

    async with _train_waiting_for_the_remote(last_resort_scene, event_store=events) as wait:
        wait.train.request.result.cancel()
        await wait_responsive(_until(lambda: wait.state is None), label='the train is dropped')
        slots_after_the_drop = slot_states(wait.lane)
        await wait.free_the_remote()

    assert slots_after_the_drop == {'local': 'free', 'laptop': 'busy'}, 'only the test holds a slot'
    assert wait.verifies == ([], [])
    assert str(EventType.merge_verify_cancelled) not in [name for name, _ in events.events]
    assert await last_resort_scene.git_ops.get_main_sha() == wait.main_before
    wait.train.mark_member_done.assert_not_awaited()


async def test_past_the_grace_a_train_verifies_on_a_leased_local_slot(
    last_resort_scene: _Scene,
) -> None:
    train = await _stacked_train(last_resort_scene, 2)
    entered, release = asyncio.Event(), asyncio.Event()
    remote = FakeRemoteRunner(unreachable=True)
    verifier = FakeVerifier(scripts={train.tip: hangs_until(release, entered=entered)})
    clock = healthy_verify_clock()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        last_resort_scene.git_ops, queue, verifier=verifier, clock=clock, remote_runners=[remote],
    )
    lane.ensure_host_allocator(last_resort_scene.config)
    lane.bench_unavailable_runner(remote.name, RunnerUnavailable('laptop is down'))
    benched_at = clock.now()

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(entered.wait(), label='train verify under way on local')
        verifying_at = clock.now()
        while_verifying = slot_states(lane).get('local')
        release.set()
        outcome = await run.outcome(train.request)
        after_landing = slot_states(lane).get('local')

    assert verifying_at - benched_at >= 600.0
    assert while_verifying == 'busy'
    assert outcome.status == 'done', outcome
    assert after_landing == 'free'
    assert verifier.verified == [train.tip]
    assert remote.calls == []


# ─── A halt or a stop keeps a train from starting its verify ────────────────


_under_either_halt = pytest.mark.parametrize('halt', [
    pytest.param(lambda lane: lane.halt_admission('restart drain'), id='admission-halt'),
    pytest.param(lambda lane: lane.operator_halt('main broke'), id='operator-halt'),
])


def _lift_the_halts(lane: MergeLane) -> None:
    lane.resume_admission()
    lane.unhalt_all_lanes()


@pytest.mark.defect('review:15764:6da95dbfed76')
@_under_either_halt
async def test_a_halt_sends_a_train_waiting_for_a_host_back_to_the_queue(
    last_resort_scene: _Scene, halt: Callable[[MergeLane], None],
) -> None:
    async with _train_waiting_for_the_remote(last_resort_scene) as wait:
        halt(wait.lane)
        await wait.free_the_remote()
        await wait_responsive(_until(lambda: wait.state != 'merging'), label='the train stops merging')
        state = wait.state
        slots = slot_states(wait.lane)
        verifies = wait.verifies
        in_flight = _in_flight(wait.lane, wait.train.tip)
        main_under_the_halt = await last_resort_scene.git_ops.get_main_sha()

        _lift_the_halts(wait.lane)
        outcome = await wait.run.outcome(wait.train.request)

    assert state == 'queued'
    assert slots == {'local': 'free', 'laptop': 'free'}
    assert verifies == ([], [])
    assert in_flight == []
    assert main_under_the_halt == wait.main_before
    assert outcome.status == 'done', outcome
    assert len(wait.remote.calls) == 1
    assert wait.verifier.verified == []


@pytest.mark.defect('review:15764:6da95dbfed76')
async def test_a_stop_ends_a_train_waiting_for_a_host_unverified(last_resort_scene: _Scene) -> None:
    async with _train_waiting_for_the_remote(last_resort_scene) as wait:
        stopping = asyncio.create_task(wait.lane.stop())
        await asyncio.sleep(0)
        await wait.free_the_remote()
        await stopping

    assert is_merge_worker_shutdown(wait.train.request.result.result())
    assert wait.state is None, 'the train is retired'
    assert wait.verifies == ([], [])
    assert await last_resort_scene.git_ops.get_main_sha() == wait.main_before
    wait.train.mark_member_done.assert_not_awaited()


@_under_either_halt
async def test_a_halt_raised_while_a_train_merges_holds_back_its_verify(
    remote_scene: _Scene, halt: Callable[[MergeLane], None],
) -> None:
    """The remote is free, so the train would verify at once: no host wait is involved."""
    train = await _stacked_train(remote_scene, 2)
    remote = FakeRemoteRunner()
    verifier = FakeVerifier()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(remote_scene.git_ops, queue, verifier=verifier, remote_runners=[remote])
    main_before = await remote_scene.git_ops.get_main_sha()

    def halt_once(_members: list[str]) -> Any:
        train.status_check.side_effect = None
        halt(lane)
        return DEFAULT

    train.status_check.side_effect = halt_once

    async with running_lane(lane) as run:
        await queue.put(train.request)
        await wait_responsive(
            _until(lambda: (
                train.status_check.await_count > 0
                and lane_state(lane, train.request.request_id) != 'merging'
            )),
            label='the train stops merging',
        )
        state = lane_state(lane, train.request.request_id)
        verifies = (list(remote.calls), list(verifier.verified))
        main_under_the_halt = await remote_scene.git_ops.get_main_sha()

        _lift_the_halts(lane)
        outcome = await run.outcome(train.request)

    assert state == 'queued'
    assert verifies == ([], [])
    assert main_under_the_halt == main_before
    assert outcome.status == 'done', outcome


async def test_a_halt_lifted_while_a_held_back_trains_worktree_is_removed_still_requeues_it(
    last_resort_scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    git_ops = last_resort_scene.git_ops
    remove_worktree = git_ops.cleanup_merge_worktree
    at_each_removal: list[tuple[bool, int]] = []

    async with _train_waiting_for_the_remote(last_resort_scene) as wait:
        async def resume_then_remove(*args: Any, **kwargs: Any) -> Any:
            at_each_removal.append((wait.lane.is_admission_halted, len(wait.remote.calls)))
            wait.lane.resume_admission()
            return await remove_worktree(*args, **kwargs)

        monkeypatch.setattr(git_ops, 'cleanup_merge_worktree', resume_then_remove)
        wait.lane.halt_admission('restart drain')
        await wait.free_the_remote()
        outcome = await wait.run.outcome(wait.train.request)

    assert at_each_removal[0] == (True, 0), 'the halt held the train back, unverified'
    assert outcome.status == 'done', outcome
    assert len(wait.remote.calls) == 1
