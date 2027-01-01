"""The merge lane's half of the restart drain (task 5371).

A drained restart halts merge ADMISSION -- nothing new is merged or verified --
while everything already in flight runs to its verdict, and reports what is
in flight so the restart can wait for exactly that.  Driven through the lane's
public surface (``halt_admission``/``resume_admission``/``snapshot``) over a
real git repo, with the verify scripted by ``FakeVerifier``.  The file also
pins what the lane's ``stop()`` leaves of a train it has not started, and when
a train parked behind its predecessor starts.
"""

from __future__ import annotations

import asyncio
import dataclasses
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merge_lane_fakes import (
    FakeVerifier,
    hangs_until,
    healthy_verify_clock,
    lane_scene_config,
    make_lane,
    running_lane,
)
from _orch_helpers import (
    MERGE_GATE_BARRIER_TIMEOUT,
    MERGE_RESULT_TIMEOUT,
    git_env_with_ceiling,
    wait_responsive,
)
from _stacked_repo import stack_branches
from df_pytest_isolation import git_redirect_env
from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, MergeDeepConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import (
    GroupMergeRequest,
    MergeLane,
    MergeRequest,
    is_merge_worker_shutdown,
)
from orchestrator.merge_lane.halt import AdmissionHalt
from orchestrator.verify import merge_verify_command_budget_secs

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


async def _branch(scene: _Scene, name: str) -> Path:
    worktree = (await scene.git_ops.create_worktree(name)).path
    (worktree / f'{name}.txt').write_text(f'{name}\n')
    await scene.git_ops.commit(worktree, f'{name}: own work')
    return worktree


async def _request(scene: _Scene, name: str, *, lane: str = 'normal') -> MergeRequest:
    return MergeRequest(
        task_id=name,
        branch=QueuedBranch.parse(name, _GIT.branch_prefix),
        worktree=await _branch(scene, name),
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
        lane='high' if lane == 'high' else 'normal',
        awaited_by_workflow=True,
    )


async def _until(predicate: Callable[[], bool]) -> None:
    while not predicate():
        await asyncio.sleep(0)


def _drain_view(lane: MergeLane) -> dict[str, Any]:
    return lane.snapshot()['restart_drain']


def _assert_one_in_flight(
    records: list[dict[str, Any]], *, task_id: str, host: str, kind: str,
    budget: float, not_after: float,
) -> None:
    """One record, for *task_id*, started by *not_after*, due exactly *budget* later."""
    (record,) = records
    assert (record['task_id'], record['host'], record['kind']) == (task_id, host, kind)
    assert record['started_ts'] <= not_after
    assert record['deadline_ts'] - record['started_ts'] == budget


def _state(lane: MergeLane, request: MergeRequest) -> str | None:
    for entry in lane.snapshot()['entries']:
        if entry['request_id'] == request.request_id:
            return entry['state']
    return None


async def test_a_halt_starts_nothing_new_and_lets_the_inflight_verify_land(
    scene: _Scene,
) -> None:
    release_first = asyncio.Event()
    clock = healthy_verify_clock()
    verifier = FakeVerifier(scripts={'first': hangs_until(release_first)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier, clock=clock)
    first = await _request(scene, 'first')
    second = await _request(scene, 'second')

    async with running_lane(lane) as run:
        await queue.put(first)
        await wait_responsive(verifier.await_entry(1), label='first verify under way')

        lane.halt_admission('restart drain test')
        await queue.put(second)
        await wait_responsive(
            _until(lambda: second.request_id in lane.unfrozen_suffix()),
            label='second request buffered behind the admission halt',
        )
        view = _drain_view(lane)
        assert view['admission_halted'] is True
        assert view['admission_halt_reason'] == 'restart drain test'
        _assert_one_in_flight(
            view['verifies_in_flight'], task_id='first', host='local', kind='verify',
            budget=merge_verify_command_budget_secs(scene.config, []), not_after=clock.time,
        )
        assert lane.snapshot()['is_wip_halted'] is False

        release_first.set()
        first_outcome = await run.outcome(first)
        assert first_outcome.status == 'done', first_outcome
        await _until(lambda: _drain_view(lane)['verifies_in_flight'] == [])
        for _ in range(50):
            await asyncio.sleep(0)
        assert verifier.verified == ['first']
        assert _state(lane, second) == 'queued'

        lane.resume_admission()
        second_outcome = await run.outcome(second)

    assert second_outcome.status == 'done', second_outcome
    assert verifier.verified == ['first', 'second']
    assert _drain_view(lane)['admission_halted'] is False


async def test_a_merged_item_reaching_dispatch_under_a_halt_is_requeued_unverified(
    scene: _Scene,
) -> None:
    """A speculative merge built before the halt waits for the one host; at
    dispatch it goes back to the queue instead of starting its verify."""
    release_first = asyncio.Event()
    verifier = FakeVerifier(scripts={'first': hangs_until(release_first)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue, verifier=verifier, speculation_depth=2,
    )
    first = await _request(scene, 'first')
    second = await _request(scene, 'second')

    async with running_lane(lane) as run:
        await queue.put(first)
        await wait_responsive(verifier.await_entry(1), label='first verify under way')
        await queue.put(second)
        await wait_responsive(
            _until(lambda: _state(lane, second) in {'awaiting_verify', 'awaiting_host'}),
            label='second merged speculatively, waiting for the host',
        )

        lane.halt_admission('restart drain test')
        release_first.set()
        assert (await run.outcome(first)).status == 'done'
        await wait_responsive(
            _until(lambda: _state(lane, second) == 'queued'),
            label='second requeued at dispatch',
        )
        assert verifier.verified == ['first']

        lane.resume_admission()
        second_outcome = await run.outcome(second)

    assert second_outcome.status == 'done', second_outcome
    assert verifier.verified == ['first', 'second']


async def test_halt_and_resume_are_idempotent_and_leave_lane_halts_alone(
    scene: _Scene,
) -> None:
    lane = make_lane(scene.git_ops)

    lane.resume_admission()
    lane.halt_admission('first reason')
    lane.halt_admission('second reason')
    assert lane.is_admission_halted is True
    assert lane.snapshot()['restart_drain']['admission_halt_reason'] == 'second reason'
    assert lane.is_wip_halted is False
    assert lane.halt_owner_esc_id is None

    lane.resume_admission()
    lane.resume_admission()
    assert lane.snapshot()['restart_drain'] == {
        'admission_halted': False, 'admission_halt_reason': None, 'verifies_in_flight': [],
    }


async def test_the_admission_halt_names_its_holder_and_keeps_its_start_across_re_halts(
    scene: _Scene,
) -> None:
    """The halt says who holds it, why, and since when admission stopped (task 6451).

    A re-halt while halted takes the latest reason and holder but keeps the
    start, so a heartbeat re-asserting the drain does not hide how long the
    queue has admitted nothing. A fresh halt after a resume restamps.
    """
    clock = healthy_verify_clock()
    lane = make_lane(scene.git_ops, clock=clock)
    assert lane.admission_halt is None

    t0 = clock.time
    lane.halt_admission('first reason', holder='sweep A')
    clock.time += 30
    lane.halt_admission('second reason', holder='sweep B')

    halt = lane.admission_halt
    assert halt == AdmissionHalt(reason='second reason', holder='sweep B', since_ts=t0)
    assert halt is not None
    assert halt.to_wire() == {'reason': 'second reason', 'holder': 'sweep B', 'since_ts': t0}
    assert lane.snapshot()['restart_drain']['admission_halt_reason'] == 'second reason'

    lane.resume_admission()
    assert lane.admission_halt is None

    clock.time += 60
    lane.halt_admission('third')
    assert lane.admission_halt == AdmissionHalt(
        reason='third', holder=None, since_ts=clock.time,
    )


async def test_holds_new_merges_while_either_halt_holds(scene: _Scene) -> None:
    """``holds_new_merges`` answers "is the queue halted" for both halts (task 6451)."""
    lane = make_lane(scene.git_ops)
    assert lane.holds_new_merges is False

    lane.halt_admission('drain', holder='sweep')
    assert (lane.holds_new_merges, lane.is_wip_halted) == (True, False)

    lane.halt_for_wip('wip conflict')
    lane.resume_admission()
    assert (lane.holds_new_merges, lane.is_admission_halted) == (True, False)

    lane.unhalt_wip()
    assert lane.holds_new_merges is False


# ─── A train verifies inline in the merger, with no in-flight entry ─────────

_MEMBERS = ('tr-a', 'tr-b')


async def _stacked_train(scene: _Scene) -> GroupMergeRequest:
    worktrees = [await _branch(scene, member) for member in _MEMBERS]
    await stack_branches(scene.git_ops, *_MEMBERS)
    tip = QueuedBranch.parse(_MEMBERS[-1], _GIT.branch_prefix)
    return GroupMergeRequest(
        task_id=_MEMBERS[-1],
        branch=tip,
        worktree=worktrees[-1],
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
        train_id='train-5371',
        member_task_ids=list(_MEMBERS),
        tip_branch=tip,
        tip_task_id=_MEMBERS[-1],
        status_check=AsyncMock(return_value=dict.fromkeys(_MEMBERS, 'merge-deferred')),
        mark_member_done=AsyncMock(),
    )


async def test_a_train_verifying_in_the_merger_is_in_flight(scene: _Scene) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    clock = healthy_verify_clock()
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        scene.git_ops, queue,
        verifier=FakeVerifier(scripts={_MEMBERS[-1]: hangs_until(release, entered=entered)}),
        clock=clock,
    )
    train = await _stacked_train(scene)

    async with running_lane(lane) as run:
        await queue.put(train)
        await wait_responsive(entered.wait(), label='train verify under way')

        lane.halt_admission('restart drain test')
        in_flight = _drain_view(lane)['verifies_in_flight']
        captured_at = clock.time
        occupancy = lane.snapshot()['occupancy']

        release.set()
        outcome = await run.outcome(train)

    _assert_one_in_flight(
        in_flight, task_id=_MEMBERS[-1], host='local', kind='train',
        budget=merge_verify_command_budget_secs(scene.config, []), not_after=captured_at,
    )
    assert occupancy['inflight_by_host'] == {'local': [_MEMBERS[-1]]}
    assert outcome.status == 'done', outcome
    assert _drain_view(lane)['verifies_in_flight'] == []


async def test_the_budget_is_the_longest_merge_command_timeout(tmp_path: Path) -> None:
    config = lane_scene_config(
        tmp_path, _GIT,
        verify_command_timeout_secs=7200.0,
        merge_verify_cold_command_timeout_secs=10800.0,
    )
    assert merge_verify_command_budget_secs(config, []) == 10800.0
    warm_heavy = lane_scene_config(
        tmp_path, _GIT,
        verify_command_timeout_secs=9000.0,
        merge_verify_cold_command_timeout_secs=3600.0,
    )
    assert merge_verify_command_budget_secs(warm_heavy, []) == 9000.0



async def test_a_train_parked_behind_its_predecessor_does_not_start_its_verify_under_a_halt(
    scene: _Scene,
) -> None:
    """R1: the train's own verify is a verify start the merger makes past the
    pick-time gate; a halt while it is parked sends it back to the queue."""
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    # The production clock: the park polls every 50 ms against a ~2 h
    # deadline, which a fake clock's free sleeps would exhaust at once.
    lane = MergeLane(scene.git_ops, queue, verifier=verifier)
    pred = await _request(scene, 'pred')
    train = await _stacked_train(scene)

    async with running_lane(lane) as run:
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train)
        await wait_responsive(
            _until(lambda: _state(lane, train) == 'merging'),
            label='train dequeued and parked behind its predecessor',
        )

        lane.halt_admission('restart drain test')
        await wait_responsive(
            _until(lambda: _state(lane, train) == 'queued'),
            label='train requeued instead of verifying',
        )
        assert verifier.verified.count(_MEMBERS[-1]) == 0
        in_flight = _drain_view(lane)['verifies_in_flight']
        assert [(v['task_id'], v['kind']) for v in in_flight] == [('pred', 'verify')]

        release_pred.set()
        assert (await run.outcome(pred)).status == 'done'
        assert verifier.verified.count(_MEMBERS[-1]) == 0

        lane.resume_admission()
        outcome = await run.outcome(train)

    assert outcome.status == 'done', outcome
    assert verifier.verified.count(_MEMBERS[-1]) == 1


async def test_an_operator_halt_sends_a_parked_train_back_before_it_merges(scene: _Scene) -> None:
    """The operator-halt twin of R1. That halt requeues the predecessor, which
    ends the train's park, so the gate after the park must hold the train."""
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    # The production clock, as for R1: the train parks behind its predecessor.
    lane = MergeLane(scene.git_ops, queue, verifier=verifier)
    pred = await _request(scene, 'pred')
    train = await _stacked_train(scene)

    async with running_lane(lane) as run:
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train)
        await wait_responsive(
            _until(lambda: _state(lane, train) == 'merging'),
            label='train dequeued and parked behind its predecessor',
        )

        lane.operator_halt('main broke')
        await wait_responsive(
            _until(lambda: _state(lane, train) != 'merging'),
            label='train no longer merging',
        )
        assert _state(lane, train) == 'queued'
        train.status_check.assert_not_awaited()
        assert verifier.verified.count(_MEMBERS[-1]) == 0

        release_pred.set()
        lane.unhalt_all_lanes()
        pred_outcome = await run.outcome(pred)
        train_outcome = await run.outcome(train)

    assert pred_outcome.status == 'done', pred_outcome
    assert train_outcome.status == 'done', train_outcome


async def test_a_stop_starts_no_train_parked_behind_its_predecessor(scene: _Scene) -> None:
    """The stop() twin of R1: a train parked behind its predecessor when the
    lane stops is resolved with the shutdown outcome, never merged."""
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    # The production clock, as for R1: the train parks behind its predecessor.
    lane = MergeLane(scene.git_ops, queue, verifier=verifier)
    pred = await _request(scene, 'pred')
    train = await _stacked_train(scene)

    async with running_lane(lane):
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train)
        await wait_responsive(
            _until(lambda: _state(lane, train) == 'merging'),
            label='train dequeued and parked behind its predecessor',
        )
        main_at_stop = _git(scene.repo, 'rev-parse', 'main')

    assert is_merge_worker_shutdown(train.result.result())
    assert verifier.verified.count(_MEMBERS[-1]) == 0
    assert _git(scene.repo, 'rev-parse', 'main') == main_at_stop
    train.mark_member_done.assert_not_awaited()


def _git(cwd: Path, *args: str) -> str:
    env = git_env_with_ceiling(cwd)
    for key in git_redirect_env(env):
        del env[key]
    return subprocess.run(
        ['git', *args], cwd=cwd, env=env, check=True, capture_output=True, text=True,
    ).stdout.strip()


async def test_a_gate_reverify_deadline_runs_from_the_reverify_start(tmp_path: Path) -> None:
    """R2: a main that moves under a head's verify costs a gate re-verify, a
    whole new verify dispatched as the rebased head (task 8525); its deadline
    is measured from ITS start, not the first verify's dispatch."""
    repo = seed_repo(tmp_path / 'repo', _SEED)
    scene = _Scene(
        repo=repo, git_ops=GitOps(_GIT, repo),
        config=lane_scene_config(repo, _GIT, merge_verify_breadth='full'),
    )
    release_first = asyncio.Event()
    release_gate = asyncio.Event()
    clock = healthy_verify_clock()
    verifier = FakeVerifier(sequence=[hangs_until(release_first), hangs_until(release_gate)])
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier, clock=clock)
    head = await _request(scene, 'head')
    budget = merge_verify_command_budget_secs(scene.config, [])

    async with running_lane(lane) as run:
        await queue.put(head)
        await wait_responsive(verifier.await_entry(1), label='head verify under way')
        (first,) = _drain_view(lane)['verifies_in_flight']
        (repo / 'drift.txt').write_text('moved under the verify\n')
        _git(repo, 'add', '--', 'drift.txt')
        _git(repo, 'commit', '-m', 'drift: direct commit')
        clock.time += 5_000.0

        release_first.set()
        await wait_responsive(verifier.await_entry(2), label='gate re-verify under way')
        (gate,) = _drain_view(lane)['verifies_in_flight']

        release_gate.set()
        outcome = await run.outcome(head)

    assert first['kind'] == 'verify'
    assert gate['kind'] == 'verify'
    assert gate['started_ts'] >= first['started_ts'] + 5_000.0
    assert gate['deadline_ts'] - gate['started_ts'] == budget
    assert outcome.status == 'done', outcome
    assert verifier.verified == ['head', 'head']


# ─── R6: a requeued predecessor is not waited for ───────────────────────────


async def test_a_train_does_not_park_on_a_predecessor_the_halt_sent_back_to_the_queue(
    scene: _Scene,
) -> None:
    """A halt requeues both a parked train T and the predecessor A it waited
    on, T ahead of A. Once admission resumes T must not park on A, which can
    only move after T: that would stall the merger for the whole park."""
    # Deep chains off (task 7720): under the operational yaml's chain_cap the
    # merger waits for pred's chain decision while pred waits for the one
    # host, so it could not take T into the park this scene is about.
    scene = dataclasses.replace(
        scene, config=lane_scene_config(scene.repo, _GIT, merge_deep=MergeDeepConfig(chain_cap=0)),
    )
    release_head = asyncio.Event()
    verifier = FakeVerifier(scripts={'head': hangs_until(release_head)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = MergeLane(scene.git_ops, queue, verifier=verifier, speculation_depth=2)
    train = await _stacked_train(scene)
    head = await _request(scene, 'head')
    pred = await _request(scene, 'pred')

    async with running_lane(lane) as run:
        await queue.put(head)
        await wait_responsive(
            verifier.await_entry(1),
            timeout=MERGE_GATE_BARRIER_TIMEOUT,
            label='head verify under way',
        )
        await queue.put(pred)
        await wait_responsive(
            _until(lambda: _state(lane, pred) in {'awaiting_verify', 'awaiting_host'}),
            timeout=MERGE_GATE_BARRIER_TIMEOUT,
            label='predecessor merged, waiting for the one host',
        )
        await queue.put(train)
        await wait_responsive(
            _until(lambda: _state(lane, train) == 'merging'),
            timeout=MERGE_GATE_BARRIER_TIMEOUT,
            label='train parked behind the predecessor',
        )

        lane.halt_admission('restart drain test')
        release_head.set()
        assert (await run.outcome(head)).status == 'done'
        await wait_responsive(
            _until(lambda: (_state(lane, train), _state(lane, pred)) == ('queued', 'queued')),
            timeout=MERGE_GATE_BARRIER_TIMEOUT,
            label='train and predecessor both requeued',
        )

        lane.resume_admission()
        train_outcome = await wait_responsive(
            asyncio.shield(train.result),
            timeout=MERGE_RESULT_TIMEOUT,
            label='train lands without parking on pred',
        )
        pred_outcome = await run.outcome(pred)

    assert train_outcome.status == 'done', train_outcome
    assert pred_outcome.status == 'done', pred_outcome
    assert verifier.verified.count(_MEMBERS[-1]) == 1


# ─── The park ends: its predecessor finalizes, or its deadline passes ───────


async def test_a_parked_train_starts_once_its_predecessor_lands(scene: _Scene) -> None:
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = MergeLane(scene.git_ops, queue, verifier=verifier)
    pred = await _request(scene, 'pred')
    train = await _stacked_train(scene)

    async with running_lane(lane) as run:
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train)
        await wait_responsive(
            _until(lambda: _state(lane, train) == 'merging'),
            label='train dequeued and parked behind its predecessor',
        )
        assert verifier.verified == ['pred']

        release_pred.set()
        assert (await run.outcome(pred)).status == 'done'
        outcome = await run.outcome(train)

    assert outcome.status == 'done', outcome
    assert verifier.verified == ['pred', _MEMBERS[-1]]


async def test_a_train_starts_when_its_park_outlasts_a_predecessor_that_never_finalizes(
    scene: _Scene,
) -> None:
    """A park with no deadline would stall the merger for good. The lane's fake
    clock spends the whole park at once, while the predecessor still verifies."""
    release_pred = asyncio.Event()
    verifier = FakeVerifier(scripts={'pred': hangs_until(release_pred)})
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(scene.git_ops, queue, verifier=verifier)
    pred = await _request(scene, 'pred')
    train = await _stacked_train(scene)

    async with running_lane(lane) as run:
        await queue.put(pred)
        await wait_responsive(verifier.await_entry(1), label='predecessor verify under way')
        await queue.put(train)
        await wait_responsive(verifier.await_entry(2), label='the train started its own verify')
        assert verifier.verified == ['pred', _MEMBERS[-1]]
        assert not pred.result.done()

        release_pred.set()
        assert (await run.outcome(train)).status == 'done'
        assert (await run.outcome(pred)).status == 'done'
