"""Each verdict of a dispatched in-flight entry writes one ``merge_observation`` row.

plans/merge-pool-batches-prd.md §6.2: a live lane over a real repo, observed
through the rows a real ``EventStore`` holds, the snapshot's ``tree`` read
while an entry is in flight, the request futures and the fake verify hosts'
``calls``. A row carries an observation id, the owner's request and verified
commit, the entry's tested tree and the verdict's facts; a verify that raises
or is cancelled writes none.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import deep_scene, running, task_request
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeClock,
    FakeRemoteRunner,
    FakeVerifier,
    RecordingEscalations,
    TreeKeyedVerifier,
    VerifyScript,
    branch_merge_request,
    fails,
    healthy_verify_clock,
    lane_entry,
    lane_scene_config,
    make_lane,
    merge_through_lane,
    passes,
    pinned_batch_size,
    raises,
    running_lane,
    times_out,
)
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT, wait_responsive
from _scan_scene import observations
from shared.merge_evidence import Check, CheckKind, Evidence, NoEvidence, VerdictFacts

from orchestrator.config import GitConfig, MergeDeepConfig
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.observation import ChainBuild, read_merge_observation
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule_config import MergeTestScheduleConfig
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import INFRA_TRANSIENT_CATEGORIES
from orchestrator.verify_runner import make_flock_contention_result

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)
_DEEP = MergeDeepConfig(
    chain_cap=3, chain_build_timeout_secs=300,
    chain_reservation_timeout_secs=1e9,
)
_BATCHES = ('H', 'K', 'S', 'F1', 'F2')
_FAILING_ID = 'tests/test_solo.py::test_breaks'


def _rows(store: EventStore) -> list[dict[str, Any]]:
    return store.fetch_recent_events_by_type(EventType.merge_observation, limit=100)


def _facts(row: dict[str, Any]) -> VerdictFacts:
    return VerdictFacts.from_event_data(row['data']['facts'])


class _HeldRemote(FakeRemoteRunner):
    """A ``FakeRemoteRunner`` that sets *cancelled* when the lane cancels its verify."""

    def __init__(self, name: str, *, release: asyncio.Event, entered: asyncio.Event) -> None:
        super().__init__(name, release=release, entered=entered)
        self.cancelled = asyncio.Event()

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        try:
            return await super().run_merge_verify(merge_sha, spec)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


class _Host:
    """A remote verify host that holds each verify until released."""

    def __init__(self, name: str) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.runner = _HeldRemote(name, release=self.release, entered=self.entered)

    async def wait_entered(self, label: str) -> None:
        await wait_responsive(
            self.entered.wait(), timeout=MERGE_GATE_BARRIER_TIMEOUT, label=label,
        )


def _tree(lane: Any, request: MergeRequest) -> dict[str, Any]:
    entry = lane_entry(lane, request.request_id)
    assert entry is not None, request.task_id
    tree = entry['tree']
    assert tree is not None, request.task_id
    return tree


async def test_each_entrys_verdict_writes_one_row_with_its_tree(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    config = lane_scene_config(
        repo, _GIT, verify_host_policy='prefer_remote',
        verify_cross_check_remote_green=False, merge_deep=_DEEP,
    )
    git_ops = GitOps(_GIT, repo)
    reqs = {
        name: await branch_merge_request(git_ops, config, name, filename=f'{name}.txt')
        for name in _BATCHES
    }
    head_host, s_host, spare = _Host('head-host'), _Host('s-host'), _Host('spare')
    store = EventStore(db_path=tmp_path / 'events.db', run_id='observation')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        git_ops, queue, verifier=FakeVerifier(), clock=healthy_verify_clock(),
        speculation_depth=3, merge_evidence=pinned_batch_size(_DEEP.chain_cap),
        remote_runners=[head_host.runner, s_host.runner, spare.runner],
        event_store=store,
    )

    async with running_lane(lane):
        queue.put_nowait(reqs['H'])
        queue.put_nowait(reqs['K'])
        await head_host.wait_entered("H's tip verify under way on head-host")
        for name in ('S', 'F1', 'F2'):
            queue.put_nowait(reqs[name])
        await s_host.wait_entered("S's tip verify under way on s-host")
        h_tree = _tree(lane, reqs['H'])
        s_tree = _tree(lane, reqs['S'])
        assert _rows(store) == []

        for host in (head_host, s_host, spare):
            host.release.set()
        outcomes = {
            name: await wait_responsive(reqs[name].result, label=f'{name} outcome')
            for name in _BATCHES
        }

    assert {n: o.status for n, o in outcomes.items()} == dict.fromkeys(_BATCHES, 'done')
    assert [m['task_id'] for m in h_tree['members']] == ['H', 'K']
    assert [m['task_id'] for m in s_tree['members']] == ['H', 'K', 'S', 'F1', 'F2']
    assert [m['own'] for m in s_tree['members']] == [False, False, True, True, True]

    rows = {row['task_id']: row for row in _rows(store)}
    assert sorted(rows) == ['H', 'S']
    for name, host, tree in (('H', head_host, h_tree), ('S', s_host, s_tree)):
        data = rows[name]['data']
        assert data['request_id'] == reqs[name].request_id
        assert data['merge_commit'] == host.runner.calls[0]
        assert data['tree'] == tree
        assert data['tree']['members'][-1]['merge_commit'] == host.runner.calls[0]
        facts = _facts(rows[name])
        assert (facts.evidence, facts.host) == (Evidence.PASS, host.runner.name)
    assert rows['H']['data']['observation_id'] != rows['S']['data']['observation_id']


async def _solo(
    tmp_path: Path, verifier: FakeVerifier, *, remote_runners: tuple[Any, ...] = (),
    clock: FakeClock | None = None, escalation_queue: Any = None, **overrides: Any,
) -> tuple[MergeOutcome, list[dict[str, Any]], MergeRequest]:
    """One request through a fresh lane; its outcome, the rows written, and the request."""
    repo = seed_repo(tmp_path / 'repo')
    config = lane_scene_config(repo, _GIT, **overrides)
    git_ops = GitOps(_GIT, repo)
    req = await branch_merge_request(git_ops, config, 'solo', filename='solo.txt')
    store = EventStore(db_path=tmp_path / 'events.db', run_id='observation')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(
        git_ops, queue, verifier=verifier, clock=clock, event_store=store,
        remote_runners=list(remote_runners), escalation_queue=escalation_queue,
    )
    outcome = await merge_through_lane(lane, queue, req)
    return outcome, _rows(store), req


def _trivial_pass() -> VerifyScript:
    return VerifyScript(result=VerifyResult(
        passed=True, test_output='', lint_output='', type_output='', summary='config only',
        trivial=True,
    ))


@pytest.mark.parametrize(
    ('verifier', 'no_evidence'),
    [
        pytest.param(lambda: FakeVerifier(times_out()), NoEvidence.TIMED_OUT, id='timed_out'),
        pytest.param(
            lambda: FakeVerifier(disk_reason='Transient infrastructure failure (disk pressure): low'),
            NoEvidence.SKIPPED, id='low_disk_skip',
        ),
        pytest.param(
            lambda: FakeVerifier(fails(category=sorted(INFRA_TRANSIENT_CATEGORIES)[0], summary='infra')),
            NoEvidence.INFRA, id='transient_infra',
        ),
        pytest.param(lambda: FakeVerifier(_trivial_pass()), NoEvidence.TRIVIAL, id='trivial_pass'),
    ],
)
async def test_a_verdict_with_no_evidence_writes_one_row_saying_why(
    tmp_path: Path, verifier: Callable[[], FakeVerifier], no_evidence: NoEvidence,
) -> None:
    _, rows, req = await _solo(tmp_path, verifier())

    [row] = rows
    assert row['data']['request_id'] == req.request_id
    assert row['data']['facts']['evidence'] == 'none'
    assert row['data']['facts']['no_evidence'] == no_evidence.value
    if no_evidence is NoEvidence.SKIPPED:
        assert _facts(row) == VerdictFacts(Evidence.NONE, NoEvidence.SKIPPED, None, 0.0, 'local')


class _ContendedRemote(FakeRemoteRunner):
    """A remote verify host whose persistent merge-verify worktree lock another verify holds."""

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        self.calls.append(merge_sha)
        return make_flock_contention_result(self.name, 111, 222)


class _ContentionAlarms(RecordingEscalations):
    """Answers the contention alarm's open-L2 dedup probe: none open."""

    def get_by_task(self, task_id: str, **filters: Any) -> list[Any]:
        return []


async def test_a_lock_contended_verdict_writes_one_infra_row_beside_its_alarm(tmp_path: Path) -> None:
    alarms = _ContentionAlarms()

    outcome, rows, req = await _solo(
        tmp_path, FakeVerifier(), remote_runners=(_ContendedRemote('laptop'),),
        escalation_queue=alarms, verify_host_policy='prefer_remote',
    )

    assert outcome.status == 'blocked'
    [row] = rows
    assert row['data']['request_id'] == req.request_id
    assert row['data']['facts']['evidence'] == 'none'
    assert row['data']['facts']['no_evidence'] == NoEvidence.INFRA.value
    assert _facts(row).host == 'laptop'
    [alarm] = alarms.filed
    assert (alarm.category, alarm.level) == ('verify_worktree_contention', 2)


class _VerdictFirstClock(FakeClock):
    """A healthy verify clock whose abort poll returns only once the polled
    verify has finished: a verify that halts the queue on its way to a verdict
    has that verdict taken before any abort trigger is read, which is the
    order the observation contract asks for."""

    def __init__(self) -> None:
        super().__init__(content_mtime=1.0, content_tick=1.0)

    async def wait_for_any(
        self, aws: Collection[asyncio.Future[Any]], timeout: float,
    ) -> set[asyncio.Future[Any]]:
        self.waits.append(timeout)
        done, _ = await asyncio.wait(aws, return_when=asyncio.FIRST_COMPLETED)
        self.mono += timeout
        return done


async def test_a_local_fail_adopted_over_a_remote_green_writes_one_red_row(tmp_path: Path) -> None:
    outcome, rows, _ = await _solo(
        tmp_path,
        FakeVerifier(fails(category='test_failure', summary='red on the anchor')),
        remote_runners=(FakeRemoteRunner('laptop'),),
        clock=_VerdictFirstClock(),
        verify_host_policy='prefer_remote', verify_cross_check_remote_green=True,
    )

    assert outcome.status == 'blocked'
    [row] = rows
    assert row['data']['facts']['evidence'] == 'red'
    assert _facts(row).host == 'local'


async def test_a_scheduled_remote_verdicts_row_names_the_host_its_verify_ran_on(tmp_path: Path) -> None:
    outcome, rows, _ = await _solo(
        tmp_path, FakeVerifier(), remote_runners=(FakeRemoteRunner('laptop'),),
        verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
        merge_test_schedule=MergeTestScheduleConfig(mode=Mode.LOG),
    )

    assert outcome.status == 'done'
    store = EventStore(db_path=tmp_path / 'events.db', run_id='readback')
    [verify] = store.fetch_recent_events_by_type(EventType.merge_verify, limit=100)
    [row] = rows
    assert (_facts(row).host, verify['data']['runner']) == ('laptop', 'laptop')


async def test_a_red_row_names_its_failing_test(tmp_path: Path) -> None:
    red = VerifyScript(result=VerifyResult(
        passed=False, test_output=f'FAILED {_FAILING_ID} - assert 0\n', lint_output='',
        type_output='', summary='1 failed', category='test_failure',
    ))

    _, rows, _ = await _solo(tmp_path, FakeVerifier(red))

    [row] = rows
    facts = _facts(row)
    assert facts.evidence is Evidence.RED and facts.failing is not None
    assert facts.failing.checks == (Check(CheckKind.TEST, None, _FAILING_ID),)


async def test_a_verify_that_raises_writes_no_row(tmp_path: Path) -> None:
    outcome, rows, _ = await _solo(tmp_path, FakeVerifier(raises(RuntimeError('verify infra exploded'))))

    assert outcome.status == 'blocked'
    assert rows == []


async def test_a_verify_cancelled_by_its_sole_waiter_writes_no_row(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    config = lane_scene_config(
        repo, _GIT, verify_host_policy='prefer_remote', verify_cross_check_remote_green=False,
    )
    git_ops = GitOps(_GIT, repo)
    req = await branch_merge_request(git_ops, config, 'solo', filename='solo.txt')
    host = _Host('held')
    store = EventStore(db_path=tmp_path / 'events.db', run_id='observation')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    lane = make_lane(git_ops, queue, event_store=store, remote_runners=[host.runner])

    async with running_lane(lane):
        queue.put_nowait(req)
        await host.wait_entered('the verify under way on the held host')
        req.result.cancel()
        await wait_responsive(
            host.runner.cancelled.wait(), label="the lane cancelled the abandoned verify",
        )
        host.release.set()

    assert _rows(store) == []


class TestTheChainBuild:
    """Each row records how many requests the dispatch reserved, how many the chain build merged, and why it stopped."""

    async def test_a_build_cut_short_by_a_conflict(self, tmp_path: Path) -> None:
        """B and C both add ``shared.txt``, so the third reserved link conflicts with the second."""
        scene = deep_scene(tmp_path, chain_cap=3)
        head = await task_request(scene, 'A')
        second = await branch_merge_request(scene.git_ops, scene.config, 'B', filename='shared.txt')
        third = await branch_merge_request(scene.git_ops, scene.config, 'C', filename='shared.txt')
        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            run.put(head, second, third)
            for request in (head, second, third):
                await run.run.outcome(request)

        first = read_merge_observation(observations(scene, 'A')[0])
        assert first.tree is not None
        assert [m.request_id for m in first.tree.own_members] == [head.request_id, second.request_id]
        assert first.chain_build == ChainBuild(reserved=3, built=2, truncated_reason='conflict')

    async def test_a_single_reserves_and_builds_one(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, chain_cap=3)
        solo = await task_request(scene, 'A')
        async with running(scene, TreeKeyedVerifier(lambda files: passes().result)) as run:
            run.put(solo)
            assert (await run.run.outcome(solo)).status == 'done'

        (row,) = observations(scene, 'A')
        assert read_merge_observation(row).chain_build == ChainBuild(reserved=1, built=1, truncated_reason=None)
