"""A remote verify the lane itself cancels ends as that cancellation, never as an outage of its host (task 13291).

Every lane cancel of a remote verify signals the host before it cancels the
local verify task (``worker.py::SpeculativeMergeWorker._teardown_verify_task``),
so in production the killed verify ssh exits 137 while the cancel RPC is still
awaited.  Each scene reproduces that ordering with a REAL ``RemoteRunner`` over
a scripted laptop: the laptop's cancel-verify kills the held verify, then
answers only once the scene's release condition holds.

A cancel the lane made must bench no host, re-merge nothing and void no
verdict, whatever its cause; a laptop lost with no cancel is still benched.
The laptop fails every health probe, so a bench lasts the rest of a scene and
the lane's public ``snapshot()['hosts']`` census still shows it at the end.

Each scene runs a real lane over a real tmp repo and observes request
outcomes, the recorded event rows, that census and what the laptop was sent.
"""
from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import pytest
from _gate_fixtures import gated_remote_runner
from _git_fixtures import seed_repo
from _merge_lane_fakes import (
    FakeClock,
    FakeVerifier,
    LaneRun,
    VerifyScript,
    branch_merge_request,
    delegates_to,
    fails,
    hangs_until,
    lane_scene_config,
    lane_state,
    make_lane,
    passes,
    running_lane,
    slot_states,
)
from _merge_worker_drive import HEAVY_BARRIER_TEST_TIMEOUT
from _poll_responsive import poll_responsive
from _verify_result_doubles import real_verify_result

from orchestrator.config import GitConfig, MergeDeepConfig, OrchestratorConfig, VerifyHostPolicy
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import ClockPort, MergeLane
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import result_to_json

pytestmark = pytest.mark.medium

_PASS = (0, result_to_json(real_verify_result(True)), '')
_KILLED = (137, '', 'Killed')
_LOST = (255, '', 'Connection to leo-laptop closed by remote host.')
_UNREACHABLE = (255, '', 'ssh: connect to host leo-laptop port 22: Connection refused')

FirstVerify = Literal['held', 'passes', 'lost']


class _Laptop:
    """A real ``RemoteRunner`` named 'laptop', and what its host answers each command.

    The first verify ssh is *first_verify*: 'held' until a cancel-verify kills
    it (exit 137), 'passes' at once, or 'lost' (exit 255, no cancel).  Every
    later verify passes at once.  A cancel-verify kills the held verify, then
    holds its own reply until ``answer_cancel_after()`` returns, by default once
    the killed dispatch has unwound.  Health always fails.
    """

    def __init__(self, repo: Path, *, first_verify: FirstVerify = 'held') -> None:
        self.runner = gated_remote_runner('laptop', 'leo-laptop', 'leo-laptop', repo, run=self._answer)
        self.verify_started = asyncio.Event()
        self.cancel_answered = asyncio.Event()
        self.verifies = 0
        self.cancels = 0
        self.answer_cancel_after: Callable[[], Awaitable[object]] = self._dispatch_unwound
        self._first_verify = first_verify
        self._killed = asyncio.Event()

    async def _answer(self, argv: list[str], *, cwd: Any = None) -> tuple[int, str, str]:
        if argv[0] != 'ssh':
            return (0, '', '')
        command = argv[-1]
        if 'pgrep' in command:
            return (1, '', '')
        if 'cancel-verify' in command:
            return await self._cancel()
        if 'verify-merge' in command:
            return await self._verify()
        if command == 'true':
            return _UNREACHABLE
        return (0, '', '')

    async def _verify(self) -> tuple[int, str, str]:
        self.verifies += 1
        self.verify_started.set()
        if self.verifies > 1 or self._first_verify == 'passes':
            return _PASS
        if self._first_verify == 'lost':
            return _LOST
        await self._killed.wait()
        return _KILLED

    async def _cancel(self) -> tuple[int, str, str]:
        self.cancels += 1
        self._killed.set()
        await self.answer_cancel_after()
        self.cancel_answered.set()
        return (0, '', '')

    async def _dispatch_unwound(self) -> None:
        await poll_responsive(
            lambda: not self.runner.dispatch_in_flight,
            label="the laptop's cancel-verify reply awaiting the killed dispatch's unwind",
        )


class _SceneTimedClock(FakeClock):
    """A healthy verify's clock whose ``now()`` moves only when the scene moves ``time``.

    ``FakeClock.sleep`` moves ``now()`` too, so on a started lane a verify's
    duration would be however many of the lane's periodic sleeps happened to
    start inside it: none, in a fast enough run.
    """

    def __init__(self) -> None:
        super().__init__(content_mtime=1.0, content_tick=1.0)

    async def sleep(self, secs: float) -> None:
        self.time -= secs  # FakeClock.sleep adds it back before it first suspends
        await super().sleep(secs)


@dataclass(frozen=True)
class _Scene:
    repo: Path
    git_ops: GitOps
    config: OrchestratorConfig
    laptop: _Laptop
    verifier: FakeVerifier
    store: EventStore
    queue: asyncio.Queue[Any]
    lane: MergeLane

    async def submit(self, task_id: str) -> MergeRequest:
        request = await branch_merge_request(self.git_ops, self.config, task_id, filename=f'{task_id}.txt')
        await self.queue.put(request)
        return request

    def rows(self, kind: EventType, task_id: str | None = None) -> list[dict[str, Any]]:
        return [row['data'] for row in self.store.fetch_events_by_type_all_runs(kind, task_id=task_id)]

    def landings(self) -> list[str]:
        """Task ids in the order the lane landed them (its ``merge_attempt`` done rows)."""
        return [
            row['task_id'] for row in self.store.fetch_events_by_type_all_runs(EventType.merge_attempt)
            if row['data'].get('outcome') == 'done'
        ]

    def cancel_causes(self, task_id: str) -> list[str]:
        return [row['cause'] for row in self.rows(EventType.merge_verify_cancelled, task_id)]

    def laptop_census(self) -> dict[str, Any]:
        [host] = [host for host in self.lane.snapshot()['hosts'] if host['name'] == 'laptop']
        return host

    def assert_laptop_never_benched(self) -> None:
        host = self.laptop_census()
        assert (host['quarantined'], host['streak'], host['kind']) == (False, None, None), host
        assert self.rows(EventType.verify_host_unreachable) == []
        assert self.rows(EventType.verify_host_skew) == []

    def voided_by_runner_unavailable(self) -> list[dict[str, Any]]:
        return [
            row for row in self.rows(EventType.verdict_voided)
            if (row.get('killer') or {}).get('site') == 'runner_unavailable'
        ]

    def main_and_its_first_parent(self) -> list[str]:
        out = subprocess.run(
            ['git', 'rev-parse', 'main', 'main^'],
            cwd=self.repo, capture_output=True, text=True, check=True,
        ).stdout
        return out.split()


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    return seed_repo(tmp_path / 'repo')


@pytest.fixture
def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )


def _scene(
    git_repo: Path, git_config: GitConfig, *,
    policy: VerifyHostPolicy, laptop: _Laptop, verifier: FakeVerifier | None = None,
    clock: ClockPort | None = None,
) -> _Scene:
    """A lane over *git_repo* whose only remote is *laptop*.

    Full breadth, so a green adopts what its tree contains (task 10995); deep
    chains off, so each request is its own dispatch; no cross-check, so a
    laptop green lands with no second local verify.
    """
    config = lane_scene_config(
        git_repo, git_config, verify_host_policy=policy, merge_verify_breadth='full',
        verify_cross_check_remote_green=False,
    ).model_copy(update={'merge_deep': MergeDeepConfig(chain_cap=0)})
    git_ops = GitOps(git_config, git_repo)
    store = EventStore(git_repo.parent / 'events.db', 'run-remote-cancel')
    queue: asyncio.Queue[Any] = asyncio.Queue()
    verifier = FakeVerifier() if verifier is None else verifier
    lane = make_lane(
        git_ops, queue, verifier=verifier, clock=clock, event_store=store,
        speculation_depth=3, remote_runners=[laptop.runner],
    )
    return _Scene(git_repo, git_ops, config, laptop, verifier, store, queue, lane)


async def _until_the_cancel_is_settled(s: _Scene, run: LaneRun, label: str) -> None:
    """Once the laptop has answered the cancel and its slot is given back, after
    the cancelled run's own exit and the finalize that releases its lease."""
    await run.until(
        lambda: s.laptop.cancel_answered.is_set() and slot_states(s.lane)['laptop'] == 'free',
        label=label,
    )


@pytest.mark.asyncio
@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestAnAdoptedRemoteVerify:
    """A follower's green contains the head, so it cancels the head's verify
    and the head lands on its verdict: one verify per request, nothing re-merged."""

    @pytest.mark.parametrize('head_host', ['laptop', 'local'])
    async def test_the_head_lands_on_the_followers_verdict(
        self, git_repo: Path, git_config: GitConfig, head_host: str,
    ) -> None:
        head_entered, head_release = asyncio.Event(), asyncio.Event()
        if head_host == 'laptop':
            policy: VerifyHostPolicy = 'prefer_remote'
            follower_host, laptop = 'local', _Laptop(git_repo, first_verify='held')
            verifier = FakeVerifier()
            head_started = laptop.verify_started
        else:
            policy = 'prefer_local'
            follower_host, laptop = 'laptop', _Laptop(git_repo, first_verify='passes')
            verifier = FakeVerifier(scripts={
                'rc-head': hangs_until(head_release, entered=head_entered),
            })
            head_started = head_entered
        s = _scene(git_repo, git_config, policy=policy, laptop=laptop, verifier=verifier)

        async with running_lane(s.lane) as run:
            try:
                head = await s.submit('rc-head')
                laptop.answer_cancel_after = lambda: asyncio.wait({head.result})
                await run.reaches(head_started, label='the head verifying', unresolved=[head])
                follower = await s.submit('rc-follower')
                outcomes: list[MergeOutcome] = [await run.outcome(req) for req in (head, follower)]
            finally:
                head_release.set()

        head_out, follower_out = outcomes
        assert [o.status for o in outcomes] == ['done', 'done'], outcomes
        assert s.landings() == ['rc-head', 'rc-follower']
        vouch = head_out.vouched_by
        assert vouch is not None, head_out
        assert (vouch.request_id, vouch.merge_sha, vouch.host) == (
            follower.request_id, follower_out.merge_sha, follower_host,
        )
        assert follower_out.vouched_by is None
        assert laptop.verifies == 1
        local_task = 'rc-follower' if head_host == 'laptop' else 'rc-head'
        assert [call.task_id for call in s.verifier.verify_calls] == [local_task]
        [cancelled] = s.rows(EventType.merge_verify_cancelled, 'rc-head')
        assert (cancelled['cause'], cancelled['host']) == ('tip_adopted', head_host)
        assert s.rows(EventType.verdict_voided) == []
        assert s.rows(EventType.speculative_discard) == []
        assert s.main_and_its_first_parent() == [follower_out.merge_sha, head_out.merge_sha]
        assert [row['merge_sha'] for row in s.rows(EventType.merge_verify, 'rc-follower')] == [
            follower_out.merge_sha,
        ], 'the follower landed the commit it verified, stacked on the head it adopted'
        s.assert_laptop_never_benched()

    async def test_the_cancelled_verify_is_measured_against_its_hosts_completed_ones(
        self, git_repo: Path, git_config: GitConfig,
    ) -> None:
        head_entered, head_release = asyncio.Event(), asyncio.Event()
        clock = _SceneTimedClock()

        async def takes_40s(*_args: Any, **_options: Any) -> VerifyResult:
            clock.time += 40.0
            return passes().result

        s = _scene(
            git_repo, git_config, policy='prefer_local', laptop=_Laptop(git_repo, first_verify='passes'),
            verifier=FakeVerifier(scripts={
                'rc-warm-up': delegates_to(takes_40s),
                'rc-head': hangs_until(head_release, entered=head_entered),
            }),
            clock=clock,
        )

        async with running_lane(s.lane) as run:
            try:
                warm_up_out = await run.outcome(await s.submit('rc-warm-up'))
                assert warm_up_out.status == 'done', warm_up_out
                head = await s.submit('rc-head')
                await run.reaches(head_entered, label='the head verifying on local', unresolved=[head])
                clock.time += 10.0
                follower = await s.submit('rc-follower')
                outcomes: list[MergeOutcome] = [await run.outcome(req) for req in (head, follower)]
            finally:
                head_release.set()

        assert [o.status for o in outcomes] == ['done', 'done'], outcomes
        assert [row['runner'] for row in s.rows(EventType.merge_verify, 'rc-warm-up')] == ['local']
        [cancelled] = s.rows(EventType.merge_verify_cancelled, 'rc-head')
        assert (cancelled['cause'], cancelled['host']) == ('tip_adopted', 'local')
        assert (cancelled['elapsed_ms'], cancelled['fraction']) == (10_000, 0.25)


@pytest.mark.asyncio
@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestOtherLaneCancelsOfARemoteVerify:
    """Every other route by which the lane cancels a live laptop verify: an
    outer canceller (cascade), an in-run trigger (abandon, operator halt) and
    the shutdown drain."""

    async def test_a_cascade_cancel(self, git_repo: Path, git_config: GitConfig) -> None:
        head_entered, head_release = asyncio.Event(), asyncio.Event()
        red = fails(category='test_failure', summary='head red')
        verifier = FakeVerifier(scripts={
            'rc-head': VerifyScript(result=red.result, release=head_release, entered=head_entered),
        })
        s = _scene(git_repo, git_config, policy='prefer_local', laptop=_Laptop(git_repo), verifier=verifier)

        async with running_lane(s.lane) as run:
            try:
                head = await s.submit('rc-head')
                await run.reaches(head_entered, label='the head verifying on local', unresolved=[head])
                follower = await s.submit('rc-follower')
                await run.reaches(
                    s.laptop.verify_started, label='the follower verifying on the laptop',
                    unresolved=[head, follower],
                )
                head_release.set()
                head_out = await run.outcome(head)
                follower_out = await run.outcome(follower)
            finally:
                head_release.set()

        assert (head_out.status, follower_out.status) == ('blocked', 'done'), (head_out, follower_out)
        assert s.laptop.cancels == 1
        assert s.cancel_causes('rc-follower') == ['cascade']
        assert s.voided_by_runner_unavailable() == []
        s.assert_laptop_never_benched()

    async def test_an_abandoned_request(self, git_repo: Path, git_config: GitConfig) -> None:
        s = _scene(git_repo, git_config, policy='prefer_remote', laptop=_Laptop(git_repo))

        async with running_lane(s.lane) as run:
            head = await s.submit('rc-head')
            await run.reaches(s.laptop.verify_started, label='the head verifying', unresolved=[head])
            head.result.cancel()
            await _until_the_cancel_is_settled(s, run, 'the abandoned head dropped')
            assert lane_state(s.lane, head.request_id) is None

        assert s.laptop.cancels == 1
        assert s.cancel_causes('rc-head') == ['abandoned']
        assert s.voided_by_runner_unavailable() == []
        s.assert_laptop_never_benched()

    async def test_an_operator_halt(self, git_repo: Path, git_config: GitConfig) -> None:
        s = _scene(git_repo, git_config, policy='prefer_remote', laptop=_Laptop(git_repo))

        async with running_lane(s.lane) as run:
            head = await s.submit('rc-head')
            await run.reaches(s.laptop.verify_started, label='the head verifying', unresolved=[head])
            s.lane.operator_halt('task 13291 scene')
            await _until_the_cancel_is_settled(s, run, 'the halted head requeued')
            s.lane.unhalt_all_lanes('task 13291 scene')
            head_out = await run.outcome(head)

        assert head_out.status == 'done', head_out
        assert s.laptop.cancels == 1
        assert s.cancel_causes('rc-head') == ['operator_halt']
        assert s.voided_by_runner_unavailable() == []
        s.assert_laptop_never_benched()

    async def test_a_shutdown(self, git_repo: Path, git_config: GitConfig) -> None:
        s = _scene(git_repo, git_config, policy='prefer_remote', laptop=_Laptop(git_repo))

        async with running_lane(s.lane) as run:
            head = await s.submit('rc-head')
            await run.reaches(s.laptop.verify_started, label='the head verifying', unresolved=[head])
            await s.lane.stop()

        assert s.laptop.cancels == 1
        assert s.laptop.cancel_answered.is_set(), 'the stop drain swallows a reply that was never released'
        assert s.cancel_causes('rc-head') == ['shutdown']
        assert s.voided_by_runner_unavailable() == []
        s.assert_laptop_never_benched()


@pytest.mark.asyncio
@pytest.mark.timeout(HEAVY_BARRIER_TEST_TIMEOUT)
class TestALostRemoteStillBenches:
    async def test_a_verify_lost_with_no_cancel_benches_the_laptop_and_lands_on_local(
        self, git_repo: Path, git_config: GitConfig,
    ) -> None:
        s = _scene(git_repo, git_config, policy='prefer_remote', laptop=_Laptop(git_repo, first_verify='lost'))

        async with running_lane(s.lane) as run:
            head = await s.submit('rc-head')
            head_out = await run.outcome(head)

        assert head_out.status == 'done', head_out
        host = s.laptop_census()
        assert (host['quarantined'], host['kind']) == (True, 'transport'), host
        assert (s.laptop.verifies, s.laptop.cancels) == (1, 0)
        assert [call.task_id for call in s.verifier.verify_calls] == ['rc-head']
        assert [row['runner'] for row in s.rows(EventType.merge_verify, 'rc-head')] == ['local']
