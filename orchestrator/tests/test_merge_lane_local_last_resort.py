"""``verify_host_policy: local_last_resort`` on a running merge lane (task 15764).

Live merger and verifier loops over a real tmp git repo with one remote host.
A merge verify waits for that remote while it is busy, or out of the pool for
less than the grace, although the workstation is free.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest
from _merge_deep_scene import (
    LiveLane,
    LiveLaneScene,
    _landed_task_files,
    _lane_time_passes,
    _verify_events_for,
    deep_config,
    lane_request,
    lane_requests,
    lane_until,
    live_lane_scene,
    running_live_lane,
)
from _merge_lane_fakes import (
    FakeClock,
    FakeRemoteRunner,
    FakeVerifier,
    healthy_verify_clock,
    lane_state,
    slot_states,
)
from _orch_helpers import wait_responsive

from orchestrator.config import apply_reload
from orchestrator.merge_lane import MergeLane, MergeRequest
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import RunnerUnavailable

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REMOTE = 'verify-trial'
#: A grace the lane's loops never run out. Scenes skip it a few times over on a
#: clock that must stay behind the real one: the merge-worktree reaper ages real mtimes by it.
_NEVER_RUNS_OUT = 1e8


class _LosesVerifies(FakeRemoteRunner):
    """A remote that, while *losing*, loses the link of every verify a whole ``_NEVER_RUNS_OUT`` into it.

    Once benched it answers a probe only while the request it loses waits for a
    host (:meth:`answer_probes_while_waiting`), so it never comes back in the
    middle of that request's re-merge, however slow git is.
    """

    losing = True

    def __init__(self, name: str, *, clock: FakeClock) -> None:
        super().__init__(name)
        self._clock = clock
        self._answers_probes: Callable[[], bool] = lambda: False

    def answer_probes_while_waiting(self, lane: MergeLane, request: MergeRequest) -> None:
        self._answers_probes = lambda: lane_state(lane, request.request_id) == 'awaiting_host'

    async def health(self) -> bool:
        return await super().health() and self._answers_probes()

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        if self.losing:
            self.calls.append(merge_sha)
            self._clock.time += _NEVER_RUNS_OUT
            raise RunnerUnavailable(f'{self.name}: ssh exit 255')
        return await super().run_merge_verify(merge_sha, spec)


def _last_resort_scene(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, grace_secs: float = _NEVER_RUNS_OUT,
) -> LiveLaneScene:
    return live_lane_scene(
        tmp_path, monkeypatch, merge_deep=deep_config(),
        verify_host_policy='local_last_resort', verify_host_local_last_resort_after_secs=grace_secs,
    )


@contextlib.asynccontextmanager
async def _running(
    scene: LiveLaneScene, remote: FakeRemoteRunner, verifier: FakeVerifier, *, clock: FakeClock | None = None,
) -> AsyncIterator[LiveLane]:
    async with running_live_lane(
        scene, verifier=verifier, remotes=[remote], speculation_depth=3, clock=clock,
    ) as run:
        run.lane.verify_dispatch.VERIFY_ABANDON_POLL_SECS = 0.02
        yield run


def _verifies(scene: LiveLaneScene, request: MergeRequest) -> list[dict[str, Any]]:
    return [event['data'] for event in _verify_events_for(scene, {request.task_id})]


async def _waits_out_an_outage(run: LiveLane, request: MergeRequest) -> None:
    """Submit *request* with the one remote unreachable, and let an hour of lane time pass over its wait."""
    run.put(request)
    await lane_until(
        lambda: lane_state(run.lane, request.request_id) == 'awaiting_host', label='the request waits for a host',
    )
    await _lane_time_passes(run, 3600.0)
    assert lane_state(run.lane, request.request_id) == 'awaiting_host'
    assert slot_states(run.lane)['local'] == 'free'


async def test_requests_that_wait_for_the_busy_remote_ride_it_as_one_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _last_resort_scene(tmp_path, monkeypatch)
    release, entered = asyncio.Event(), asyncio.Event()
    verifier = FakeVerifier()
    reqs = await lane_requests(scene, 'A', 'B', 'C')
    async with _running(scene, FakeRemoteRunner(_REMOTE, release=release, entered=entered), verifier) as run:
        run.put(reqs['A'])
        await wait_responsive(entered.wait(), label="A's verify under way on the remote")
        run.put(reqs['B'], reqs['C'])
        await lane_until(
            lambda: lane_state(run.lane, reqs['B'].request_id) == 'awaiting_verify', label='B waits for its verify',
        )
        await _lane_time_passes(run, 3600.0)
        assert slot_states(run.lane) == {'local': 'free', _REMOTE: 'busy'}

        release.set()
        outcomes = [await run.lane_run.outcome(reqs[name]) for name in ('A', 'B', 'C')]

    assert [outcome.status for outcome in outcomes] == ['done'] * 3, outcomes
    assert await _landed_task_files(scene) == ['A', 'B', 'C']
    [b_verify] = _verifies(scene, reqs['B'])
    assert b_verify['chain_task_ids'] == ['B', 'C']
    assert b_verify['runner'] == _REMOTE
    assert verifier.verified == []


async def test_past_the_grace_the_workstation_takes_the_verify(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _last_resort_scene(tmp_path, monkeypatch, grace_secs=600.0)
    verifier = FakeVerifier()
    request = await lane_request(scene, 'A')
    async with _running(scene, FakeRemoteRunner(_REMOTE, unreachable=True), verifier) as run:
        submitted_at = run.clock.now()
        run.put(request)
        outcome = await run.lane_run.outcome(request)
        landed_at = run.clock.now()

    assert outcome.status == 'done', outcome
    assert landed_at - submitted_at >= 600.0
    assert verifier.verified == ['A']
    on_local = [row for row in _verifies(scene, request) if row['runner'] == 'local']
    assert [row['runner_reason'] for row in on_local] == ['local_last_resort']


@pytest.mark.defect('review:15764:abf3479d5366')
async def test_a_remote_that_probes_healthy_but_loses_every_verify_yields_to_the_workstation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene, clock = _last_resort_scene(tmp_path, monkeypatch), healthy_verify_clock()
    remote, verifier = _LosesVerifies(_REMOTE, clock=clock), FakeVerifier()
    reqs = await lane_requests(scene, 'A', 'B')
    async with _running(scene, remote, verifier, clock=clock) as run:
        remote.answer_probes_while_waiting(run.lane, reqs['A'])
        run.put(reqs['A'], reqs['B'])
        outcomes = [await run.lane_run.outcome(reqs[name]) for name in ('A', 'B')]

    assert [outcome.status for outcome in outcomes] == ['done'] * 2, outcomes
    assert len(remote.calls) > 1, 'the remote was re-admitted and tried again within the grace'
    assert _verifies(scene, reqs['A'])[-1]['runner_reason'] == 'local_last_resort'


async def test_a_verdict_on_the_remote_gives_its_next_outage_a_whole_grace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene, clock = _last_resort_scene(tmp_path, monkeypatch), healthy_verify_clock()
    remote, verifier = _LosesVerifies(_REMOTE, clock=clock), FakeVerifier()
    reqs = await lane_requests(scene, 'A', 'B')
    async with _running(scene, remote, verifier, clock=clock) as run:
        remote.answer_probes_while_waiting(run.lane, reqs['A'])
        run.put(reqs['A'])
        await lane_until(lambda: bool(remote.calls), label="the remote lost A's verify")
        remote.losing = False
        assert (await run.lane_run.outcome(reqs['A'])).status == 'done'
        assert _verifies(scene, reqs['A'])[-1]['runner'] == _REMOTE
        clock.time += _NEVER_RUNS_OUT

        remote.unreachable = True
        await _waits_out_an_outage(run, reqs['B'])
        clock.time += _NEVER_RUNS_OUT
        assert (await run.lane_run.outcome(reqs['B'])).status == 'done'

    assert verifier.verified == ['B']


async def test_within_the_grace_the_verify_waits_for_the_remote_to_come_back(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _last_resort_scene(tmp_path, monkeypatch)
    remote = FakeRemoteRunner(_REMOTE, unreachable=True)
    verifier = FakeVerifier()
    request = await lane_request(scene, 'A')
    async with _running(scene, remote, verifier) as run:
        await _waits_out_an_outage(run, request)
        remote.unreachable = False
        outcome = await run.lane_run.outcome(request)

    assert outcome.status == 'done', outcome
    assert verifier.verified == []
    assert _verifies(scene, request)[-1]['runner'] == _REMOTE


async def test_a_reload_to_prefer_remote_releases_a_waiting_request_to_the_workstation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _last_resort_scene(tmp_path, monkeypatch)
    verifier = FakeVerifier()
    request = await lane_request(scene, 'A')
    async with _running(scene, FakeRemoteRunner(_REMOTE, unreachable=True), verifier) as run:
        await _waits_out_an_outage(run, request)
        report = apply_reload(
            scene.config, scene.config.model_copy(update={'verify_host_policy': 'prefer_remote'}),
        )
        assert set(report['applied']) == {'verify_host_policy'}
        outcome = await run.lane_run.outcome(request)

    assert outcome.status == 'done', outcome
    assert verifier.verified == ['A']
    assert _verifies(scene, request)[-1]['runner_reason'] == 'remote_quarantined'
