"""``verify_host_policy: local_last_resort`` on a running merge lane (task 15764).

Live merger and verifier loops over a real tmp git repo with one remote host.
A merge verify waits for that remote while it is busy, or out of the pool for
less than the grace, although the workstation is free.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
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
from orchestrator.merge_lane import MergeRequest
from orchestrator.verify import VerifyResult
from orchestrator.verify_runner import RunnerUnavailable

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REMOTE = 'verify-trial'
_NEVER_RUNS_OUT = 1e12


class _LosesVerifies(FakeRemoteRunner):
    """A remote that answers every probe and loses the link of every verify while *losing*."""

    losing = True

    async def run_merge_verify(self, merge_sha: str, spec: Any) -> VerifyResult:
        if self.losing:
            self.calls.append(merge_sha)
            raise RunnerUnavailable(f'{self.name}: ssh exit 255')
        return await super().run_merge_verify(merge_sha, spec)


def _clock_slower_than_a_remerge() -> FakeClock:
    """A lane clock on which a benched host is still out when its lost request has been re-merged.

    Each lane sleep really waits a second, so a re-merge's git work fits
    inside one reprobe interval, as it does in production.
    """
    clock = healthy_verify_clock()
    clock.sleep_cap = 1.0
    return clock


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
    scene = _last_resort_scene(tmp_path, monkeypatch, grace_secs=600.0)
    remote, verifier = _LosesVerifies(_REMOTE), FakeVerifier()
    reqs = await lane_requests(scene, 'A', 'B')
    async with _running(scene, remote, verifier, clock=_clock_slower_than_a_remerge()) as run:
        submitted_at = run.clock.now()
        run.put(reqs['A'], reqs['B'])
        outcomes = [await run.lane_run.outcome(reqs[name]) for name in ('A', 'B')]
        landed_at = run.clock.now()

    assert [outcome.status for outcome in outcomes] == ['done'] * 2, outcomes
    assert landed_at - submitted_at >= 600.0
    assert len(remote.calls) > 1, 'the remote was re-admitted and tried again within the grace'
    assert _verifies(scene, reqs['A'])[-1]['runner_reason'] == 'local_last_resort'


async def test_a_verdict_on_the_remote_gives_its_next_outage_a_whole_grace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _last_resort_scene(tmp_path, monkeypatch, grace_secs=600.0)
    remote, verifier = _LosesVerifies(_REMOTE), FakeVerifier()
    reqs = await lane_requests(scene, 'A', 'B')
    async with _running(scene, remote, verifier, clock=_clock_slower_than_a_remerge()) as run:
        run.put(reqs['A'])
        await lane_until(lambda: bool(remote.calls), label="the remote lost A's verify")
        remote.losing = False
        assert (await run.lane_run.outcome(reqs['A'])).status == 'done'
        assert _verifies(scene, reqs['A'])[-1]['runner'] == _REMOTE
        await _lane_time_passes(run, 1200.0)

        remote.unreachable = True
        submitted_at = run.clock.now()
        run.put(reqs['B'])
        assert (await run.lane_run.outcome(reqs['B'])).status == 'done'
        landed_at = run.clock.now()

    assert verifier.verified == ['B']
    assert landed_at - submitted_at >= 600.0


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
