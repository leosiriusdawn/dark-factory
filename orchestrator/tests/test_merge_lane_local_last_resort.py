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
from _merge_lane_fakes import FakeRemoteRunner, FakeVerifier, lane_state, slot_states
from _orch_helpers import wait_responsive

from orchestrator.config import apply_reload
from orchestrator.merge_lane import MergeRequest

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_REMOTE = 'verify-trial'
_NEVER_RUNS_OUT = 1e12


def _last_resort_scene(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, grace_secs: float = _NEVER_RUNS_OUT,
) -> LiveLaneScene:
    return live_lane_scene(
        tmp_path, monkeypatch, merge_deep=deep_config(),
        verify_host_policy='local_last_resort', verify_host_local_last_resort_after_secs=grace_secs,
    )


@contextlib.asynccontextmanager
async def _running(
    scene: LiveLaneScene, remote: FakeRemoteRunner, verifier: FakeVerifier,
) -> AsyncIterator[LiveLane]:
    async with running_live_lane(
        scene, verifier=verifier, remotes=[remote], speculation_depth=3,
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
