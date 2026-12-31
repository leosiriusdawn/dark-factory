"""A request decided while it waits is retired from its lane, never picked again (task 13292).

A waiter's cancel can decide a request that a batch reserves, or one that is
still queued. ``orchestrator/src/orchestrator/merge_lane/intake_buffers.py::MergeIntake.pop_next_pickable``
retires it where it waits, so neither the regular pick nor the look-ahead
spends a merge turn on it. Live merger and verifier loops over a real tmp git
repo.

A second pick shows up only as the merger's own "abandoned by waiter" line,
counted here once the request has left the lane.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import pytest
from _merge_deep_scene import (
    _landed_task_files,
    _reservations,
    _rev_parse,
    deep_config,
    lane_requests,
    lane_until,
    live_lane_scene,
    running_live_lane,
)
from _merge_lane_fakes import FakeRemoteRunner, FakeVerifier, hangs_until, lane_state
from _orch_helpers import wait_responsive

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_LANE_LOGGER = 'orchestrator.merge_lane'


def _abandoned_lines(caplog: pytest.LogCaptureFixture, task_id: str) -> int:
    """How often the merger or the batch walk found *task_id*'s request abandoned."""
    prefix = f'Task {task_id}: merge request abandoned by waiter'
    return sum(
        record.name == _LANE_LOGGER and record.getMessage().startswith(prefix)
        for record in caplog.records
    )


async def test_a_batch_link_abandoned_during_the_tip_verify_is_retired_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    """S's landing walk stops at F2, which its waiter cancelled during S's tip
    verify, and puts it back; only the walk ever finds it abandoned."""
    caplog.set_level(logging.INFO, logger=_LANE_LOGGER)
    scene = live_lane_scene(tmp_path, monkeypatch, merge_deep=deep_config(chain_cap=4))
    reqs = await lane_requests(scene, 'H', 'S', 'F1', 'F2', 'F3')
    head_entered, release_head = asyncio.Event(), asyncio.Event()
    s_entered, release_s = asyncio.Event(), asyncio.Event()
    verifier = FakeVerifier(scripts={'S': hangs_until(release_s, entered=s_entered)})
    remotes = [FakeRemoteRunner('head-host', release=release_head, entered=head_entered)]
    async with running_live_lane(
        scene, verifier=verifier, remotes=remotes, speculation_depth=3,
    ) as run:
        run.put(reqs['H'])
        await run.lane_run.reaches(
            head_entered, label='H verify under way on head-host', unresolved=(reqs['H'],))
        run.put(reqs['S'], reqs['F1'], reqs['F2'], reqs['F3'])
        await run.lane_run.reaches(
            s_entered, label="S's tip verify under way", unresolved=tuple(reqs.values()))
        assert [row['link_task_ids'] for row in _reservations(run.lane)] == [['F1', 'F2', 'F3']]

        reqs['F2'].result.cancel()
        release_head.set()
        release_s.set()
        outcomes = {
            name: await wait_responsive(reqs[name].result, label=f'{name} outcome')
            for name in ('H', 'S', 'F1', 'F3')
        }
        await lane_until(
            lambda: lane_state(run.lane, reqs['F2'].request_id) is None,
            label='F2 has left the lane',
        )

        assert {n: o.status for n, o in outcomes.items()} == dict.fromkeys(outcomes, 'done')
        assert [outcomes[n].landed_via_chain for n in ('S', 'F1', 'F3')] == [1, 1, None]
        assert reqs['F2'].result.cancelled()
        assert await _landed_task_files(scene) == ['H', 'S', 'F1', 'F3']
        assert _abandoned_lines(caplog, 'F2') == 1
        assert _reservations(run.lane) == []
        assert run.lane.speculation_accounting_violations() == []


async def test_the_look_ahead_takes_the_live_request_behind_a_decided_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    """D is cancelled before the merger sees it, as a replaced queue entry is;
    the look-ahead passes over it and stacks B on A's merge commit."""
    caplog.set_level(logging.INFO, logger=_LANE_LOGGER)
    scene = live_lane_scene(tmp_path, monkeypatch, merge_deep=deep_config(chain_cap=0))
    reqs = await lane_requests(scene, 'A', 'D', 'B')
    a_entered, release_a, b_entered = asyncio.Event(), asyncio.Event(), asyncio.Event()
    a_host = FakeRemoteRunner('a-host', release=release_a, entered=a_entered)
    b_host = FakeRemoteRunner('b-host', entered=b_entered)
    async with running_live_lane(
        scene, verifier=FakeVerifier(), remotes=[a_host, b_host], speculation_depth=2,
    ) as run:
        reqs['D'].result.cancel()
        run.put(reqs['A'], reqs['D'], reqs['B'])
        await run.lane_run.reaches(
            a_entered, label='A verify under way on a-host', unresolved=(reqs['A'], reqs['B']))
        await run.lane_run.reaches(
            b_entered, label='B verify under way on b-host', unresolved=(reqs['A'], reqs['B']))
        b_first_parent = await _rev_parse(scene.git_ops.project_root, f'{b_host.calls[0]}^1')
        assert b_first_parent == a_host.calls[0]

        release_a.set()
        outcomes = {
            name: await wait_responsive(reqs[name].result, label=f'{name} outcome')
            for name in ('A', 'B')
        }
        await lane_until(
            lambda: lane_state(run.lane, reqs['D'].request_id) is None,
            label='D has left the lane',
        )

        assert {n: o.status for n, o in outcomes.items()} == dict.fromkeys(outcomes, 'done')
        assert await _landed_task_files(scene) == ['A', 'B']
        assert _abandoned_lines(caplog, 'D') == 0
        assert run.lane.speculation_accounting_violations() == []
