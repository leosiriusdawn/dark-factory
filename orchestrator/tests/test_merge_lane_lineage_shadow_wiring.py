"""The worker calls the lineage shadow (task 13293): live lane scenes, read back from their events db.

A lane whose decisions agree with the lineage judge writes no
``merge_lineage_shadow`` row. A head that verifies red while a stacked
successor's verify runs on it writes one death row naming that successor, at
the verdict, and the lane's own outcome rows are those it writes without the
shadow: the successor's verify is still cancelled by the cascade. A head the
operator cancels mid-verify writes one death row at the cancel, through the
watch the worker set on the head's own request.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from _merge_deep_scene import LiveLaneScene, lane_requests, live_lane_scene, running_live_lane
from _merge_lane_fakes import FakeVerifier, TreeKeyedRemote, hangs_until, passes
from _orch_helpers import wait_responsive
from _scan_scene import holding, red_on

from orchestrator.config import MergeDeepConfig
from orchestrator.event_store import EventType
from orchestrator.merge_lane.lineage import DeathCause
from orchestrator.merge_lane.lineage_shadow import (
    DeathDifference,
    DependentRecord,
    ShadowFinding,
    ShadowRow,
    ShadowSite,
    read_merge_lineage_shadow,
)
from orchestrator.merge_lane.verify_cancellation import (
    VerifyCancelCause,
    read_merge_verify_cancelled,
)

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

HEAD_HOST = 'head-host'


@pytest.fixture
def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> LiveLaneScene:
    """A live lane scene with chains off: lane scenes inherit the operational yaml's chain cap."""
    return live_lane_scene(tmp_path, monkeypatch, merge_deep=MergeDeepConfig(chain_cap=0))


def shadow_rows(scene: LiveLaneScene) -> list[ShadowRow]:
    return [
        read_merge_lineage_shadow(event['data'])
        for event in scene.events.fetch_events_by_type(EventType.merge_lineage_shadow)
    ]


def cascade_cancels(scene: LiveLaneScene, task_id: str) -> list[Any]:
    return [
        record for event in scene.events.fetch_events_by_type(EventType.merge_verify_cancelled)
        if event.get('task_id') == task_id
        and (record := read_merge_verify_cancelled(event['data'])).cause is VerifyCancelCause.CASCADE
    ]


def voided_bases(scene: LiveLaneScene, task_id: str) -> list[tuple[str, Any]]:
    """The dead commit and its ledger killer, per voided verdict of *task_id*."""
    return [
        (event['data']['dead_link'], event['data']['killer'])
        for event in scene.events.fetch_events_by_type(EventType.verdict_voided)
        if event.get('task_id') == task_id
    ]


async def test_a_lane_that_agrees_with_the_lineage_writes_no_shadow_row(scene: LiveLaneScene) -> None:
    reqs = await lane_requests(scene, 'A')

    async with running_live_lane(scene, verifier=FakeVerifier(), remotes=[], speculation_depth=2) as run:
        run.put(reqs['A'])
        outcome = await run.lane_run.outcome(reqs['A'])

    assert outcome.status == 'done', outcome
    assert scene.events.fetch_events_by_type(EventType.merge_verify), 'the lane wrote to this events db'
    assert shadow_rows(scene) == []


async def test_a_red_head_with_a_stacked_verify_running_on_it_writes_one_death_row(
    scene: LiveLaneScene,
) -> None:
    """H verifies red on the held remote; S, stacked on H, verifies locally, held.

    H's verdict kills H's commit (cause red) while S's verify runs on it: one
    death row, naming S running. S is H's dependent, so the cascade that
    cancels S's verify writes no cascade row, and S still lands on main.
    """
    reqs = await lane_requests(scene, 'H', 'S')
    h_entered, release_h = asyncio.Event(), asyncio.Event()
    s_entered, release_s = asyncio.Event(), asyncio.Event()
    head_host = TreeKeyedRemote(
        HEAD_HOST, scene.git_ops.project_root, verdict=red_on('tests/test_h.py::test_h', 'H'),
        hold=holding('H'), release=release_h, entered=h_entered,
    )
    verifier = FakeVerifier(sequence=[hangs_until(release_s, entered=s_entered)])

    async with running_live_lane(scene, verifier=verifier, remotes=[head_host], speculation_depth=2) as run:
        run.put(reqs['H'])
        await wait_responsive(h_entered.wait(), label="H's verify under way on the head host")
        run.put(reqs['S'])
        await wait_responsive(s_entered.wait(), label="S's verify under way, stacked on H")
        release_h.set()
        h_outcome = await run.lane_run.outcome(reqs['H'])
        release_s.set()
        s_outcome = await run.lane_run.outcome(reqs['S'])

    assert h_outcome.status == 'blocked', h_outcome
    assert s_outcome.status == 'done', s_outcome
    assert len(cascade_cancels(scene, 'S')) == 1, 'the cascade still cancels the stacked verify'
    h_commit = head_host.calls[0]
    deaths = [row for row in shadow_rows(scene) if row.site is ShadowSite.DEATH]
    assert [(row.finding, type(row.body)) for row in deaths] == [(ShadowFinding.DIFFERENCE, DeathDifference)]
    (death,) = deaths
    assert isinstance(death.body, DeathDifference)
    assert (death.body.dead_commit, death.body.cause) == (h_commit, DeathCause.RED)
    (dependent,) = death.body.dependents
    assert isinstance(dependent, DependentRecord)
    assert (dependent.request_id, dependent.task_id, dependent.running) == (
        reqs['S'].request_id, 'S', True,
    )
    assert [row for row in shadow_rows(scene) if row.site is ShadowSite.CASCADE] == []
    assert [row for row in shadow_rows(scene) if row.finding is ShadowFinding.FAILED] == []



async def test_an_operator_cancel_of_a_verifying_head_is_a_death_row_at_the_cancel(
    scene: LiveLaneScene,
) -> None:
    """H verifies held on the head host; S, stacked on H, verifies locally, held.

    The operator cancels H through the lane. The shadow watches H's own
    request (it watched it when H entered the frontier), so H's commit dies
    with cause owner_decided at the cancel, naming S running; the lane's later
    ledger record of the same commit, which S's voided verdict names as its
    dead base, writes no second row, and S still lands.
    """
    reqs = await lane_requests(scene, 'H', 'S')
    h_entered, release_h = asyncio.Event(), asyncio.Event()
    s_entered, release_s = asyncio.Event(), asyncio.Event()
    head_host = TreeKeyedRemote(
        HEAD_HOST, scene.git_ops.project_root, verdict=lambda _files: passes().result,
        hold=holding('H'), release=release_h, entered=h_entered,
    )
    verifier = FakeVerifier(sequence=[hangs_until(release_s, entered=s_entered)])

    async with running_live_lane(scene, verifier=verifier, remotes=[head_host], speculation_depth=2) as run:
        run.put(reqs['H'])
        await wait_responsive(h_entered.wait(), label="H's verify under way on the head host")
        run.put(reqs['S'])
        await wait_responsive(s_entered.wait(), label="S's verify under way, stacked on H")
        assert run.lane.cancel_request(reqs['H'].request_id).cancelled
        release_h.set()
        release_s.set()
        s_outcome = await run.lane_run.outcome(reqs['S'])

    assert s_outcome.status == 'done', s_outcome
    h_commit = head_host.calls[0]
    assert voided_bases(scene, 'S') == [(h_commit, {'site': 'abandoned', 'task_id': 'H', 'chain_id': None})], (
        "the lane recorded H's commit dead in its ledger"
    )
    rows = shadow_rows(scene)
    assert [(row.site, row.finding) for row in rows] == [(ShadowSite.DEATH, ShadowFinding.DIFFERENCE)], rows
    (death,) = rows
    assert isinstance(death.body, DeathDifference)
    assert (death.body.dead_commit, death.body.cause, death.body.detail, death.body.death_request_id) == (
        h_commit, DeathCause.OWNER_DECIDED, 'withdrawn', reqs['H'].request_id,
    )
    assert [(d.request_id, d.task_id, d.running) for d in death.body.dependents] == [
        (reqs['S'].request_id, 'S', True),
    ]
