"""The reify 2026-12-07 episode replayed through the lineage shadow (task 13293).

plans/merge-lane-verify-base-class-2026-12-08.md §3 "What happened in hit -30"
reconstructs the evening; the rows are the committed fixture
fixtures/lineage_replay_reify_2026-12-07/ (see its PROVENANCE.md). Every commit,
base, tree and verify start below is looked up in those rows by row id or
request id; a hand-typed SHA appears only as a lookup key.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime
from functools import cache
from pathlib import Path
from typing import Any

import pytest
from _lineage_scene import LineageScene, Link
from _merge_lane_fakes import VerifyTasks, lane_scene_config
from _merge_lane_fakes import verifies as verifies
from shared.merge_evidence import VerdictFacts

from orchestrator.config import GitConfig
from orchestrator.merge_lane import tested_tree
from orchestrator.merge_lane.dead_base_ledger import DeadBaseKiller, DeadBaseLedger, DeadBaseSite
from orchestrator.merge_lane.lineage import DeathCause
from orchestrator.merge_lane.lineage_shadow import (
    BaseChoiceDifference,
    CascadeDifference,
    Chooser,
    DeathDifference,
    DependentRecord,
    LineageReads,
    LineageShadow,
    ShadowFinding,
    ShadowRow,
    ShadowSite,
    read_merge_lineage_shadow,
)
from orchestrator.merge_lane.pipeline_items import InflightEntry, RealMergeItem
from orchestrator.merge_lane.remerge_base import choose_remerge_base

_FIXTURE = Path(__file__).parent / 'fixtures' / 'lineage_replay_reify_2026-12-07' / 'events.jsonl'

# Row ids (PROVENANCE.md lists what each row is).
_BATCH_OBSERVATION = 1391344
_LINK_ABANDONED = 1390796
_REQUEUED = 1390839
_DEQUEUED_ON_MAIN = 1391429
_FAD_MERGE = 1390343
_FAD_VERIFY = 1391989
_FAD_OBSERVATION = 1391990
_FAD_VOIDED = 1391991
_RED_VERIFY = 1391815
_RED_OBSERVATION = 1391827
_CASCADE_CANCELLED = 1391994


@cache
def _rows() -> dict[int, dict[str, Any]]:
    with _FIXTURE.open() as lines:
        return {row['id']: row for row in map(json.loads, lines)}


def _data(row_id: int) -> dict[str, Any]:
    return _rows()[row_id]['data']


def _at(row_id: int) -> float:
    return datetime.fromisoformat(_rows()[row_id]['timestamp']).timestamp()


def _tree(row_id: int) -> tested_tree.TestedTree:
    return tested_tree.TestedTree.from_wire(_data(row_id)['tree'])


@pytest.fixture
def scene(tmp_path: Path, verifies: VerifyTasks) -> LineageScene:
    return LineageScene(lane_scene_config(tmp_path, GitConfig()), verifies)


class Replay:
    """The lane state the shadow reads, set scene by scene, and the rows it wrote."""

    def __init__(self) -> None:
        self.entries: list[InflightEntry] = []
        self.ledger = DeadBaseLedger(cap=64)
        self.clock = 0.0
        self.written: list[tuple[str | None, dict[str, Any]]] = []
        self.shadow = LineageShadow(
            LineageReads(
                frontier=lambda: list(self.entries),
                built_items=lambda: list[RealMergeItem](),
                ledger=lambda: self.ledger,
            ),
            emit=lambda task_id, data: self.written.append((task_id, data)),
            now=lambda: self.clock, cap=64,
        )

    def take(self) -> list[ShadowRow]:
        rows = [read_merge_lineage_shadow(json.loads(json.dumps(data))) for _, data in self.written]
        self.written.clear()
        return rows


def _batch(scene: LineageScene) -> InflightEntry:
    """mr-6805c70a: the batch whose verify was still running; its tree from row 1391344."""
    tree = _tree(_BATCH_OBSERVATION)
    owner, *links = tree.own_members
    return scene.chained(
        owner.task_id, base=tree.base_commit, commit=owner.merge_commit,
        links=[Link(m.task_id, m.merge_commit, m.request_id) for m in links],
        request=scene.request(owner.task_id, request_id=owner.request_id), tree=tree,
    )


def _fad(scene: LineageScene) -> InflightEntry:
    """mr-fad30b7f (11422): merged onto the batch tip, verifying from 20:24:16."""
    observation = _data(_FAD_OBSERVATION)
    verify = _data(_FAD_VERIFY)
    assert _data(_FAD_MERGE)['base_sha'] == _tree(_FAD_OBSERVATION).base_commit
    return scene.entry(
        _rows()[_FAD_VERIFY]['task_id'], base=_data(_FAD_MERGE)['base_sha'],
        commit=verify['merge_sha'], tree=_tree(_FAD_OBSERVATION),
        request=scene.request(_rows()[_FAD_VERIFY]['task_id'], request_id=observation['request_id']),
        started_at=_at(_FAD_VERIFY) - verify['duration_ms'] / 1000,
    )


def _red(scene: LineageScene, *, verdict: bool) -> InflightEntry:
    """mr-6582e10a (6795): re-merged on main 5c25d026; red at 22:09:27."""
    observation = _data(_RED_OBSERVATION)
    verify = _data(_RED_VERIFY)
    task_id = _rows()[_RED_VERIFY]['task_id']
    return scene.entry(
        task_id, base=_tree(_RED_OBSERVATION).base_commit, commit=verify['merge_sha'],
        tree=_tree(_RED_OBSERVATION), request=scene.request(task_id, request_id=observation['request_id']),
        verdict=VerdictFacts.from_event_data(observation['facts']) if verdict else None,
        running=not verdict,
        started_at=_at(_RED_VERIFY) - verify['duration_ms'] / 1000,
    )


def _requeued(scene: LineageScene) -> InflightEntry:
    """mr-514bbe87 (11424 resubmitted): on main 5c25d026, verifying from 22:09:43; its commit is not in the rows."""
    cancelled = _data(_CASCADE_CANCELLED)
    task_id = _rows()[_CASCADE_CANCELLED]['task_id']
    return scene.entry(
        task_id, base=_tree(_RED_OBSERVATION).base_commit, commit=None,
        request=scene.request(task_id, request_id=_data(_REQUEUED)['request_id']),
        started_at=_at(_CASCADE_CANCELLED) - cancelled['elapsed_ms'] / 1000,
    )


@pytest.mark.asyncio
class TestReplayReify20261207:
    async def test_the_episode_writes_its_three_differences(self, scene: LineageScene) -> None:
        replay = Replay()
        tip = _tree(_BATCH_OBSERVATION).verified_commit
        link = _data(_LINK_ABANDONED)['request_id']

        # (1) 20:52:39.305: the batch's middle link mr-2200bbdb is abandoned.
        batch, fad = _batch(scene), _fad(scene)
        replay.entries = [batch, fad]
        replay.shadow.watch_decisions(batch)
        plan = batch.chain_plan
        assert plan is not None
        withdrawn = next(r for r in plan.links if r.request_id == link)
        seen = asyncio.Event()
        withdrawn.result.add_done_callback(lambda _f: seen.set())
        replay.clock = _at(_LINK_ABANDONED)
        withdrawn.result.cancel()
        await seen.wait()
        assert replay.take() == [ShadowRow(
            ShadowSite.DEATH, ShadowFinding.DIFFERENCE, _at(_LINK_ABANDONED), DeathDifference(
                dead_commit=tip, cause=DeathCause.LINK_DECIDED, detail='withdrawn',
                death_request_id=link,
                dependents=(DependentRecord(
                    fad.item.request.request_id, fad.item.request.task_id,
                    running=True, started_at=fad.started_at,
                ),),
            ),
        )]
        assert tip == '6005c04b7570b197d6688a47c4351eda0af2d595'

        # (2) 21:38:41: the batch landed, its tip is dead, 6795 re-merged on main; the merger's
        # offer to the fresh dequeue of mr-514bbe87 names no request, as the worker's does.
        killed = _data(_FAD_VOIDED)
        replay.ledger.record(
            killed['dead_link'],
            DeadBaseKiller(site=DeadBaseSite(killed['killer']['site']), task_id=killed['killer']['task_id']),
        )
        red = _red(scene, verdict=False)
        replay.entries = [fad, red]
        replay.clock = _at(_DEQUEUED_ON_MAIN)
        assert _data(_DEQUEUED_ON_MAIN)['request_id'] == 'mr-514bbe87'
        anchor = choose_remerge_base('', replay.ledger, replay.entries, permit_available=True)
        replay.shadow.on_base_choice(Chooser.OFFER, None, anchor, replay.entries, frozenset(), '')
        assert replay.take() == [ShadowRow(
            ShadowSite.BASE_CHOICE, ShadowFinding.DIFFERENCE, _at(_DEQUEUED_ON_MAIN), BaseChoiceDifference(
                chooser=Chooser.OFFER, request_id=None, today_tip=None,
                today_reason='tip_dead', lineage_tip=_data(_RED_VERIFY)['merge_sha'],
                lineage_owner='mr-6582e10a',
            ),
        )]
        assert _data(_RED_VERIFY)['merge_sha'] == 'e5152cd01a0f1d53a6e83e29f74c2fdc26dab226'

        # (3) 22:23:45: 11422's voided verdict fails the head; the cascade cancels 11424.
        requeued = _requeued(scene)
        red_done = _red(scene, verdict=True)
        replay.entries = [fad, red_done, requeued]
        replay.clock = _at(_CASCADE_CANCELLED)
        replay.shadow.on_cascade(fad, [red_done, requeued])
        cascade = {r.body.request_id: r.body for r in replay.take() if isinstance(r.body, CascadeDifference)}
        assert set(cascade) == {'mr-6582e10a', 'mr-514bbe87'}
        cancelled = cascade['mr-514bbe87']
        assert (cancelled.head_request_id, cancelled.failed_commits, cancelled.task_id, cancelled.running) == (
            'mr-fad30b7f', (_data(_FAD_VERIFY)['merge_sha'],), '11424', True,
        )
        assert cancelled.elapsed_secs == pytest.approx(842.511, abs=0.01)
        assert cascade['mr-6582e10a'].running is False
