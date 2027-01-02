"""The lineage shadow: one merge_lineage_shadow row per difference between today's
base rules and the lineage judge, at five closed sites (task 13293).

Driven through LineageShadow's public hooks with scene reads, a recording emit
port and an injected clock; rows are decoded only with read_merge_lineage_shadow.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _lineage_scene import (
    MAIN,
    LineageScene,
    Link,
    docs_entry,
    no_evidence_facts,
    red_facts,
    train_entry,
)
from _merge_lane_fakes import VerifyTasks, lane_scene_config
from _merge_lane_fakes import verifies as verifies
from shared.merge_evidence import MergeEvidenceDecodeError, NoEvidence, VerdictFacts
from shared.run_events import EventType

from orchestrator.config import GitConfig
from orchestrator.merge_lane.batch_state import EntryVerdict
from orchestrator.merge_lane.dead_base_ledger import DeadBaseKiller, DeadBaseLedger, DeadBaseSite
from orchestrator.merge_lane.lineage import DeathCause, NotJudgedReason
from orchestrator.merge_lane.lineage_shadow import (
    BaseChoiceDifference,
    CascadeDifference,
    Chooser,
    DeathDifference,
    DependentRecord,
    DetectorDifference,
    FailedFinding,
    LaunchDifference,
    LineageReads,
    LineageShadow,
    NotJudgedFinding,
    ShadowFinding,
    ShadowRow,
    ShadowSite,
    merge_lineage_shadow_data,
    read_merge_lineage_shadow,
)
from orchestrator.merge_lane.pipeline_items import (
    InflightEntry,
    RealMergeItem,
    RemergeBase,
)
from orchestrator.merge_lane.remerge_base import choose_remerge_base
from orchestrator.merge_verify_facts import RemergeReason


@pytest.fixture
def scene(tmp_path: Path, verifies: VerifyTasks) -> LineageScene:
    return LineageScene(lane_scene_config(tmp_path, GitConfig()), verifies)


@dataclass
class Lane:
    """What the shadow reads, and what it wrote."""

    entries: list[InflightEntry] = field(default_factory=list)
    built: list[RealMergeItem] = field(default_factory=list)
    ledger: DeadBaseLedger = field(default_factory=lambda: DeadBaseLedger(cap=64))
    written: list[tuple[str | None, dict[str, Any]]] = field(default_factory=list)
    clock: float = 1000.0

    def shadow(self, *, emit: Callable[[str | None, dict[str, Any]], None] | None = None) -> LineageShadow:
        reads = LineageReads(
            frontier=lambda: list(self.entries),
            built_items=lambda: list(self.built),
            ledger=lambda: self.ledger,
        )
        return LineageShadow(reads, emit=emit or self.record, now=lambda: self.clock, cap=32)

    def record(self, task_id: str | None, data: dict[str, Any]) -> None:
        self.written.append((task_id, data))

    def rows(self) -> list[ShadowRow]:
        return [read_merge_lineage_shadow(json.loads(json.dumps(data))) for _, data in self.written]


def _kill(lane: Lane, sha: str, site: DeadBaseSite = DeadBaseSite.HEAD_FAILED) -> None:
    lane.ledger.record(sha, DeadBaseKiller(site=site, task_id='killer'))


_SAMPLES = [
    ShadowRow(ShadowSite.BASE_CHOICE, ShadowFinding.DIFFERENCE, 1.5, BaseChoiceDifference(
        chooser=Chooser.OFFER, request_id=None, today_tip=None, today_reason='tip_dead',
        lineage_tip='sha-n', lineage_owner='mr-n',
    )),
    ShadowRow(ShadowSite.LAUNCH, ShadowFinding.DIFFERENCE, 2.0, LaunchDifference(
        request_id='mr-x', task_id='x', base='sha-b', dead_commit='sha-d',
        cause=DeathCause.LINK_DECIDED, detail='withdrawn', death_request_id='mr-l',
    )),
    ShadowRow(ShadowSite.DETECTOR, ShadowFinding.DIFFERENCE, 3.0, DetectorDifference(
        request_id='mr-x', task_id='x', expected_tip='sha-e', lineage_tip='sha-l',
    )),
    ShadowRow(ShadowSite.DEATH, ShadowFinding.DIFFERENCE, 4.0, DeathDifference(
        dead_commit='sha-d', cause=DeathCause.LEDGER, detail=None, death_request_id=None,
        dependents=(
            DependentRecord('mr-a', 'a', running=True, started_at=3.5),
            DependentRecord('mr-b', 'b', running=False, started_at=None),
        ),
    )),
    ShadowRow(ShadowSite.CASCADE, ShadowFinding.DIFFERENCE, 5.0, CascadeDifference(
        head_request_id='mr-h', failed_commits=('sha-h', 'sha-t'), request_id='mr-c',
        task_id='c', running=True, elapsed_secs=12.5,
    )),
    ShadowRow(ShadowSite.LAUNCH, ShadowFinding.NOT_JUDGED, 6.0, NotJudgedFinding(
        reason=NotJudgedReason.GATE_PARKED, request_id='mr-x', commit='sha-g',
    )),
    ShadowRow(ShadowSite.DEATH, ShadowFinding.FAILED, 7.0, FailedFinding(
        error_type='RuntimeError', message='boom',
    )),
]


class TestRowCodec:
    """merge_lineage_shadow_data writes a row; read_merge_lineage_shadow is its one reader."""

    @pytest.mark.parametrize('row', _SAMPLES, ids=lambda r: f'{r.site.value}-{r.finding.value}')
    def test_each_row_round_trips(self, row: ShadowRow) -> None:
        data = json.loads(json.dumps(merge_lineage_shadow_data(row)))
        assert read_merge_lineage_shadow(data) == row

    @pytest.mark.parametrize(('mutate', 'path'), [
        (lambda d: d.pop('lineage_tip'), 'lineage_tip'),
        (lambda d: d.update(at='soon'), 'at'),
        (lambda d: d.update(chooser=3), 'chooser'),
    ])
    def test_a_bad_field_is_named_by_its_path(self, mutate: Callable[[dict[str, Any]], object], path: str) -> None:
        data = merge_lineage_shadow_data(_SAMPLES[0])
        mutate(data)
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_lineage_shadow(data)
        assert raised.value.field == path

    def test_a_bad_dependent_is_named_by_its_dotted_path(self) -> None:
        data = json.loads(json.dumps(merge_lineage_shadow_data(_SAMPLES[3])))
        data['dependents'][1]['running'] = 'yes'
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_lineage_shadow(data)
        assert raised.value.field == 'dependents[1].running'

    @pytest.mark.parametrize('key', ['site', 'finding'])
    def test_site_and_finding_decode_only_to_their_closed_enums(self, key: str) -> None:
        data = merge_lineage_shadow_data(_SAMPLES[0])
        data[key] = 'elsewhere'
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_lineage_shadow(data)
        assert raised.value.field == key

    def test_the_closed_vocabularies(self) -> None:
        assert {s.value for s in ShadowSite} == {'base_choice', 'launch', 'death', 'cascade', 'detector'}
        assert {f.value for f in ShadowFinding} == {'difference', 'not_judged', 'failed'}
        assert {c.value for c in Chooser} == {'claim', 'dispatch', 'offer', 'reanchor', 'detector'}

    def test_a_body_that_does_not_fit_its_site_and_finding_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'body'):
            ShadowRow(ShadowSite.LAUNCH, ShadowFinding.DIFFERENCE, 1.0, _SAMPLES[0].body)

    def test_the_event_type(self) -> None:
        assert EventType.merge_lineage_shadow == 'merge_lineage_shadow'


def _dead_older_live_newer(scene: LineageScene, lane: Lane) -> tuple[InflightEntry, InflightEntry]:
    _kill(lane, 'sha-dead', DeadBaseSite.CHAIN_RELEASED)
    older = scene.entry('o', base='sha-dead', commit='sha-o')
    newer = scene.entry('n', base=MAIN, commit='sha-n')
    lane.entries = [older, newer]
    return older, newer


@pytest.mark.asyncio
class TestBaseChoice:
    async def test_a_positional_refusal_is_one_difference(self, scene: LineageScene) -> None:
        lane = Lane()
        _older, newer = _dead_older_live_newer(scene, lane)
        shadow = lane.shadow()
        anchor = choose_remerge_base(MAIN, lane.ledger, lane.entries, permit_available=True)
        for _ in range(3):
            shadow.on_base_choice(Chooser.REANCHOR, None, anchor, lane.entries, frozenset(), MAIN)
        assert lane.rows() == [ShadowRow(
            ShadowSite.BASE_CHOICE, ShadowFinding.DIFFERENCE, 1000.0, BaseChoiceDifference(
                chooser=Chooser.REANCHOR, request_id=None, today_tip=None, today_reason='tip_dead',
                lineage_tip='sha-n', lineage_owner=newer.item.request.request_id,
            ),
        )]

    async def test_the_same_tip_or_both_on_main_is_no_row(self, scene: LineageScene) -> None:
        lane = Lane(entries=[scene.entry('a', base=MAIN, commit='sha-a')])
        shadow = lane.shadow()
        shadow.on_base_choice(
            Chooser.DISPATCH, 'mr-x', RemergeBase('sha-a', RemergeReason.LIVE_TIP), lane.entries, (), MAIN,
        )
        shadow.on_base_choice(Chooser.CLAIM, 'mr-x', RemergeBase(None, RemergeReason.NO_TIP), [], (), MAIN)
        landed = [scene.entry('m', base='sha-old', commit=MAIN)]
        shadow.on_base_choice(Chooser.CLAIM, 'mr-x', RemergeBase(None, RemergeReason.NO_TIP), landed, (), MAIN)
        assert lane.rows() == []

    async def test_a_fall_to_main_for_want_of_a_permit_is_not_compared(self, scene: LineageScene) -> None:
        lane = Lane(entries=[scene.entry('a', base=MAIN, commit='sha-a')])
        lane.shadow().on_base_choice(
            Chooser.CLAIM, 'mr-x', RemergeBase(None, RemergeReason.NO_PERMIT), lane.entries, (), MAIN,
        )
        assert lane.rows() == []

    async def test_a_not_judged_tip_is_one_not_judged_row(self, scene: LineageScene) -> None:
        lane = Lane(entries=[train_entry(scene, 't', base=MAIN, commit='sha-t')])
        shadow = lane.shadow()
        anchor = RemergeBase('sha-t', RemergeReason.LIVE_TIP)
        for _ in range(2):
            shadow.on_base_choice(Chooser.DISPATCH, 'mr-x', anchor, lane.entries, (), MAIN)
        assert lane.rows() == [ShadowRow(
            ShadowSite.BASE_CHOICE, ShadowFinding.NOT_JUDGED, 1000.0,
            NotJudgedFinding(reason=NotJudgedReason.TRAIN, request_id='mr-x', commit='sha-t'),
        )]

    async def test_each_unjudged_entry_is_its_own_not_judged_row(self, scene: LineageScene) -> None:
        """The merger's choosers name no request, so the row's commit tells one train from the next."""
        lane = Lane(entries=[train_entry(scene, 't1', base=MAIN, commit='sha-t1')])
        shadow = lane.shadow()
        anchor = RemergeBase(None, RemergeReason.NO_TIP)
        shadow.on_base_choice(Chooser.OFFER, None, anchor, lane.entries, (), MAIN)
        lane.entries.append(train_entry(scene, 't2', base=MAIN, commit='sha-t2'))
        shadow.on_base_choice(Chooser.OFFER, None, anchor, lane.entries, (), MAIN)
        shadow.on_base_choice(Chooser.OFFER, None, anchor, lane.entries, (), MAIN)
        assert [row.body for row in lane.rows()] == [
            NotJudgedFinding(reason=NotJudgedReason.TRAIN, request_id=None, commit='sha-t1'),
            NotJudgedFinding(reason=NotJudgedReason.TRAIN, request_id=None, commit='sha-t2'),
        ]


@pytest.mark.asyncio
class TestDispatch:
    """on_dispatch covers the launch site (the base) and the detector site (the tip)."""

    async def test_a_launch_on_a_dead_base_is_one_launch_row(self, scene: LineageScene) -> None:
        lane = Lane()
        _kill(lane, 'sha-dead')
        item = scene.item('x', base='sha-dead', commit='sha-x')
        shadow = lane.shadow()
        shadow.on_dispatch(item, MAIN, expected_tip=MAIN)
        shadow.on_dispatch(item, MAIN, expected_tip=MAIN)
        assert lane.rows() == [ShadowRow(
            ShadowSite.LAUNCH, ShadowFinding.DIFFERENCE, 1000.0, LaunchDifference(
                request_id=item.request.request_id, task_id='x', base='sha-dead',
                dead_commit='sha-dead', cause=DeathCause.LEDGER, detail='head_failed',
                death_request_id=None,
            ),
        )]
        assert lane.written[0][0] == 'x'

    async def test_a_launch_on_a_live_base_is_no_row(self, scene: LineageScene) -> None:
        lane = Lane()
        lane.shadow().on_dispatch(scene.item('x', base=MAIN, commit='sha-x'), MAIN, expected_tip=MAIN)
        assert lane.rows() == []

    async def test_a_tip_other_than_the_expected_is_one_detector_row(self, scene: LineageScene) -> None:
        lane = Lane(entries=[scene.entry('a', base=MAIN, commit='sha-a')])
        item = scene.item('x', base=MAIN, commit='sha-x')
        shadow = lane.shadow()
        shadow.on_dispatch(item, MAIN, expected_tip='sha-a')
        assert lane.rows() == []
        shadow.on_dispatch(item, MAIN, expected_tip=MAIN)
        assert lane.rows() == [ShadowRow(
            ShadowSite.DETECTOR, ShadowFinding.DIFFERENCE, 1000.0, DetectorDifference(
                request_id=item.request.request_id, task_id='x', expected_tip=MAIN, lineage_tip='sha-a',
            ),
        )]

    async def test_no_lineage_tip_counts_as_main(self, scene: LineageScene) -> None:
        lane = Lane()
        lane.shadow().on_dispatch(scene.item('x', base=MAIN, commit='sha-x'), MAIN, expected_tip=MAIN)
        assert lane.rows() == []

    async def test_a_launch_on_a_not_judged_base_is_one_not_judged_row(self, scene: LineageScene) -> None:
        train = train_entry(scene, 't', base=MAIN, commit='sha-t')
        lane = Lane(entries=[train, scene.entry('a', base=MAIN, commit='sha-a')])
        item = scene.item('x', base='sha-t', commit='sha-x')
        lane.shadow().on_dispatch(item, MAIN, expected_tip='sha-a')
        assert lane.rows() == [ShadowRow(
            ShadowSite.LAUNCH, ShadowFinding.NOT_JUDGED, 1000.0, NotJudgedFinding(
                reason=NotJudgedReason.TRAIN, request_id=item.request.request_id, commit='sha-t',
            ),
        )]

    async def test_a_live_docs_rider_is_judged_as_the_tip(self, scene: LineageScene) -> None:
        lane = Lane(entries=[docs_entry(scene, 'd', base=MAIN, commit='sha-d')])
        item = scene.item('x', base='sha-d', commit='sha-x')
        lane.shadow().on_dispatch(item, MAIN, expected_tip=MAIN)
        assert lane.rows() == [ShadowRow(
            ShadowSite.DETECTOR, ShadowFinding.DIFFERENCE, 1000.0, DetectorDifference(
                request_id=item.request.request_id, task_id='x', expected_tip=MAIN, lineage_tip='sha-d',
            ),
        )]


def _death_rows(lane: Lane) -> list[DeathDifference]:
    rows = lane.rows()
    assert all(r.site is ShadowSite.DEATH and r.finding is ShadowFinding.DIFFERENCE for r in rows), rows
    return [r.body for r in rows if isinstance(r.body, DeathDifference)]


@pytest.mark.asyncio
class TestDeath:
    async def test_a_ledger_death_under_a_running_verify_is_one_row(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        b = scene.entry('b', base='sha-a', commit='sha-b', started_at=900.0)
        lane = Lane(entries=[a, b])
        shadow = lane.shadow()
        _kill(lane, 'sha-a')
        shadow.on_ledger_death(('sha-a',))
        lane.clock = 2000.0
        shadow.on_ledger_death(('sha-a',))
        assert lane.rows() == [ShadowRow(
            ShadowSite.DEATH, ShadowFinding.DIFFERENCE, 1000.0, DeathDifference(
                dead_commit='sha-a', cause=DeathCause.LEDGER, detail='head_failed',
                death_request_id=a.item.request.request_id,
                dependents=(DependentRecord(b.item.request.request_id, 'b', running=True, started_at=900.0),),
            ),
        )]

    async def test_a_death_with_no_dependents_is_remembered_silently(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        lane = Lane(entries=[a])
        shadow = lane.shadow()
        _kill(lane, 'sha-a')
        shadow.on_ledger_death(('sha-a',))
        lane.entries.append(scene.entry('b', base='sha-a', commit='sha-b'))
        shadow.on_ledger_death(('sha-a',))
        assert lane.rows() == []

    async def test_a_red_verdict_is_a_red_death(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=red_facts())
        b = scene.entry('b', base='sha-a', commit='sha-b')
        lane = Lane(entries=[a, b])
        lane.shadow().on_verdict(_verdict(a, red_facts()))
        [death] = _death_rows(lane)
        assert (death.dead_commit, death.cause, death.detail) == ('sha-a', DeathCause.RED, 'red')
        assert [d.request_id for d in death.dependents] == [b.item.request.request_id]

    @pytest.mark.parametrize(('kind', 'passed'), [
        (NoEvidence.TRIVIAL, True), (NoEvidence.TIMED_OUT, False), (NoEvidence.INFRA, False),
    ])
    async def test_a_verdict_with_no_evidence_is_no_death(
        self, scene: LineageScene, kind: NoEvidence, passed: bool,
    ) -> None:
        facts = no_evidence_facts(kind)
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=facts)
        b = scene.entry('b', base='sha-a', commit='sha-b')
        lane = Lane(entries=[a, b])
        shadow = lane.shadow()
        shadow.on_verdict(_verdict(a, facts, passed=passed))
        shadow.on_dispatch(scene.item('x', base='sha-a', commit='sha-x'), MAIN, expected_tip='sha-b')
        assert lane.rows() == []

    async def test_a_withdrawn_link_is_a_death_at_its_callback(self, scene: LineageScene) -> None:
        batch = scene.chained(
            'own', base=MAIN, commit='sha-own',
            links=[Link('l1', 'sha-l1', 'mr-l1'), Link('l2', 'sha-l2', 'mr-l2')],
        )
        upper = scene.entry('u', base='sha-l2', commit='sha-u', started_at=1200.0)
        lane = Lane(entries=[batch, upper])
        shadow = lane.shadow()
        shadow.watch_decisions(batch)
        plan = batch.chain_plan
        assert plan is not None
        seen = asyncio.Event()
        plan.links[0].result.add_done_callback(lambda _f: seen.set())
        lane.clock = 1500.0
        plan.links[0].result.cancel()
        await seen.wait()
        assert lane.rows() == [ShadowRow(
            ShadowSite.DEATH, ShadowFinding.DIFFERENCE, 1500.0, DeathDifference(
                dead_commit='sha-l2', cause=DeathCause.LINK_DECIDED, detail='withdrawn',
                death_request_id='mr-l1',
                dependents=(DependentRecord(upper.item.request.request_id, 'u', running=True, started_at=1200.0),),
            ),
        )]

    async def test_a_withdrawn_owner_is_a_death_at_its_callback(self, scene: LineageScene) -> None:
        """An in-flight owner's own request decided mid-verify kills its commits at that moment."""
        owner = scene.entry('o', base=MAIN, commit='sha-o')
        upper = scene.entry('u', base='sha-o', commit='sha-u', started_at=1200.0)
        lane = Lane(entries=[owner, upper])
        shadow = lane.shadow()
        shadow.watch_decisions(owner)
        seen = asyncio.Event()
        owner.item.request.result.add_done_callback(lambda _f: seen.set())
        lane.clock = 1500.0
        owner.item.request.result.cancel()
        await seen.wait()
        assert lane.rows() == [ShadowRow(
            ShadowSite.DEATH, ShadowFinding.DIFFERENCE, 1500.0, DeathDifference(
                dead_commit='sha-o', cause=DeathCause.OWNER_DECIDED, detail='withdrawn',
                death_request_id=owner.item.request.request_id,
                dependents=(DependentRecord(upper.item.request.request_id, 'u', running=True, started_at=1200.0),),
            ),
        )]


def _verdict(entry: InflightEntry, facts: VerdictFacts, *, passed: bool = False) -> EntryVerdict:
    return EntryVerdict(
        members=(), passed=passed, facts=facts, observation_id=None, tree=None,
        result=None, owner=entry.item.request, origin_is_local=True,
    )


@pytest.mark.asyncio
class TestCascade:
    async def test_one_row_per_non_dependent(self, scene: LineageScene) -> None:
        head = scene.entry('h', base=MAIN, commit='sha-h')
        dependent = scene.entry('d', base='sha-h', commit='sha-d', started_at=10.0)
        beside = scene.entry('r', base=MAIN, commit='sha-r', started_at=40.0)
        finished = scene.entry('f', base=MAIN, commit='sha-f', verify=await scene.verifies.raised())
        lane = Lane(entries=[head, dependent, beside, finished], clock=100.0)
        lane.shadow().on_cascade(head, [dependent, beside, finished])
        rows = lane.rows()
        assert [(r.site, r.finding) for r in rows] == [(ShadowSite.CASCADE, ShadowFinding.DIFFERENCE)] * 2
        assert [r.body for r in rows] == [
            CascadeDifference(
                head_request_id=head.item.request.request_id, failed_commits=('sha-h',),
                request_id=beside.item.request.request_id, task_id='r', running=True, elapsed_secs=60.0,
            ),
            CascadeDifference(
                head_request_id=head.item.request.request_id, failed_commits=('sha-h',),
                request_id=finished.item.request.request_id, task_id='f', running=False, elapsed_secs=None,
            ),
        ]
        assert [task_id for task_id, _ in lane.written] == ['r', 'f']


class _Broken:
    def __call__(self) -> Any:
        raise RuntimeError('reads broke')


def _failed(rows: list[ShadowRow]) -> list[tuple[ShadowSite, FailedFinding]]:
    assert all(r.finding is ShadowFinding.FAILED for r in rows), rows
    return [(r.site, r.body) for r in rows if isinstance(r.body, FailedFinding)]


@pytest.mark.asyncio
class TestFailSoft:
    """A hook never raises into the lane: a failure is one failed row (INV-11)."""

    async def test_every_hook_returns_and_writes_one_failed_row(self, scene: LineageScene) -> None:
        lane = Lane()
        broken = LineageShadow(
            LineageReads(frontier=_Broken(), built_items=_Broken(), ledger=_Broken()),
            emit=lane.record, now=lambda: lane.clock, cap=8,
        )
        a = scene.entry('a', base=MAIN, commit='sha-a')
        anchor = RemergeBase(None, RemergeReason.NO_TIP)
        broken.on_base_choice(Chooser.DETECTOR, None, anchor, [a], (), MAIN)
        broken.on_dispatch(a.item, MAIN, expected_tip=MAIN)
        broken.on_ledger_death(('sha-a',))
        broken.on_verdict(_verdict(a, red_facts()))
        broken.on_cascade(a, [])
        batch = scene.chained('own', base=MAIN, commit='sha-own', links=[Link('l1', 'sha-l1')])
        broken.watch_decisions(batch)
        plan = batch.chain_plan
        assert plan is not None
        seen = asyncio.Event()
        plan.links[0].result.add_done_callback(lambda _f: seen.set())
        plan.links[0].result.cancel()
        await seen.wait()
        failure = FailedFinding(error_type='RuntimeError', message='reads broke')
        assert _failed(lane.rows()) == [
            (ShadowSite.BASE_CHOICE, failure),
            (ShadowSite.LAUNCH, failure),
            (ShadowSite.DEATH, failure),
            (ShadowSite.DEATH, failure),
            (ShadowSite.CASCADE, failure),
            (ShadowSite.DEATH, failure),
        ]

    async def test_an_emit_port_that_raises_is_swallowed(
        self, scene: LineageScene, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Neither hook raises; each row it could not write is one warning naming its site."""
        def explode(_task_id: str | None, _data: dict[str, Any]) -> None:
            raise OSError('disk full')

        caplog.set_level(logging.WARNING, logger='orchestrator.merge_lane.lineage_shadow')

        a = scene.entry('a', base=MAIN, commit='sha-a')
        lane = Lane(entries=[a, scene.entry('b', base='sha-a', commit='sha-b')])
        _kill(lane, 'sha-a')
        shadow = lane.shadow(emit=explode)
        shadow.on_ledger_death(('sha-a',))
        broken = LineageShadow(
            LineageReads(frontier=_Broken(), built_items=_Broken(), ledger=_Broken()),
            emit=explode, now=lambda: lane.clock, cap=8,
        )
        broken.on_dispatch(a.item, MAIN, expected_tip=MAIN)
        assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
            (logging.WARNING, 'merge_lineage_shadow row at death not written'),
            (logging.WARNING, 'merge_lineage_shadow row at launch not written'),
        ]
