"""Whether a base can still land, judged from recorded commits (task 13293).

``Lineage`` is the pure judge behind the lineage shadow: built per call from
the frontier, the built items, main and the dead-base ledger, it says whether
a commit is landable, dead (and of which cause) or not judged
(plans/merge-lane-verify-base-class-2026-12-08.md §5 "The invariant the lane
lacks").
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _lineage_scene import (
    MAIN,
    LineageScene,
    Link,
    docs_entry,
    pass_facts,
    red_facts,
    resolve,
    train_entry,
)
from _merge_lane_fakes import VerifyTasks, lane_scene_config
from _merge_lane_fakes import verifies as verifies

from orchestrator.config import GitConfig
from orchestrator.merge_lane.dead_base_ledger import (
    DeadBaseKiller,
    DeadBaseLedger,
    DeadBaseSite,
)
from orchestrator.merge_lane.lineage import (
    Death,
    DeathCause,
    Landability,
    Lineage,
    NotJudgedReason,
    Verdict,
)
from orchestrator.merge_lane.types import InflightEntry, InflightStatus, RealMergeItem


@pytest.fixture
def scene(tmp_path: Path, verifies: VerifyTasks) -> LineageScene:
    return LineageScene(lane_scene_config(tmp_path, GitConfig()), verifies)


def _ledger(*dead: tuple[str, DeadBaseSite]) -> DeadBaseLedger:
    ledger = DeadBaseLedger(cap=64)
    for sha, site in dead:
        ledger.record(sha, DeadBaseKiller(site=site, task_id='killer'))
    return ledger


def _lineage(
    entries: list[InflightEntry],
    built: list[RealMergeItem] | None = None,
    *,
    ledger: DeadBaseLedger | None = None,
    pending_dead: frozenset[str] = frozenset(),
) -> Lineage:
    return Lineage.of(
        entries, built or [], main_sha=MAIN,
        ledger=ledger if ledger is not None else _ledger(), pending_dead=pending_dead,
    )


def _dead(lineage: Lineage, commit: str) -> Death:
    judged = lineage.landable(commit)
    assert judged.verdict is Verdict.DEAD, judged
    assert judged.death is not None
    return judged.death


def _landable(lineage: Lineage, commit: str) -> bool:
    return lineage.landable(commit).verdict is Verdict.LANDABLE


class TestLandabilityShape:
    """A death is set exactly on DEAD, a reason exactly on NOT_JUDGED."""

    def test_a_death_off_dead_is_refused(self) -> None:
        death = Death('c', DeathCause.RED, 'red', 'mr-1')
        with pytest.raises(ValueError, match=r"death.*landable|landable.*death"):
            Landability(Verdict.LANDABLE, death=death, not_judged=None)

    def test_dead_without_a_death_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'death.*dead|dead.*death'):
            Landability(Verdict.DEAD, death=None, not_judged=None)

    def test_a_reason_off_not_judged_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'not_judged.*landable|landable.*not_judged'):
            Landability(Verdict.LANDABLE, death=None, not_judged=NotJudgedReason.TRAIN)

    def test_not_judged_without_a_reason_is_refused(self) -> None:
        with pytest.raises(ValueError, match=r'not_judged'):
            Landability(Verdict.NOT_JUDGED, death=None, not_judged=None)


@pytest.mark.asyncio
class TestOnMainAndOffLane:
    """(a) main, and a commit no one owns and nothing killed, are landable."""

    async def test_main_is_landable(self, scene: LineageScene) -> None:
        lineage = _lineage([scene.entry('a', base=MAIN, commit='sha-a')])
        assert _landable(lineage, MAIN)

    async def test_an_unowned_unrecorded_commit_counts_as_on_main(self, scene: LineageScene) -> None:
        lineage = _lineage([scene.entry('a', base=MAIN, commit='sha-a')])
        judged = lineage.landable('sha-elsewhere')
        assert judged == Landability(Verdict.LANDABLE, death=None, not_judged=None)

    async def test_a_live_entry_commit_is_landable(self, scene: LineageScene) -> None:
        lineage = _lineage([scene.entry('a', base=MAIN, commit='sha-a')])
        assert _landable(lineage, 'sha-a')
        assert lineage.deaths() == {}


@pytest.mark.asyncio
class TestLedgerDeaths:
    """(b) the ledger and the pending dead set kill with cause LEDGER."""

    async def test_a_ledger_commit_is_dead_with_its_killer_site(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        lineage = _lineage([a], ledger=_ledger(('sha-a', DeadBaseSite.CHAIN_RELEASED)))
        death = _dead(lineage, 'sha-a')
        assert death == Death('sha-a', DeathCause.LEDGER, 'chain_released', a.item.request.request_id)
        assert lineage.deaths() == {'sha-a': death}

    async def test_an_off_lane_ledger_commit_is_dead_with_no_request(self, scene: LineageScene) -> None:
        lineage = _lineage([], ledger=_ledger(('sha-x', DeadBaseSite.HEAD_FAILED)))
        assert _dead(lineage, 'sha-x') == Death('sha-x', DeathCause.LEDGER, 'head_failed', None)

    async def test_a_pending_dead_commit_is_dead_pending(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        lineage = _lineage([a], pending_dead=frozenset({'sha-a'}))
        assert _dead(lineage, 'sha-a') == Death(
            'sha-a', DeathCause.LEDGER, 'pending', a.item.request.request_id,
        )


@pytest.mark.asyncio
class TestRedDeaths:
    """(c) a red verdict kills the entry's own commit and its successor base."""

    async def test_red_kills_both_entry_bases(self, scene: LineageScene) -> None:
        red = scene.chained(
            'r', base=MAIN, commit='sha-r', links=[Link('l1', 'sha-l1'), Link('l2', 'sha-l2')],
            verdict=red_facts(),
        )
        lineage = _lineage([red])
        rid = red.item.request.request_id
        assert _dead(lineage, 'sha-r') == Death('sha-r', DeathCause.RED, 'red', rid)
        assert _dead(lineage, 'sha-l2') == Death('sha-l2', DeathCause.RED, 'red', rid)

    async def test_a_tree_less_red_entry_is_dead(self, scene: LineageScene) -> None:
        red = scene.entry('r', base=MAIN, commit='sha-r', verdict=red_facts())
        assert _dead(_lineage([red]), 'sha-r').cause is DeathCause.RED

    async def test_pass_or_no_verdict_is_landable(self, scene: LineageScene) -> None:
        green = scene.entry('g', base=MAIN, commit='sha-g', verdict=pass_facts())
        running = scene.entry('p', base=MAIN, commit='sha-p')
        cancelled = scene.entry('c', base=MAIN, commit='sha-c', verify=await scene.verifies.cancelled())
        raised = scene.entry('x', base=MAIN, commit='sha-x', verify=await scene.verifies.raised())
        lineage = _lineage([green, running, cancelled, raised])
        for commit in ('sha-g', 'sha-p', 'sha-c', 'sha-x'):
            assert _landable(lineage, commit), commit


def _batch(scene: LineageScene) -> InflightEntry:
    return scene.chained(
        'own', base=MAIN, commit='sha-own',
        links=[Link('l1', 'sha-l1', 'mr-l1'), Link('l2', 'sha-l2', 'mr-l2')],
    )


@pytest.mark.asyncio
class TestLinkDecided:
    """(d) a decided reserved link kills its member commit and every later one."""

    async def test_a_withdrawn_middle_link_kills_it_and_the_tip_only(self, scene: LineageScene) -> None:
        batch = _batch(scene)
        plan = batch.chain_plan
        assert plan is not None
        plan.links[0].result.cancel()
        lineage = _lineage([batch])
        withdrawn = Death('sha-l1', DeathCause.LINK_DECIDED, 'withdrawn', 'mr-l1')
        assert _dead(lineage, 'sha-l1') == withdrawn
        assert _dead(lineage, 'sha-l2') == Death('sha-l2', DeathCause.LINK_DECIDED, 'withdrawn', 'mr-l1')
        assert _landable(lineage, 'sha-own')

    async def test_a_blocked_link_names_its_status(self, scene: LineageScene) -> None:
        batch = _batch(scene)
        plan = batch.chain_plan
        assert plan is not None
        resolve(plan.links[0], 'blocked')
        assert _dead(_lineage([batch]), 'sha-l2').detail == 'blocked'

    async def test_a_link_landed_while_the_owner_is_undecided_landed_elsewhere(
        self, scene: LineageScene,
    ) -> None:
        batch = _batch(scene)
        plan = batch.chain_plan
        assert plan is not None
        resolve(plan.links[0], 'done')
        death = _dead(_lineage([batch]), 'sha-l2')
        assert (death.cause, death.detail, death.request_id) == (
            DeathCause.LINK_DECIDED, 'landed_elsewhere', 'mr-l1',
        )

    async def test_a_link_landed_by_its_own_landed_chain_is_landable(self, scene: LineageScene) -> None:
        batch = _batch(scene)
        plan = batch.chain_plan
        assert plan is not None
        resolve(batch.item.request, 'done')
        resolve(plan.links[0], 'done')
        lineage = _lineage([batch])
        assert _landable(lineage, 'sha-l1')
        assert _landable(lineage, 'sha-l2')


@pytest.mark.asyncio
class TestOwnerDecided:
    """(e) a vacated entry, or one whose request resolved not-landed, is dead."""

    @pytest.mark.parametrize('status', [InflightStatus.REQUEUED, InflightStatus.DROPPED])
    async def test_a_vacated_entry_is_dead(self, scene: LineageScene, status: InflightStatus) -> None:
        vacated = scene.entry('v', base=MAIN, commit='sha-v', status=status)
        death = _dead(_lineage([vacated]), 'sha-v')
        assert (death.cause, death.request_id) == (
            DeathCause.OWNER_DECIDED, vacated.item.request.request_id,
        )

    @pytest.mark.parametrize('status', ['blocked', 'conflict', 'superseded'])
    async def test_a_request_resolved_not_landed_is_dead(self, scene: LineageScene, status: str) -> None:
        decided = scene.entry('d', base=MAIN, commit='sha-d')
        resolve(decided.item.request, status)
        death = _dead(_lineage([decided]), 'sha-d')
        assert (death.cause, death.detail) == (DeathCause.OWNER_DECIDED, status)

    async def test_a_withdrawn_request_is_dead(self, scene: LineageScene) -> None:
        withdrawn = scene.entry('w', base=MAIN, commit='sha-w')
        withdrawn.item.request.result.cancel()
        death = _dead(_lineage([withdrawn]), 'sha-w')
        assert (death.cause, death.detail) == (DeathCause.OWNER_DECIDED, 'withdrawn')

    async def test_a_landed_request_is_landable(self, scene: LineageScene) -> None:
        landed = scene.entry('l', base=MAIN, commit='sha-l')
        resolve(landed.item.request, 'done')
        assert _landable(_lineage([landed]), 'sha-l')


@pytest.mark.asyncio
class TestDeathBelow:
    """(f) a commit built on a dead one is dead with the nearest death below it."""

    async def test_an_entry_on_a_dead_tip_carries_the_tips_death(self, scene: LineageScene) -> None:
        batch = _batch(scene)
        plan = batch.chain_plan
        assert plan is not None
        plan.links[0].result.cancel()
        upper = scene.entry('u', base='sha-l2', commit='sha-u')
        lineage = _lineage([batch, upper])
        assert _dead(lineage, 'sha-u') == Death('sha-l2', DeathCause.LINK_DECIDED, 'withdrawn', 'mr-l1')

    async def test_two_levels_deep_and_a_built_item(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=red_facts())
        b = scene.entry('b', base='sha-a', commit='sha-b')
        c = scene.entry('c', base='sha-b', commit='sha-c')
        built = scene.item('d', base='sha-c', commit='sha-d')
        lineage = _lineage([a, b, c], [built])
        expected = Death('sha-a', DeathCause.RED, 'red', a.item.request.request_id)
        assert _dead(lineage, 'sha-c') == expected
        assert _dead(lineage, 'sha-d') == expected

    async def test_the_nearest_death_wins(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=red_facts())
        b = scene.entry('b', base='sha-a', commit='sha-b')
        c = scene.entry('c', base='sha-b', commit='sha-c')
        lineage = _lineage([a, b, c], ledger=_ledger(('sha-b', DeadBaseSite.DISPATCH_VOID)))
        assert _dead(lineage, 'sha-c') == Death(
            'sha-b', DeathCause.LEDGER, 'dispatch_void', b.item.request.request_id,
        )

    async def test_a_published_tree_steps_to_its_base_commit(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=red_facts())
        upper_request = scene.request('u')
        tree = scene.own_tree('sha-a', upper_request, 'sha-u')
        upper = scene.entry('u', base='sha-stale', commit='sha-u', request=upper_request, tree=tree)
        assert _dead(_lineage([a, upper]), 'sha-u').commit == 'sha-a'


@pytest.mark.asyncio
class TestNotJudged:
    """(g) trains, docs-lane entries and gate-parked heads are not judged."""

    async def test_each_kind_names_its_reason(self, scene: LineageScene) -> None:
        train = train_entry(scene, 't', base=MAIN, commit='sha-t')
        docs = docs_entry(scene, 'd', base=MAIN, commit='sha-d')
        gated = scene.entry('g', base=MAIN, commit='sha-g', gated=True)
        lineage = _lineage([train, docs, gated])
        assert lineage.landable('sha-t').not_judged is NotJudgedReason.TRAIN
        assert lineage.landable('sha-d').not_judged is NotJudgedReason.DOCS_LANE
        assert lineage.landable('sha-g').not_judged is NotJudgedReason.GATE_PARKED
        for commit in ('sha-t', 'sha-d', 'sha-g'):
            assert lineage.landable(commit).verdict is Verdict.NOT_JUDGED

    async def test_anything_built_on_it_is_not_judged_alike(self, scene: LineageScene) -> None:
        gated = scene.entry('g', base=MAIN, commit='sha-g', gated=True)
        upper = scene.entry('u', base='sha-g', commit='sha-u')
        built = scene.item('b', base='sha-u', commit='sha-b')
        lineage = _lineage([gated, upper], [built])
        assert lineage.landable('sha-u') == Landability(
            Verdict.NOT_JUDGED, death=None, not_judged=NotJudgedReason.GATE_PARKED,
        )
        assert lineage.landable('sha-b').not_judged is NotJudgedReason.GATE_PARKED

    async def test_a_death_below_wins_over_not_judged(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=red_facts())
        train = train_entry(scene, 't', base='sha-a', commit='sha-t')
        upper = scene.entry('u', base='sha-t', commit='sha-u')
        lineage = _lineage([a, train, upper])
        assert _dead(lineage, 'sha-t').commit == 'sha-a'
        assert _dead(lineage, 'sha-u').commit == 'sha-a'


@pytest.mark.asyncio
class TestTermination:
    """(h) a cycle in hand-built bases ends the walk."""

    async def test_a_base_cycle_terminates(self, scene: LineageScene) -> None:
        a = scene.entry('a', base='sha-b', commit='sha-a')
        b = scene.entry('b', base='sha-a', commit='sha-b')
        lineage = _lineage([a, b])
        assert lineage.landable('sha-a').verdict is Verdict.LANDABLE
        assert lineage.landable('sha-b').verdict is Verdict.LANDABLE
