"""Whether a base can still land, judged from recorded commits (task 13293).

``Lineage`` is the pure judge behind the lineage shadow: built per call from
the frontier, the built items, main and the dead-base ledger, it says whether
a commit is landable, dead (and of which cause) or not judged
(plans/merge-lane-verify-base-class-2026-12-08.md §5 "The invariant the lane
lacks").
"""

from __future__ import annotations

import random
from pathlib import Path

import pytest
from _lineage_scene import (
    MAIN,
    Decided,
    LineageScene,
    Link,
    docs_entry,
    no_evidence_facts,
    pass_facts,
    red_facts,
    resolve,
    train_entry,
)
from _merge_lane_fakes import VerifyTasks, lane_scene_config
from _merge_lane_fakes import verifies as verifies
from shared.merge_evidence import NoEvidence

from orchestrator.config import GitConfig
from orchestrator.merge_lane import contained_entries, remerge_base, tested_tree
from orchestrator.merge_lane.dead_base_ledger import (
    DeadBaseKiller,
    DeadBaseLedger,
    DeadBaseSite,
)
from orchestrator.merge_lane.lineage import (
    Death,
    DeathCause,
    Dependent,
    Landability,
    Lineage,
    NotJudgedReason,
    TipJudgement,
    Verdict,
)
from orchestrator.merge_lane.pipeline_items import (
    InflightEntry,
    InflightStatus,
    RealMergeItem,
    RemergeBase,
)
from orchestrator.merge_lane.remerge_base import entry_bases, entry_successor_base
from orchestrator.merge_verify_facts import RemergeReason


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

    async def test_a_trivial_pass_is_landable(self, scene: LineageScene) -> None:
        """verify.py's trivial pass publishes Evidence.NONE/TRIVIAL; it passed, so nothing died."""
        trivial = scene.chained(
            't', base=MAIN, commit='sha-t', links=[Link('l1', 'sha-l1')],
            verdict=no_evidence_facts(NoEvidence.TRIVIAL),
        )
        upper = scene.entry('u', base='sha-l1', commit='sha-u')
        lineage = _lineage([trivial, upper])
        for commit in ('sha-t', 'sha-l1', 'sha-u'):
            assert lineage.landable(commit) == Landability(Verdict.LANDABLE), commit
        assert lineage.deaths() == {}

    @pytest.mark.parametrize('kind', [NoEvidence.TIMED_OUT, NoEvidence.INFRA, NoEvidence.SKIPPED])
    async def test_a_verify_with_no_evidence_is_not_a_red_death(
        self, scene: LineageScene, kind: NoEvidence,
    ) -> None:
        """Only Evidence.RED kills: a verdict the lane gives up on reaches the ledger instead."""
        unknown = scene.entry('n', base=MAIN, commit='sha-n', verdict=no_evidence_facts(kind))
        lineage = _lineage([unknown])
        assert _landable(lineage, 'sha-n')
        assert lineage.deaths() == {}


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
    async def test_a_request_resolved_not_landed_is_dead(self, scene: LineageScene, status: Decided) -> None:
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
    """(g) trains and gate-parked heads are not judged."""

    async def test_each_kind_names_its_reason(self, scene: LineageScene) -> None:
        train = train_entry(scene, 't', base=MAIN, commit='sha-t')
        gated = scene.entry('g', base=MAIN, commit='sha-g', gated=True)
        lineage = _lineage([train, gated])
        assert lineage.landable('sha-t').not_judged is NotJudgedReason.TRAIN
        assert lineage.landable('sha-g').not_judged is NotJudgedReason.GATE_PARKED
        for commit in ('sha-t', 'sha-g'):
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
class TestDocsRider:
    """A docs-lane request riding the code pipeline is judged like any member."""

    async def test_it_and_what_is_built_on_it_are_landable(self, scene: LineageScene) -> None:
        docs = docs_entry(scene, 'd', base=MAIN, commit='sha-d')
        built = scene.item('b', base='sha-d', commit='sha-b')
        lineage = _lineage([docs], [built])
        assert lineage.landable('sha-d').verdict is Verdict.LANDABLE
        assert lineage.landable('sha-b').verdict is Verdict.LANDABLE
        assert lineage.live_tip() == TipJudgement('sha-d', docs.item.request.request_id, None)

    async def test_a_death_below_it_reaches_what_is_built_on_it(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a', verdict=red_facts())
        docs = docs_entry(scene, 'd', base='sha-a', commit='sha-d')
        upper = scene.entry('u', base='sha-d', commit='sha-u')
        lineage = _lineage([a, docs, upper])
        assert _dead(lineage, 'sha-d').commit == 'sha-a'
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


@pytest.mark.asyncio
class TestLiveTip:
    """live_tip(): the newest entry whose successor base is landable."""

    async def test_it_names_an_entry_today_refuses_positionally(self, scene: LineageScene) -> None:
        ledger = _ledger(('sha-dead', DeadBaseSite.CHAIN_RELEASED))
        older = scene.entry('o', base='sha-dead', commit='sha-o')
        newer = scene.entry('n', base=MAIN, commit='sha-n')
        frontier = [older, newer]
        assert _lineage(frontier, ledger=ledger).live_tip() == TipJudgement(
            tip='sha-n', owner_request_id=newer.item.request.request_id, not_judged=None,
        )
        today = remerge_base.choose_remerge_base(MAIN, ledger, frontier, permit_available=True)
        assert today == RemergeBase(None, RemergeReason.TIP_DEAD)

    async def test_a_base_on_main_ends_the_walk(self, scene: LineageScene) -> None:
        older = scene.entry('o', base=MAIN, commit='sha-o')
        landed = scene.entry('l', base='sha-o', commit=MAIN)
        assert _lineage([older, landed]).live_tip() == TipJudgement(None, None, None)

    async def test_an_empty_frontier_has_no_tip(self) -> None:
        assert _lineage([]).live_tip() == TipJudgement(None, None, None)

    async def test_a_not_judged_newest_entry_is_not_judged(self, scene: LineageScene) -> None:
        older = scene.entry('o', base=MAIN, commit='sha-o')
        train = train_entry(scene, 't', base='sha-o', commit='sha-t')
        assert _lineage([older, train]).live_tip() == TipJudgement(
            None, None, NotJudgedReason.TRAIN, unjudged_base='sha-t',
        )

    async def test_a_decided_link_skips_its_entry_for_the_next_older(self, scene: LineageScene) -> None:
        older = scene.entry('o', base=MAIN, commit='sha-o')
        batch = scene.chained(
            'b', base='sha-o', commit='sha-b', links=[Link('l1', 'sha-l1', 'mr-l1')],
        )
        plan = batch.chain_plan
        assert plan is not None
        plan.links[0].result.cancel()
        assert _lineage([older, batch]).live_tip() == TipJudgement(
            'sha-o', older.item.request.request_id, None,
        )


def _ids(dependents: tuple[Dependent, ...]) -> set[str]:
    return {d.request_id for d in dependents}


@pytest.mark.asyncio
class TestDependents:
    """dependents(commit): every entry and built item whose tree holds the commit."""

    async def test_a_tree_with_the_commit_built_on_is_listed(self, scene: LineageScene) -> None:
        batch = _batch(scene)
        assert batch.tree is not None
        upper_request = scene.request('u')
        tree = scene.resolved_tree('sha-l2', upper_request, 'sha-u', [batch.tree])
        upper = scene.entry('u', base='sha-l2', commit='sha-u', request=upper_request, tree=tree, started_at=5.0)
        lineage = _lineage([batch, upper])
        assert lineage.dependents('sha-l1') == (
            Dependent(upper_request.request_id, 'u', running=True, started_at=5.0),
        )

    async def test_a_tree_less_entry_on_the_base_chain_is_listed(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        b = scene.entry('b', base='sha-a', commit='sha-b')
        c = scene.entry('c', base='sha-b', commit='sha-c')
        lineage = _lineage([a, b, c])
        assert _ids(lineage.dependents('sha-a')) == {
            b.item.request.request_id, c.item.request.request_id,
        }

    async def test_a_built_item_is_listed_not_running(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        built = scene.item('d', base='sha-a', commit='sha-d')
        assert _lineage([a], [built]).dependents('sha-a') == (
            Dependent(built.request.request_id, 'd', running=False, started_at=None),
        )

    async def test_the_owner_is_never_listed(self, scene: LineageScene) -> None:
        batch = _batch(scene)
        lineage = _lineage([batch])
        assert lineage.dependents('sha-own') == ()
        assert lineage.dependents('sha-l2') == ()

    async def test_running_is_a_pending_verify(self, scene: LineageScene) -> None:
        a = scene.entry('a', base=MAIN, commit='sha-a')
        pending = scene.entry('p', base='sha-a', commit='sha-p')
        finished = scene.entry('f', base='sha-a', commit='sha-f', verify=await scene.verifies.raised())
        idle = scene.entry('i', base='sha-a', commit='sha-i', running=False)
        running = {d.request_id: d.running for d in _lineage([a, pending, finished, idle]).dependents('sha-a')}
        assert running == {
            pending.item.request.request_id: True,
            finished.item.request.request_id: False,
            idle.item.request.request_id: False,
        }


_FRONTIERS = 200


def _random_frontier(
    rng: random.Random, scene: LineageScene, n: int,
) -> tuple[list[InflightEntry], DeadBaseLedger]:
    """3-8 entries, each on main or an earlier entry's successor base; some chained with a resolved tree."""
    entries: list[InflightEntry] = []
    trees: list[tested_tree.TestedTree] = []
    for i in range(rng.randint(3, 8)):
        bases = [MAIN, *(b for b in map(entry_successor_base, entries) if b is not None)]
        base = rng.choice(bases)
        commit = f'sha-{n}-{i}'
        verdict = red_facts() if rng.random() < 0.15 else None
        if rng.random() < 0.5:
            links = [Link(f'l{n}-{i}-{k}', f'{commit}-l{k}') for k in range(rng.randint(1, 3))]
            entry = scene.chained(
                f't{n}-{i}', base=base, commit=commit, links=links, live_trees=trees,
                verdict=verdict, running=rng.random() < 0.8,
            )
            _decide_links(rng, entry)
        else:
            request = scene.request(f't{n}-{i}')
            tree = scene.resolved_tree(base, request, commit, trees) if rng.random() < 0.5 else None
            entry = scene.entry(
                f't{n}-{i}', base=base, commit=commit, request=request, tree=tree,
                verdict=verdict, running=rng.random() < 0.8,
            )
        if entry.tree is not None:
            trees.append(entry.tree)
        entries.append(entry)
    commits = [c for e in entries for c in entry_bases(e)]
    killed = rng.sample(commits, k=rng.randint(0, min(2, len(commits))))
    return entries, _ledger(*((c, DeadBaseSite.HEAD_FAILED) for c in killed))


def _decide_links(rng: random.Random, entry: InflightEntry) -> None:
    plan = entry.chain_plan
    assert plan is not None
    for link in plan.links:
        roll = rng.random()
        if roll < 0.1:
            link.result.cancel()
        elif roll < 0.2:
            resolve(link, rng.choice(['blocked', 'done']))


def _own_commits(entry: InflightEntry) -> list[str]:
    assert entry.tree is not None
    return [m.merge_commit for m in entry.tree.own_members]


@pytest.mark.asyncio
class TestProperties:
    """P1-P3 over 200 seeded frontiers."""

    async def test_p1_members_before_the_first_dead_one_stay_landable(self, scene: LineageScene) -> None:
        rng = random.Random(13293)
        checked = 0
        for n in range(_FRONTIERS):
            entries, ledger = _random_frontier(rng, scene, n)
            lineage = _lineage(entries, ledger=ledger)
            for entry in entries:
                if entry.tree is None or lineage.landable(entry.tree.base_commit).verdict is not Verdict.LANDABLE:
                    continue
                verdicts = [lineage.landable(c).verdict for c in _own_commits(entry)]
                if Verdict.DEAD not in verdicts:
                    continue
                first = verdicts.index(Verdict.DEAD)
                assert verdicts[:first] == [Verdict.LANDABLE] * first, (n, entry.item.request.task_id)
                assert set(verdicts[first:]) == {Verdict.DEAD}
                checked += first > 0
        assert checked > 0

    async def test_p2_an_entry_on_main_with_no_death_of_its_own_is_landable(
        self, scene: LineageScene,
    ) -> None:
        rng = random.Random(13294)
        checked = 0
        for n in range(_FRONTIERS):
            entries, ledger = _random_frontier(rng, scene, n)
            lineage = _lineage(entries, ledger=ledger)
            dead = lineage.deaths()
            for entry in entries:
                base = entry.tree.base_commit if entry.tree is not None else entry.item.base_sha
                commits = sorted(entry_bases(entry))
                if base != MAIN or any(c in dead for c in commits):
                    continue
                assert all(_landable(lineage, c) for c in commits), (n, entry.item.request.task_id)
                checked += 1
        assert checked > 0

    async def test_p3_dependents_is_the_inverse_of_containment(self, scene: LineageScene) -> None:
        rng = random.Random(13295)
        for n in range(_FRONTIERS):
            entries, ledger = _random_frontier(rng, scene, n)
            lineage = _lineage(entries, ledger=ledger)
            universe = {c for e in entries for c in (*entry_bases(e), *_tree_commits(e))}
            for commit in universe:
                listed = _ids(lineage.dependents(commit))
                for entry in entries:
                    rid = entry.item.request.request_id
                    assert (rid in listed) == _contains(entry, commit, entries), (n, rid, commit)
            for i, entry in enumerate(entries):
                if entry.tree is None:
                    continue
                for ahead in contained_entries.contained_entries(entry.tree, entries[:i]):
                    base = entry_successor_base(ahead)
                    assert base is not None
                    assert entry.item.request.request_id in _ids(lineage.dependents(base))


def _tree_commits(entry: InflightEntry) -> list[str]:
    return [] if entry.tree is None else [m.merge_commit for m in entry.tree.members]


def _contains(entry: InflightEntry, commit: str, entries: list[InflightEntry]) -> bool:
    """The oracle: the tree's built-on commits when it is root-resolved, else the recorded base chain."""
    tree = entry.tree
    if commit in _owned(entry):
        return False
    if tree is not None and tree.root_commit is not None:
        return commit in contained_entries.built_on_commits(tree)
    return remerge_base.tree_contains(entry.item.base_sha, commit, entries)


def _owned(entry: InflightEntry) -> set[str]:
    own = {m.merge_commit for m in entry.tree.own_members} if entry.tree is not None else set()
    return own | set(entry_bases(entry))
