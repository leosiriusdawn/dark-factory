"""What the known-red book makes of an applied culprit scan (task 12442).

plans/rotating-merge-test-schedule-prd.md §6.12 rows 1-2 and §7 row 23, driven
through ``merge_lane/scan_known_red.py``'s public names. Every ``ScanVerdict``
comes from the engine's own ``culprit_scan.attribute`` over ``TreeRun``s built here.
"""
from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _known_red_fakes import BookScene, GatedLoadTables, make_book
from _merge_lane_fakes import FakeClock, RecordingEscalations, TreeAnswer, TreeScanRunner
from _orch_helpers import wait_responsive
from _scan_scene import batch_verdict, red_result
from shared.merge_evidence import Check, CheckKind, Evidence, FailingChecks, VerdictFacts

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Kind
from orchestrator.merge_lane.batch_state import (
    Alone,
    AloneReason,
    BatchState,
    EntryVerdict,
)
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    TreeRun,
    attribute,
)
from orchestrator.merge_lane.known_red import ArmSource, KnownRed
from orchestrator.merge_lane.known_red_arm import arm_confirmed
from orchestrator.merge_lane.ports import escalation_port
from orchestrator.merge_lane.root_control import FileCheck, file_checks_of
from orchestrator.merge_lane.rule_rates import start_rates
from orchestrator.merge_lane.scan_known_red import (
    UNCHANGED,
    ScanBookOutcome,
    ScanRelease,
    released_by_armed_only,
    scan_book_outcome,
)
from orchestrator.merge_lane.scan_lane import ScanProbe, ScanQueue

T = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_t.py::test_t')
U = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_u.py::test_u')
V = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_v.py::test_v')
W = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_w.py')
LINT = Check(kind=CheckKind.LINT, module='orchestrator', test_id=None)
MEMBER = Check(kind=CheckKind.RUN_ALL_MEMBER, module=None, test_id='test_boom.sh')
FAIL, PASS, ERROR = CheckStatus.FAIL, CheckStatus.PASS, CheckStatus.ERROR
RED_MODULES = frozenset({'orchestrator'})
T_FILE = FileCheck(T, 'orchestrator/tests/test_t.py')
MEMBERS = ('S', 'B1', 'B2', 'B3')
ROOT = 'c-root'


def scan_of(
    *checks: Check, complete: bool = True, stacked: bool = False, red_test_modules: frozenset[str] = frozenset(),
    tree_task_ids: frozenset[str] = frozenset(MEMBERS),
) -> ScanInput:
    return ScanInput(
        observation_id='obs-23', root_commit=ROOT, base_commit='c-base' if stacked else ROOT, tip_commit='c-tip',
        members=tuple(ScanMember(request_id=m, tip=f'tip-{m}', own_tree=None) for m in MEMBERS),
        checks=checks, complete=complete, red_test_modules=red_test_modules, tree_task_ids=tree_task_ids,
    )


def run(
    tree: str, statuses: Mapping[Check, CheckStatus], confirm: Mapping[Check, CheckStatus] | None = None,
) -> TreeRun:
    """A tree's run; by default every check that FAILs fails its confirm too."""
    if confirm is None:
        confirm = {check: FAIL for check, status in statuses.items() if status is FAIL}
    return TreeRun(tree=tree, statuses=statuses, confirm=confirm, failure=None, secs=1.0, problem=None)


def scenario_23_runs(
    *, root_confirm: CheckStatus = FAIL, b1: TreeRun | None = None, beside: Check | None = None,
) -> list[TreeRun]:
    """The root fails main's T; the tip fails T and U; B2's own tree fails U twice; the others pass U.

    *beside*: main fails that check too, on the root and the tip."""
    members = {m: run(m, {U: FAIL} if m == 'B2' else {U: PASS}) for m in MEMBERS}
    if b1 is not None:
        members['B1'] = b1
    extra: dict[Check, CheckStatus] = {} if beside is None else {beside: FAIL}
    return [
        run('root', {T: FAIL, U: PASS, **extra}, {T: root_confirm, **extra}),
        run('tip', {T: FAIL, U: FAIL, **extra}),
        *members.values(),
    ]


def armed_only(scan: ScanInput, runs: Sequence[TreeRun], armed: frozenset[Check]) -> frozenset[str]:
    return released_by_armed_only(scan, runs, attribute(scan, runs), armed)


class TestReleasedByArmedOnly:

    def test_scenario_23_the_members_released_only_by_main_s_armed_t_are_armed_only(self) -> None:
        scan, runs = scan_of(T, U), scenario_23_runs()
        verdict = attribute(scan, runs)
        assert verdict.members == {
            'S': MemberVerdict.RELEASED, 'B1': MemberVerdict.RELEASED, 'B2': MemberVerdict.CULPRIT,
            'B3': MemberVerdict.RELEASED,
        }

        assert released_by_armed_only(scan, runs, verdict, frozenset({T})) == {'S', 'B1', 'B3'}

    @pytest.mark.parametrize(('complete', 'expected'), [(True, set(MEMBERS)), (False, set())])
    def test_a_control_failed_scan_on_main_s_armed_check_is_armed_only_when_complete(
        self, complete: bool, expected: set[str],
    ) -> None:
        scan = scan_of(T, complete=complete)
        runs = [run('root', {T: FAIL}), run('tip', {T: FAIL})]
        assert attribute(scan, runs).outcome is ScanOutcome.CONTROL_FAILED

        assert armed_only(scan, runs, frozenset({T})) == expected

    def test_an_ahead_s_check_beside_armed_t_keeps_every_release_counted(self) -> None:
        scan = scan_of(T, U, stacked=True)
        runs = [run('root', {T: FAIL, U: PASS}), run('base', {T: FAIL, U: FAIL}), run('tip', {T: FAIL, U: FAIL})]

        assert armed_only(scan, runs, frozenset({T})) == set()

    def test_a_main_check_left_unarmed_keeps_every_release_counted(self) -> None:
        scan = scan_of(T, V)
        runs = [run('root', {T: FAIL, V: FAIL}), run('tip', {T: FAIL, V: FAIL})]

        assert armed_only(scan, runs, frozenset({T})) == set()

    def test_a_member_unsure_about_the_live_check_stays_counted(self) -> None:
        scan = scan_of(T, U)
        runs = scenario_23_runs(b1=run('B1', {U: FAIL}, {U: PASS}))

        assert armed_only(scan, runs, frozenset({T})) == {'S', 'B3'}

    def test_a_dropped_check_beside_armed_t_implicates_nobody(self) -> None:
        scan = scan_of(T, V)
        runs = [run('root', {T: FAIL, V: PASS}), run('tip', {T: FAIL, V: PASS})]

        assert armed_only(scan, runs, frozenset({T})) == set(MEMBERS)

    def test_an_unresolved_check_beside_armed_t_keeps_every_release_counted(self) -> None:
        scan = scan_of(T, V)
        runs = [run('root', {T: FAIL}), run('tip', {T: FAIL, V: ERROR})]

        assert armed_only(scan, runs, frozenset({T})) == set()

    def test_nothing_armed_is_never_armed_only(self) -> None:
        scan, runs = scan_of(T, U), scenario_23_runs()

        assert armed_only(scan, runs, frozenset()) == set()


class RaisingTables(GatedLoadTables):
    """The book's tables, whose insert raises what the book does not catch."""

    def insert_open(self, entry: KnownRed, **kwargs: Any) -> Any:
        raise RuntimeError('the tables broke')


async def scenario_23_outcome(
    scene: BookScene | None, *, beside: Check | None = None, root_confirm: CheckStatus = FAIL,
    tree_task_ids: frozenset[str] = frozenset(MEMBERS),
):
    checks = (T, U) if beside is None else (T, U, beside)
    scan = scan_of(*checks, red_test_modules=RED_MODULES, tree_task_ids=tree_task_ids)
    runs = scenario_23_runs(beside=beside, root_confirm=root_confirm)
    verdict = attribute(scan, runs)
    outcome = await scan_book_outcome(None if scene is None else scene.book, scan, runs, verdict)
    return outcome, verdict


async def own_t(scene: BookScene, task_id: str) -> None:
    """T open in the book on the root, its fix task *task_id*."""
    await arm_confirmed(scene.book, [T_FILE], ROOT, source=ArmSource.PROBE, fix_task_id=task_id)


@pytest.mark.asyncio
class TestScanBookOutcome:

    async def test_scenario_23_mode_on_arms_main_s_t_from_the_scan_and_leaves_its_releases_uncounted(
        self, tmp_path: Path,
    ) -> None:
        scene = await make_book(tmp_path, mode='on')

        outcome, verdict = await scenario_23_outcome(scene)

        [entry] = scene.book.open()
        assert (entry.check, entry.armed_by, entry.first_red_sha) == (T_FILE, ArmSource.SCAN, ROOT)
        assert [data['source'] for _, data in scene.events('armed')] == ['SCAN']
        assert outcome.armed == {T}
        assert outcome.probes(verdict) is False
        assert outcome.uncounted == {'S', 'B1', 'B3'}
        assert outcome.releases == tuple(
            ScanRelease(request_id=rid, release_count=1, checks=(T_FILE,), first_red_sha=ROOT, root_sha=ROOT)
            for rid in ('S', 'B1', 'B3')
        )

    async def test_a_check_a_member_s_task_owns_is_never_armed_and_every_release_counts(
        self, tmp_path: Path,
    ) -> None:
        scene = await make_book(tmp_path, mode='on')
        await own_t(scene, 'B1')

        outcome, verdict = await scenario_23_outcome(scene)

        assert (outcome.armed, outcome.owned) == (frozenset(), {T})
        assert (outcome.uncounted, outcome.releases) == (frozenset(), ())
        assert outcome.probes(verdict) is False
        [entry] = scene.book.open()
        assert (entry.check, entry.fix_task_id) == (T_FILE, 'B1')

    async def test_a_check_a_built_on_task_owns_is_never_armed(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on')
        await own_t(scene, 'X')

        outcome, verdict = await scenario_23_outcome(scene, tree_task_ids=frozenset({'X', *MEMBERS}))

        assert (outcome.armed, outcome.owned) == (frozenset(), {T})
        assert (outcome.uncounted, outcome.releases) == (frozenset(), ())
        assert outcome.probes(verdict) is False
        [entry] = scene.book.open()
        assert (entry.check, entry.fix_task_id) == (T_FILE, 'X')

    async def test_a_check_owned_by_a_task_outside_the_tree_is_armed_as_before(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on')
        await own_t(scene, '9999')

        outcome, verdict = await scenario_23_outcome(scene)

        assert (outcome.armed, outcome.owned) == ({T}, frozenset())
        assert outcome.uncounted == {'S', 'B1', 'B3'}
        assert outcome.probes(verdict) is False

    async def test_a_check_the_scan_newly_arms_in_a_file_a_member_s_task_owns_is_owned(
        self, tmp_path: Path,
    ) -> None:
        scene = await make_book(tmp_path, mode='on')
        t2 = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_t.py::test_t2')
        await arm_confirmed(
            scene.book, [FileCheck(t2, T_FILE.file)], ROOT, source=ArmSource.PROBE, fix_task_id='B1',
        )

        outcome, _ = await scenario_23_outcome(scene)

        assert {entry.check: entry.fix_task_id for entry in scene.book.open()}[T_FILE] == 'B1'
        assert (outcome.owned, outcome.armed) == ({T}, frozenset())
        assert outcome.uncounted == frozenset()

    async def test_an_owned_check_beside_an_armed_one_keeps_every_release_counted(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on')
        await own_t(scene, 'B1')
        scan = scan_of(T, U, V, red_test_modules=RED_MODULES)
        members = {m: run(m, {V: FAIL} if m == 'B2' else {V: PASS}) for m in MEMBERS}
        runs = [
            run('root', {T: FAIL, U: FAIL, V: PASS}), run('tip', {T: FAIL, U: FAIL, V: FAIL}), *members.values(),
        ]
        verdict = attribute(scan, runs)
        assert verdict.main_failed == (T, U)
        assert armed_only(scan, runs, frozenset({T, U})) == {'S', 'B1', 'B3'}

        outcome = await scan_book_outcome(scene.book, scan, runs, verdict)

        assert (outcome.armed, outcome.owned) == ({U}, {T})
        assert (outcome.uncounted, outcome.releases) == (frozenset(), ())
        assert outcome.probes(verdict) is False

    async def test_a_main_file_that_does_not_collect_and_a_member_s_task_owns_gets_no_probe(
        self, tmp_path: Path,
    ) -> None:
        scene = await make_book(tmp_path, mode='on')
        w_files = file_checks_of((W,), RED_MODULES)
        assert w_files is not None
        [w_file] = w_files
        await arm_confirmed(scene.book, [w_file], ROOT, source=ArmSource.PROBE, fix_task_id='B1')
        scan = scan_of(W, red_test_modules=RED_MODULES)
        runs = [run('root', {W: FAIL}), run('tip', {W: FAIL})]
        verdict = attribute(scan, runs)

        outcome = await scan_book_outcome(scene.book, scan, runs, verdict)

        [entry] = scene.book.open()
        assert (entry.collects, entry.fix_task_id) == (False, 'B1')
        assert (outcome.armed, outcome.owned, outcome.releases) == (frozenset(), {W}, ())
        assert outcome.probes(verdict) is False

    async def test_a_check_the_root_failed_once_is_not_armed_and_the_probe_runs(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on')

        outcome, verdict = await scenario_23_outcome(scene, root_confirm=PASS)

        assert scene.book.open() == ()
        assert outcome == ScanBookOutcome(frozenset(), ())
        assert outcome.probes(verdict) is True

    @pytest.mark.parametrize('beside', [LINT, MEMBER], ids=['lint_leg', 'run_all_member'])
    async def test_an_unmappable_main_check_beside_t_keeps_the_probe_and_the_count(
        self, tmp_path: Path, beside: Check,
    ) -> None:
        scene = await make_book(tmp_path, mode='on')

        outcome, verdict = await scenario_23_outcome(scene, beside=beside)

        assert [entry.check for entry in scene.book.open()] == [T_FILE]
        assert outcome.armed == {T}
        assert outcome.probes(verdict) is True
        assert outcome.uncounted == frozenset()
        assert outcome.releases == ()

    async def test_a_run_all_member_main_fails_is_never_armed(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on')
        scan = scan_of(MEMBER, complete=False)
        runs = [run('root', {MEMBER: FAIL}), run('tip', {MEMBER: FAIL})]
        verdict = attribute(scan, runs)
        assert verdict.main_failed == (MEMBER,)

        outcome = await scan_book_outcome(scene.book, scan, runs, verdict)

        assert scene.book.open() == ()
        assert outcome == ScanBookOutcome(frozenset(), ())
        assert outcome.probes(verdict) is True

    async def test_a_main_file_that_does_not_collect_is_recorded_but_keeps_the_probe_and_the_count(
        self, tmp_path: Path,
    ) -> None:
        scene = await make_book(tmp_path, mode='on')
        scan = scan_of(W, red_test_modules=RED_MODULES)
        runs = [run('root', {W: FAIL}), run('tip', {W: FAIL})]
        verdict = attribute(scan, runs)
        assert verdict.main_failed == (W,)

        outcome = await scan_book_outcome(scene.book, scan, runs, verdict)

        [entry] = scene.book.open()
        assert (entry.check.test_id, entry.collects, entry.armed_by) == (W.test_id, False, ArmSource.SCAN)
        assert outcome == UNCHANGED
        assert outcome.probes(verdict) is True

    async def test_past_the_release_cap_the_release_is_counted(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on', release_cap=1)
        for rid in MEMBERS:
            await scene.book.note_release(rid)

        outcome, _ = await scenario_23_outcome(scene)

        assert outcome.armed == {T}
        assert outcome.uncounted == frozenset()
        assert outcome.releases == ()

    @pytest.mark.parametrize('mode', ['off', 'log', None], ids=['off', 'log', 'no_book'])
    async def test_every_other_mode_leaves_the_scan_unchanged(self, tmp_path: Path, mode: str | None) -> None:
        scene = await make_book(tmp_path, mode=mode or 'on')

        outcome, verdict = await scenario_23_outcome(None if mode is None else scene)

        assert outcome is UNCHANGED
        assert scene.book.open() == ()
        assert scene.events() == []
        assert outcome.probes(verdict) is True

    async def test_a_book_that_raises_leaves_the_scan_unchanged(self, tmp_path: Path) -> None:
        scene = await make_book(tmp_path, mode='on')
        await scene.reopen(RaisingTables(scene.store))

        outcome, verdict = await scenario_23_outcome(scene)

        assert outcome is UNCHANGED
        assert outcome.probes(verdict) is True


# ---------------------------------------------------------------------------
# The scan queue applies a scan through the book
# ---------------------------------------------------------------------------

_LANE_ROOT = 'root'
_SCENARIO_23_TREES = {
    'root': TreeAnswer(statuses={T: FAIL}),
    'tip': TreeAnswer(statuses={T: FAIL, U: FAIL}),
    'B2': TreeAnswer(statuses={U: FAIL}),
}
_PASSING = TreeAnswer(statuses={})


def _red_batch(observation_id: str) -> EntryVerdict:
    """The four own members S, B1, B2, B3 verified red on T and U, the module's test leg red."""
    return batch_verdict(
        MEMBERS,
        facts=VerdictFacts(
            evidence=Evidence.RED, no_evidence=None, failing=FailingChecks(checks=(T, U), complete=True, blocker=None),
            duration_secs=60.0, host='local',
        ),
        result=red_result(str(T.test_id), str(U.test_id)),
        observation_id=observation_id,
    )


class QueueScene:
    """A ScanQueue over a real BatchState on an EventStore, answering scenario 23's trees, with a book."""

    def __init__(self, tmp_path: Path, book: BookScene) -> None:
        self.book = book
        self.store = EventStore(tmp_path / 'events.db', 'run-a')
        self.settings = MergeEvidenceConfig(scan='on')
        escalations = escalation_port(RecordingEscalations())
        self.state = BatchState(store=self.store, escalations=escalations, settings=self.settings, now=lambda: 0.0)
        self.runner = TreeScanRunner(lambda tree, files, checks: _SCENARIO_23_TREES.get(tree, _PASSING))
        self.probes: list[ScanProbe] = []
        self.woken = asyncio.Event()
        self.wakes = 0
        self.queue = ScanQueue(
            batch_state=self.state, runner=self.runner, settings=self.settings,
            rates=lambda: start_rates(self.settings), event_store=self.store, escalations=escalations,
            clock=FakeClock(), wake=self._wake, spawn_probe=self.probes.append, background_tasks=set(),
            known_red_book=lambda: self.book.book,
        )

    def _wake(self) -> None:
        self.wakes += 1
        self.woken.set()

    async def scanned(self, observation_id: str) -> None:
        """Note scenario 23's red batch under *observation_id* and wait until its scan is applied."""
        target = self.wakes + 1
        assert self.queue.note_verdict(_red_batch(observation_id))

        async def until() -> None:
            while self.wakes < target:
                self.woken.clear()
                await self.woken.wait()
        await wait_responsive(until(), label=f'scan {observation_id} applied')

    def rows(self, event_type: EventType) -> list[dict[str, Any]]:
        return [r['data'] for r in self.store.fetch_events_after([event_type], 0, 1000)]

    def scan_applied_rows(self) -> list[dict[str, Any]]:
        return [row for row in self.rows(EventType.merge_batch_state) if row['change'] == 'scan_applied']


@pytest_asyncio.fixture
async def queue_scene(tmp_path: Path, request: pytest.FixtureRequest) -> AsyncIterator[QueueScene]:
    mode = getattr(request, 'param', 'on')
    scene = QueueScene(tmp_path / 'queue', await make_book(tmp_path / 'book', mode=mode))
    scene.queue.start()
    yield scene
    await scene.queue.stop()


@pytest.mark.asyncio
class TestTheQueueAppliesAScanThroughTheBook:

    async def test_scenario_23_the_root_s_main_check_arms_the_book_with_no_probe_and_the_release_is_not_counted(
        self, queue_scene: QueueScene,
    ) -> None:
        await queue_scene.scanned('obs-1')

        [entry] = queue_scene.book.book.open()
        assert (entry.check, entry.armed_by) == (T_FILE, ArmSource.SCAN)
        assert queue_scene.probes == []
        assert [row['probe'] for row in queue_scene.rows(EventType.merge_scan)] == [False]
        assert set(queue_scene.state.pending_convictions()) == {'B2'}
        for rid in ('S', 'B1', 'B3'):
            assert queue_scene.state.alone_reason(rid) is None
            assert queue_scene.state.kind(rid, f't{rid}') is Kind.NEW
        assert [row['uncounted_releases'] for row in queue_scene.scan_applied_rows()] == [['B1', 'B3', 'S']]
        assert queue_scene.rows(EventType.merge_main_red_release) == [
            {
                'request_id': rid, 'task_id': None,
                'checks': [{'file': T_FILE.file, 'test_id': T.test_id}], 'checks_overflow': 0,
                'first_red_sha': _LANE_ROOT, 'root_sha': _LANE_ROOT, 'source': 'SCAN', 'release_count': 1,
            }
            for rid in ('S', 'B1', 'B3')
        ]

    async def test_the_same_red_batch_scanned_again_still_sends_nobody_alone(self, queue_scene: QueueScene) -> None:
        await queue_scene.scanned('obs-1')
        await queue_scene.scanned('obs-2')

        assert {rid: queue_scene.state.alone_reason(rid) for rid in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'),
        )
        assert [row['uncounted_releases'] for row in queue_scene.scan_applied_rows()] == [['B1', 'B3', 'S']] * 2
        assert [
            (row['request_id'], row['release_count']) for row in queue_scene.rows(EventType.merge_main_red_release)
        ] == [('S', 1), ('B1', 1), ('B3', 1), ('S', 2), ('B1', 2), ('B3', 2)]

    async def test_past_the_release_cap_the_counted_rule_sends_the_released_alone(
        self, queue_scene: QueueScene,
    ) -> None:
        for observation_id in ('obs-1', 'obs-2', 'obs-3'):
            await queue_scene.scanned(observation_id)
        assert queue_scene.scan_applied_rows()[-1]['uncounted_releases'] == []
        assert {rid: queue_scene.state.alone_reason(rid) for rid in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'),
        )

        await queue_scene.scanned('obs-4')

        twice = Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)
        assert {rid: queue_scene.state.alone_reason(rid) for rid in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'), twice,
        )
        assert len(queue_scene.rows(EventType.merge_main_red_release)) == 6

    async def test_scenario_46_a_red_batch_holding_t_s_fix_task_probes_nothing_and_counts_each_release(
        self, queue_scene: QueueScene,
    ) -> None:
        await arm_confirmed(queue_scene.book.book, [T_FILE], _LANE_ROOT, source=ArmSource.PROBE, fix_task_id='B1')

        await queue_scene.scanned('obs-1')
        await queue_scene.scanned('obs-2')

        assert queue_scene.probes == []
        assert [row['probe'] for row in queue_scene.rows(EventType.merge_scan)] == [False, False]
        assert [row['uncounted_releases'] for row in queue_scene.scan_applied_rows()] == [[], []]
        assert queue_scene.rows(EventType.merge_main_red_release) == []
        twice = Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)
        assert {rid: queue_scene.state.alone_reason(rid) for rid in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'), twice,
        )

    @pytest.mark.parametrize('queue_scene', ['off', 'log'], indirect=True)
    async def test_every_other_mode_spawns_the_probe_and_arms_nothing(self, queue_scene: QueueScene) -> None:
        await queue_scene.scanned('obs-1')

        assert [probe.owner.task_id for probe in queue_scene.probes] == ['S']
        assert [row['probe'] for row in queue_scene.rows(EventType.merge_scan)] == [True]
        assert queue_scene.book.book.open() == ()
        assert queue_scene.rows(EventType.merge_main_red_release) == []

    @pytest.mark.parametrize('queue_scene', ['off', 'log'], indirect=True)
    async def test_every_other_mode_counts_each_release(self, queue_scene: QueueScene) -> None:
        await queue_scene.scanned('obs-1')
        await queue_scene.scanned('obs-2')

        twice = Alone(reason=AloneReason.RELEASED_TWICE, red_set=None)
        assert {rid: queue_scene.state.alone_reason(rid) for rid in ('S', 'B1', 'B3')} == dict.fromkeys(
            ('S', 'B1', 'B3'), twice,
        )
