"""The lane's culprit-scan queue: which red batch is scanned, how a scan's verdict is applied (task 11052).

plans/merge-pool-batches-prd.md 6.4 and section 7 rows 5-20, 24-28. Driven
through ``merge_lane/scan_lane.py``'s public names: a ``ScanQueue`` over a
real ``BatchState`` on an ``EventStore``, the ``TreeScanRunner`` fake
answering each tree by name, a ``FakeClock``, and recording wake and probe
callables.
"""
from __future__ import annotations

import asyncio
import dataclasses
import errno
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _culprit_scan_repo import init_scan_repo, probe_id, scan_worktrees, write_project_config
from _merge_lane_fakes import FakeClock, RecordingEscalations, TreeAnswer, TreeScanRunner
from _orch_helpers import make_placeholder_future, wait_responsive
from shared.merge_evidence import (
    Check,
    CheckKind,
    Evidence,
    FailingChecks,
    MergeEvidenceDecodeError,
    NoEvidence,
    ScanBlocker,
    VerdictFacts,
)

from orchestrator.config import GitConfig, OrchestratorConfig, load_config
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_evidence_config import MergeEvidenceConfig, ScanMode
from orchestrator.merge_lane.batch_rule import Kind, Rates
from orchestrator.merge_lane.batch_state import (
    Alone,
    AloneReason,
    BatchState,
    EntryVerdict,
    MemberTip,
)
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanMember,
    TreeProblem,
)
from orchestrator.merge_lane.ports import escalation_port
from orchestrator.merge_lane.rule_rates import start_rates
from orchestrator.merge_lane.scan_lane import (
    AUTO_OFF_TASK_ID,
    ESCALATION_TASK_ID,
    UNSETTLED_STREAK,
    AbandonReason,
    CulpritScanRunner,
    ScanEnd,
    ScanProbe,
    ScanQueue,
    ScanTreeRecord,
    read_merge_scan,
)
from orchestrator.merge_lane.tested_tree import TestedTree, TreeMember
from orchestrator.merge_lane.types import MergeRequest, QueuedBranch
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory

pytestmark = pytest.mark.asyncio

_NOW = 1_800_000_000.0
T = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_t.py::test_t')
U = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_u.py::test_u')
FAIL, PASS, ABSENT, ERROR = CheckStatus.FAIL, CheckStatus.PASS, CheckStatus.ABSENT, CheckStatus.ERROR
_OWN = ('S', 'B1', 'B2', 'B3')
_RED_RESULT = VerifyResult(
    passed=False, test_output='FAILED tests/test_t.py::test_t', lint_output='', type_output='',
    summary='pytest failed', cause_hint='test_t', category='test_failure',
)


def _tip(rid: str) -> str:
    return f't{rid}'


def _red(*checks: Check, complete: bool = True, blocker: ScanBlocker | None = None) -> VerdictFacts:
    return VerdictFacts(
        evidence=Evidence.RED, no_evidence=None,
        failing=FailingChecks(checks=checks or (T,), complete=complete, blocker=blocker),
        duration_secs=60.0, host='local',
    )


def _tree(own: tuple[str, ...], *, stacked: bool = False, root: str | None = 'root') -> TestedTree:
    built_on = (TreeMember('X', 'X', 'mX', 'tX', False),) if stacked else ()
    members = tuple(TreeMember(rid, rid, f'm{rid}', _tip(rid), True) for rid in own)
    return TestedTree(base_commit='mX' if stacked else 'root', root_commit=root, members=(*built_on, *members))


def _owner() -> MergeRequest:
    config = OrchestratorConfig(
        project_root=Path('/nonexistent'), max_concurrent_tasks=1,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
    )
    return MergeRequest(
        task_id='S', branch=QueuedBranch.parse('task/S', 'task/'), worktree=Path('/nonexistent/wt'), pre_rebased=False,
        task_files=None, module_configs=[], config=config, result=make_placeholder_future(), lane='normal',
    )


def entry_verdict(
    own: tuple[str, ...] = _OWN,
    *,
    observation_id: str = 'obs1',
    passed: bool = False,
    facts: VerdictFacts | None = None,
    tree: TestedTree | None = None,
) -> EntryVerdict:
    return EntryVerdict(
        members=tuple(MemberTip(rid, _tip(rid)) for rid in own),
        passed=passed,
        facts=_red() if facts is None and not passed else facts,
        observation_id=observation_id,
        tree=_tree(own) if tree is None else tree,
        result=None if passed else _RED_RESULT,
        owner=_owner(),
        origin_is_local=False,
    )


class ByTree:
    """A ScanAnswer from per-tree statuses; a tree not named passes every check. Records each tree asked."""

    def __init__(self, answers: Mapping[str, Mapping[Check, CheckStatus] | TreeAnswer]) -> None:
        self.answers = answers
        self.asked: list[str] = []

    def __call__(self, name: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
        self.asked.append(name)
        said = self.answers.get(name, {})
        return said if isinstance(said, TreeAnswer) else TreeAnswer(statuses=said)


class Scene:
    def __init__(
        self,
        tmp_path: Path,
        answer: Callable[..., TreeAnswer],
        *,
        spawn_probe: Callable[[ScanProbe], None] | None = None,
        store: EventStore | None = None,
        **settings: Any,
    ) -> None:
        self.store = EventStore(tmp_path / 'events.db', 'run-a') if store is None else store
        self.escalations = RecordingEscalations()
        self.settings = MergeEvidenceConfig(**{'scan': 'on', **settings})
        self.rates: Rates = start_rates(self.settings)
        self.state = BatchState(
            store=self.store, escalations=escalation_port(self.escalations), settings=self.settings,
            now=lambda: _NOW,
        )
        self.runner = TreeScanRunner(answer)
        self.clock = FakeClock()
        self.woken = asyncio.Event()
        self.wakes = 0
        self.probes: list[ScanProbe] = []
        self.spawn_probe = self.probes.append if spawn_probe is None else spawn_probe
        self.background: set[asyncio.Task[Any]] = set()
        self.queue = self.make_queue(self.state, self.runner)

    def make_queue(self, state: BatchState, runner: TreeScanRunner | None) -> ScanQueue:
        return ScanQueue(
            batch_state=state,
            runner=runner,
            settings=self.settings,
            rates=lambda: self.rates,
            event_store=self.store,
            escalations=escalation_port(self.escalations),
            clock=self.clock,
            wake=self._wake,
            spawn_probe=self.spawn_probe,
            background_tasks=self.background,
        )

    def _wake(self) -> None:
        self.wakes += 1
        self.woken.set()

    async def wakes_reach(self, times: int) -> None:
        """Wait until the queue has woken the merger *times* times in all."""
        async def until() -> None:
            while self.wakes < times:
                self.woken.clear()
                await self.woken.wait()
        await wait_responsive(until(), label=f'the scan queue to wake the merger {times} times')

    async def scanned(self, verdict: EntryVerdict) -> None:
        """Note *verdict*, which must begin a scan, and wait for the scan to be applied or abandoned."""
        target = self.wakes + 1
        self.queue.note_verdict(verdict)
        assert verdict.observation_id in {s.observation_id for s in self.state.open_scans()}
        await self.wakes_reach(target)

    def scan_rows(self) -> list[dict[str, Any]]:
        return [r['data'] for r in self.store.fetch_events_after([EventType.merge_scan], 0, 1000)]

    def where(self, rid: str) -> str:
        """Where *rid* stands after a scan: convicted, alone:<reason>, cleared, in_scan or new."""
        if rid in self.state.pending_convictions():
            return 'convicted'
        alone = self.state.alone_reason(rid)
        if alone is not None:
            return f'alone:{alone.reason.value}'
        if self.state.kind(rid, _tip(rid)) is Kind.CLEARED:
            return 'cleared'
        return 'in_scan' if self.state.in_scan(rid) else 'new'


@pytest_asyncio.fixture
async def make_scene(tmp_path: Path) -> AsyncIterator[Callable[..., Scene]]:
    scenes: list[Scene] = []

    def build(
        answers: Mapping[str, Any] | Callable[..., TreeAnswer] | None = None,
        *,
        spawn_probe: Callable[[ScanProbe], None] | None = None,
        store: EventStore | None = None,
        **settings: Any,
    ) -> Scene:
        answer = answers if callable(answers) else ByTree(answers or {})
        scene = Scene(tmp_path / f's{len(scenes)}', answer, spawn_probe=spawn_probe, store=store, **settings)
        scenes.append(scene)
        scene.queue.start()
        return scene

    yield build
    for scene in scenes:
        if scene.runner.hold is not None:
            scene.runner.hold.set()
        await scene.queue.stop()


class TestScanning:

    @pytest.mark.parametrize(('mode', 'scanning'), [('off', False), ('on', True), ('auto', True)])
    async def test_scanning_follows_the_scan_mode(
        self, make_scene: Callable[..., Scene], mode: ScanMode, scanning: bool,
    ) -> None:
        scene = make_scene(scan=mode)

        assert scene.queue.scanning is scanning

    async def test_no_runner_scans_nothing(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene()

        assert scene.make_queue(scene.state, None).scanning is False

    async def test_a_scan_mode_change_is_read_when_it_acts(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene()

        scene.settings.scan = 'off'

        assert scene.queue.scanning is False

    @pytest.mark.parametrize(('tree_cost', 'scanning'), [(0.4, True), (0.41, False)])
    async def test_auto_scans_while_a_tree_costs_at_most_the_max(
        self, make_scene: Callable[..., Scene], tree_cost: float, scanning: bool,
    ) -> None:
        scene = make_scene(scan='auto', scan_max_tree_cost=0.4)

        scene.rates = dataclasses.replace(scene.rates, scan_tree_cost=tree_cost)

        assert scene.queue.scanning is scanning

    async def test_on_scans_whatever_a_tree_costs(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(scan='on')

        scene.rates = dataclasses.replace(scene.rates, scan_tree_cost=5.0)

        assert scene.queue.scanning is True


class ProbeRaisesEscalations(RecordingEscalations):
    """An escalation queue whose open-L1 probe fails."""

    def has_open_l1(self, task_id: str, *, category: str | None = None) -> bool:
        raise OSError(errno.EIO, 'escalation store unreadable')


class TestAutoOffByCost:

    def _expensive(self, scene: Scene) -> None:
        counts = dataclasses.replace(scene.rates.n, scan_tree_cost=25)
        scene.rates = dataclasses.replace(scene.rates, scan_tree_cost=0.55, n=counts)

    def _l1s(self, scene: Scene) -> list[Any]:
        return [e for e in scene.escalations.filed if e.level == 1]

    async def test_a_red_batch_takes_the_fallback_and_files_one_l1(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(scan='auto', scan_max_tree_cost=0.4)
        self._expensive(scene)

        began = scene.queue.note_verdict(entry_verdict(observation_id='obs1'))

        assert began is False
        assert scene.state.open_scans() == ()
        assert tuple(scene.where(rid) for rid in _OWN) == ('alone:unscannable',) * 4
        [l1] = self._l1s(scene)
        assert (l1.task_id, l1.category, l1.severity) == (AUTO_OFF_TASK_ID, 'infra_issue', 'blocking')
        assert '0.55' in l1.summary
        assert '0.4' in l1.summary
        assert '25' in l1.summary
        assert 'reload_config' in l1.suggested_action

    async def test_an_open_l1_is_not_filed_again(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(scan='auto')
        self._expensive(scene)
        scene.queue.note_verdict(entry_verdict(('A1', 'A2'), observation_id='obs1'))
        scene.escalations.open_it()

        scene.queue.note_verdict(entry_verdict(('B1', 'B2'), observation_id='obs2'))
        assert len(self._l1s(scene)) == 1

        scene.escalations.open_l1 = False
        scene.queue.note_verdict(entry_verdict(('C1', 'C2'), observation_id='obs3'))
        assert len(self._l1s(scene)) == 2

    async def test_on_with_an_expensive_tree_files_nothing(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'tip': {T: FAIL}}, scan='on')
        self._expensive(scene)

        await scene.scanned(entry_verdict(observation_id='obs1'))

        assert self._l1s(scene) == []

    async def test_auto_with_no_runner_files_nothing(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(scan='auto')
        self._expensive(scene)
        queue = scene.make_queue(scene.state, None)

        queue.note_verdict(entry_verdict(observation_id='obs1'))

        assert self._l1s(scene) == []
        assert tuple(scene.where(rid) for rid in _OWN) == ('alone:unscannable',) * 4

    async def test_a_probe_that_raises_still_settles_the_red_batch(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(scan='auto')
        self._expensive(scene)
        await scene.queue.stop()
        scene.escalations = ProbeRaisesEscalations()
        scene.queue = scene.make_queue(scene.state, scene.runner)
        scene.queue.start()

        began = scene.queue.note_verdict(entry_verdict(observation_id='obs1'))

        assert began is False
        assert tuple(scene.where(rid) for rid in _OWN) == ('alone:unscannable',) * 4


class TestWhatIsScanned:

    async def test_a_red_batch_on_main_begins_its_scan_with_the_budget_and_concurrency(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}}, scan_tree_budget_secs=123.0, scan_concurrency=3)

        await scene.scanned(entry_verdict())

        [(scan, budget, concurrency)] = scene.runner.runs
        assert (budget, concurrency) == (123.0, 3)
        assert (scan.observation_id, scan.root_commit, scan.base_commit, scan.tip_commit) == (
            'obs1', 'root', 'root', 'mB3',
        )
        assert [(m.request_id, m.tip, m.own_tree) for m in scan.members] == [
            ('S', 'tS', 'mS'), ('B1', 'tB1', None), ('B2', 'tB2', None), ('B3', 'tB3', None),
        ]
        assert scan.checks == (T,)

    @pytest.mark.parametrize('verdict', [
        pytest.param(lambda: entry_verdict(('S',)), id='single'),
        pytest.param(lambda: entry_verdict(passed=True), id='passed'),
        pytest.param(lambda: entry_verdict(facts=VerdictFacts(
            evidence=Evidence.NONE, no_evidence=NoEvidence.TIMED_OUT, failing=None, duration_secs=1.0,
            host='local',
        )), id='no_evidence'),
        pytest.param(lambda: entry_verdict(facts=_red(blocker=ScanBlocker.UNSCOPED_GATE)), id='blocker'),
        pytest.param(lambda: entry_verdict(tree=_tree(_OWN, root=None)), id='no_root'),
    ])
    async def test_what_cannot_be_scanned_begins_nothing(
        self, make_scene: Callable[..., Scene], verdict: Callable[[], EntryVerdict],
    ) -> None:
        scene = make_scene()

        scene.queue.note_verdict(verdict())
        await asyncio.sleep(0)

        assert scene.state.open_scans() == ()
        assert scene.runner.runs == []
        assert not any(scene.state.in_scan(rid) for rid in _OWN)


def _stacked(**kw: Any) -> EntryVerdict:
    return entry_verdict(tree=_tree(_OWN, stacked=True), **kw)


# Rows 5 to 19 and 24: (scene answers, the verdict, where each of S, B1, B2, B3 ends).
_ROWS: dict[str, tuple[Mapping[str, Any], Callable[[], EntryVerdict], tuple[str, ...]]] = {
    'row5_one_culprit': (
        {'tip': {T: FAIL}, 'B2': {T: FAIL}}, entry_verdict, ('cleared', 'cleared', 'convicted', 'cleared'),
    ),
    'row6_two_culprits': (
        {'tip': {T: FAIL, U: FAIL}, 'B1': {T: FAIL}, 'B3': {U: FAIL}},
        lambda: entry_verdict(facts=_red(T, U)), ('cleared', 'convicted', 'cleared', 'convicted'),
    ),
    'row7_a_flaky_sibling_is_released': (
        {'tip': {T: FAIL}, 'B1': TreeAnswer({T: FAIL}, confirm={T: PASS}), 'B2': {T: FAIL}},
        entry_verdict, ('cleared', 'new', 'convicted', 'cleared'),
    ),
    'row8_flaky_with_no_culprit': (
        {'tip': {T: FAIL}, 'B2': TreeAnswer({T: FAIL}, confirm={T: PASS})}, entry_verdict,
        ('alone:scan_fallback',) * 4,
    ),
    'row9_absent_on_the_root': (
        {'root': {T: ABSENT}, 'tip': {T: FAIL}, 'B2': {T: FAIL}}, entry_verdict,
        ('cleared', 'cleared', 'convicted', 'cleared'),
    ),
    'row10_error_on_the_root': (
        {'root': {T: ERROR}, 'tip': {T: FAIL}, 'B2': {T: FAIL}}, entry_verdict, ('alone:scan_fallback',) * 4,
    ),
    'row11_the_base_fails': (
        {'base': {T: FAIL}, 'tip': {T: FAIL}}, _stacked, ('new',) * 4,
    ),
    'row13_the_root_fails': (
        {'root': {T: FAIL}, 'tip': {T: FAIL}}, entry_verdict, ('new',) * 4,
    ),
    'row14_part_of_the_failure_is_the_bases': (
        {'base': {U: FAIL}, 'tip': {T: FAIL, U: FAIL}, 'B2': {T: FAIL}},
        lambda: _stacked(facts=_red(T, U)), ('new', 'new', 'convicted', 'new'),
    ),
    'row15_a_stacked_culprit': (
        {'tip': {T: FAIL}, 'B2': {T: FAIL}}, _stacked, ('cleared', 'cleared', 'convicted', 'cleared'),
    ),
    'row16_nothing_reproduces_on_the_tip': ({}, entry_verdict, ('alone:scan_fallback',) * 4),
    'row17_fails_only_together': ({'tip': {T: FAIL}}, entry_verdict, ('alone:scan_fallback',) * 4),
    'row18_incomplete': (
        {'tip': {T: FAIL}, 'B2': {T: FAIL}}, lambda: entry_verdict(facts=_red(complete=False)),
        ('new', 'new', 'convicted', 'new'),
    ),
    'row19_an_unmappable_id': (
        {'tip': {T: FAIL, U: ERROR}, 'B2': {T: FAIL}}, lambda: entry_verdict(facts=_red(T, U)),
        ('alone:scan_fallback', 'alone:scan_fallback', 'convicted', 'alone:scan_fallback'),
    ),
    'row24_a_member_tree_that_does_not_merge': (
        {'tip': {T: FAIL}, 'B1': TreeAnswer({}, problem=TreeProblem.MERGE_FAILED), 'B2': {T: FAIL}},
        entry_verdict, ('cleared', 'new', 'convicted', 'cleared'),
    ),
}


class TestWouldScan:
    """``would_scan`` answers what ``note_verdict`` then does: the known-red arm's 'will be scanned' (task 12442)."""

    @pytest.mark.parametrize(('own', 'passed', 'facts', 'tree', 'settings', 'expected'), [
        pytest.param(_OWN, False, _red(), _tree(_OWN), {}, True, id='red_batch_of_four'),
        pytest.param(('S',), False, _red(), _tree(('S',)), {}, False, id='single'),
        pytest.param(_OWN, False, _red(blocker=ScanBlocker.UNSCOPED_GATE), _tree(_OWN), {}, False, id='blocker'),
        pytest.param(_OWN, False, _red(), _tree(_OWN, root=None), {}, False, id='no_root'),
        pytest.param(_OWN, False, _red(), _tree(_OWN), {'scan': 'off'}, False, id='scan_off'),
        pytest.param(_OWN, True, VerdictFacts(
            evidence=Evidence.PASS, no_evidence=None, failing=None, duration_secs=60.0, host='local',
        ), _tree(_OWN), {}, False, id='passed'),
        pytest.param(_OWN, False, _red(), _tree(_OWN), {'scan_queue_max': 0}, False, id='queue_busy'),
    ])
    async def test_would_scan_is_note_verdict_s_own_rule(
        self, make_scene: Callable[..., Scene], own: tuple[str, ...], passed: bool, facts: VerdictFacts,
        tree: TestedTree, settings: dict[str, Any], expected: bool,
    ) -> None:
        scene = make_scene(**settings)

        answer = scene.queue.would_scan(len(own), facts, tree, _RED_RESULT)
        began = scene.queue.note_verdict(
            entry_verdict(own, observation_id=f'obs-{len(own)}-{passed}', passed=passed, facts=facts, tree=tree),
        )

        assert answer is began is expected


class TestApplyingAVerdict:

    @pytest.mark.parametrize('row', list(_ROWS))
    async def test_each_row(self, make_scene: Callable[..., Scene], row: str) -> None:
        answers, verdict, expected = _ROWS[row]
        scene = make_scene(answers)

        await scene.scanned(verdict())

        assert tuple(scene.where(rid) for rid in _OWN) == expected
        assert scene.state.open_scans() == ()

    async def test_row5_the_conviction_carries_the_culprits_tree_and_check(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})

        await scene.scanned(entry_verdict())

        conviction = scene.state.pending_convictions()['B2']
        assert conviction.tip == 'tB2'
        assert conviction.checks == (T,)
        assert conviction.evidence.report == 'B2 failed tests/test_t.py::test_t'

    async def test_a_conviction_whose_evidence_carries_a_failure_category_is_applied(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})

        await scene.scanned(entry_verdict())

        assert scene.state.pending_convictions()['B2'].evidence.category == FailureCategory.TEST_FAILURE
        [row] = scene.scan_rows()
        assert row['outcome'] == 'applied'
        assert [e for e in scene.escalations.filed if e.task_id == ESCALATION_TASK_ID] == []

    async def test_row11_no_member_tree_is_asked_for(self, make_scene: Callable[..., Scene]) -> None:
        answer = ByTree({'base': {T: FAIL}, 'tip': {T: FAIL}})
        scene = make_scene(answer)

        await scene.scanned(_stacked())

        assert answer.asked == ['root', 'base', 'tip']

    async def test_row12_released_twice_goes_alone(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'base': {T: FAIL}, 'tip': {T: FAIL}})

        await scene.scanned(_stacked(observation_id='obs1'))
        await scene.scanned(_stacked(observation_id='obs2'))

        assert {scene.where(rid) for rid in _OWN} == {'alone:released_twice'}

    async def test_a_culprit_with_no_failure_evidence_takes_the_fallback(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': TreeAnswer({T: FAIL}, evidence=False)})

        await scene.scanned(entry_verdict())

        assert tuple(scene.where(rid) for rid in _OWN) == ('cleared', 'cleared', 'alone:scan_fallback', 'cleared')
        assert scene.state.alone_reason('B2') == Alone(reason=AloneReason.SCAN_FALLBACK, red_set='obs1')

    async def test_a_member_with_no_tree_gets_a_no_tree_run_and_is_released(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        built_on = TreeMember('X', 'X', 'mX', 'tX', False)
        owner_with_no_tip = TreeMember('S', 'S', 'mS', None, True)
        others = tuple(TreeMember(rid, rid, f'm{rid}', _tip(rid), True) for rid in _OWN[1:])
        stacked = TestedTree(base_commit='mX', root_commit='root', members=(built_on, owner_with_no_tip, *others))
        answer = ByTree({'tip': {T: FAIL}, 'B2': {T: FAIL}})
        scene = make_scene(answer)

        await scene.scanned(entry_verdict(tree=stacked))

        [row] = scene.scan_rows()
        assert [tree.get('problem') for tree in row['trees'] if tree['tree'] == 'S'] == ['no_tree']
        assert 'S' not in answer.asked
        assert tuple(scene.where(rid) for rid in _OWN) == ('new', 'cleared', 'convicted', 'cleared')


class TestTheMergeScanRow:

    async def test_an_applied_scan_writes_one_row_and_wakes_the_merger(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})

        await scene.scanned(entry_verdict())

        [row] = scene.scan_rows()
        assert (row['observation_id'], row['request_ids'], row['outcome'], row['reason']) == (
            'obs1', list(_OWN), 'applied', None,
        )
        assert [tree['tree'] for tree in row['trees']] == ['root', 'tip', 'S', 'B1', 'B2', 'B3']
        tip = row['trees'][1]
        assert tip['statuses'] == [{'check': T.to_event_data(), 'status': 'fail'}]
        assert tip['confirm'] == [{'check': T.to_event_data(), 'status': 'fail'}]
        assert (tip['secs'], tip['problem']) == (1.0, None)
        assert row['verdict']['outcome'] == 'attributed'
        assert row['verdict']['members']['B2'] == 'culprit'
        assert row['waited_secs'] == 0.0
        assert row['probe'] is False
        assert scene.wakes == 1

    async def test_the_row_reads_back_as_the_scan_it_records(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})

        await scene.scanned(entry_verdict())

        [row] = scene.scan_rows()
        record = read_merge_scan(row)
        assert (record.observation_id, record.outcome, record.tree_secs) == ('obs1', ScanEnd.APPLIED, (1.0,) * 6)
        assert record.verdict is not None
        assert record.verdict.members['B2'] is MemberVerdict.CULPRIT
        assert (record.request_ids, record.reason, record.waited_secs, record.probe) == (_OWN, None, 0.0, False)

        def passed(tree: str) -> ScanTreeRecord:
            return ScanTreeRecord(tree=tree, statuses={T: PASS}, confirm={}, secs=1.0, problem=None)

        def failed(tree: str) -> ScanTreeRecord:
            return ScanTreeRecord(tree=tree, statuses={T: FAIL}, confirm={T: FAIL}, secs=1.0, problem=None)
        assert record.trees == (passed('root'), failed('tip'), passed('S'), passed('B1'), failed('B2'), passed('B3'))
        assert record.tree_secs == tuple(tree.secs for tree in record.trees)

    async def test_an_abandoned_row_reads_back_with_its_reason(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})
        scene.runner.die = RuntimeError('scan worktree exploded')

        await scene.scanned(entry_verdict())

        [row] = scene.scan_rows()
        record = read_merge_scan(row)
        assert (record.outcome, record.reason, record.verdict, record.trees) == (
            ScanEnd.ABANDONED, AbandonReason.DIED, None, (),
        )

    def _row(self, *trees: dict[str, Any]) -> dict[str, Any]:
        return {
            'observation_id': 'o', 'request_ids': ['a'], 'outcome': 'abandoned', 'reason': 'died', 'verdict': None,
            'waited_secs': None, 'probe': False, 'trees': list(trees),
        }

    def _tree_row(self, **fields: object) -> dict[str, Any]:
        return {
            'tree': 'root', 'statuses': [{'check': T.to_event_data(), 'status': 'pass'}], 'confirm': [],
            'secs': 1.0, 'problem': None, **fields,
        }

    @pytest.mark.parametrize('secs', [float('nan'), float('inf'), -1.0, None, True])
    async def test_a_tree_without_finite_seconds_is_refused_naming_its_field(self, secs: object) -> None:
        row = self._row(self._tree_row(), self._tree_row(secs=secs))
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_scan(row)
        assert raised.value.field == 'trees[1].secs'

    async def test_an_unknown_status_is_refused_naming_its_field(self) -> None:
        row = self._row(self._tree_row(statuses=[{'check': T.to_event_data(), 'status': 'maybe'}]))
        with pytest.raises(MergeEvidenceDecodeError) as raised:
            read_merge_scan(row)
        assert raised.value.field == 'trees[0].statuses[0].status'


class TestTheQueue:

    async def test_a_full_queue_sends_the_next_red_batch_to_the_fallback(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}, 'C2': {T: FAIL}}, scan_queue_max=1)
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict(observation_id='obs1'))
        await wait_responsive(scene.runner.entered.wait(), label='the scan runner to enter its first scan')

        scene.queue.note_verdict(entry_verdict(('C1', 'C2'), observation_id='obs2'))
        scene.queue.note_verdict(entry_verdict(('D1', 'D2'), observation_id='obs3'))

        assert scene.queue.busy
        assert [s.observation_id for s in scene.queue.waiting] == ['obs2']
        assert scene.where('D1') == 'alone:scan_busy'
        assert [s.observation_id for s in scene.state.open_scans()] == ['obs1', 'obs2']

    async def test_scans_run_one_at_a_time_in_begin_order(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}, 'C2': {T: FAIL}})
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict(observation_id='obs1'))
        await wait_responsive(scene.runner.entered.wait(), label='the scan runner to enter its first scan')
        scene.queue.note_verdict(entry_verdict(('C1', 'C2'), observation_id='obs2'))

        scene.runner.hold.set()
        await scene.wakes_reach(2)

        assert [c for c in scene.runner.calls if c.startswith('run:')] == ['run:obs1', 'run:obs2']
        assert scene.where('C2') == 'convicted'
        assert scene.where('B2') == 'convicted'

    async def test_turning_scan_off_abandons_a_waiting_scan_unrun(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}, 'C2': {T: FAIL}})
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict(observation_id='obs1'))
        await wait_responsive(scene.runner.entered.wait(), label='the scan runner to enter its first scan')
        scene.queue.note_verdict(entry_verdict(('C1', 'C2'), observation_id='obs2'))

        scene.settings.scan = 'off'
        scene.runner.hold.set()
        await scene.wakes_reach(2)

        assert [c for c in scene.runner.calls if c.startswith('run:')] == ['run:obs1']
        assert scene.where('B2') == 'convicted'
        assert {scene.where(rid) for rid in ('C1', 'C2')} == {'alone:scan_fallback'}
        assert [(r['observation_id'], r['outcome'], r['reason']) for r in scene.scan_rows()] == [
            ('obs1', 'applied', None), ('obs2', 'abandoned', 'scan_off'),
        ]
        assert scene.state.open_scans() == ()



# ---------------------------------------------------------------------------
# Supervision, restart, the main-health probe, reclaim and the unsettled streak (step-7)
# ---------------------------------------------------------------------------


class TestTheMainHealthProbe:

    async def test_row13_the_root_failing_probes_main_for_the_owner(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'root': {T: FAIL}, 'tip': {T: FAIL}})
        verdict = entry_verdict()

        await scene.scanned(verdict)

        assert scene.probes == [ScanProbe(verdict.owner, _RED_RESULT, origin_is_local=False)]
        assert scene.scan_rows()[-1]['probe'] is True

    async def test_row11_only_the_base_failing_probes_nothing(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'base': {T: FAIL}, 'tip': {T: FAIL}})

        await scene.scanned(_stacked())

        assert scene.probes == []
        assert scene.scan_rows()[-1]['probe'] is False


async def _entered(scene: Scene) -> asyncio.Task[Any]:
    await wait_responsive(scene.runner.entered.wait(), label='the scan runner to enter its first scan')
    assert scene.runner.running is not None
    return scene.runner.running


class TestSupervision:

    def _abandoned_as(self, scene: Scene, reason: str) -> None:
        assert {scene.where(rid) for rid in _OWN} == {'alone:scan_fallback'}
        assert {scene.state.alone_reason(rid) for rid in _OWN} == {Alone(reason=AloneReason.SCAN_FALLBACK, red_set='obs1')}
        [row] = scene.scan_rows()
        assert (row['outcome'], row['reason'], row['verdict'], row['trees']) == ('abandoned', reason, None, [])
        assert scene.wakes == 1
        assert scene.state.open_scans() == ()

    async def test_row28_a_runner_that_raises_abandons_the_scan(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})
        scene.runner.die = RuntimeError('scan worktree exploded')

        await scene.scanned(entry_verdict())

        self._abandoned_as(scene, 'died')

    async def test_row28_a_runner_cancelled_from_outside_abandons_the_scan(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}})
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict())

        (await _entered(scene)).cancel()
        await scene.wakes_reach(1)

        self._abandoned_as(scene, 'cancelled')

    async def test_row28_a_scan_past_its_deadline_is_cancelled_and_abandoned(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}}, scan_tree_budget_secs=100.0)
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict())
        run = await _entered(scene)

        scene.clock.expire_deadline()
        await scene.wakes_reach(1)

        assert run.cancelled()
        assert scene.clock.deadlines == [100.0 * 2 * 6]
        self._abandoned_as(scene, 'overran')


class TestRestart:

    async def test_s3_a_stop_leaves_the_scan_open_and_a_restart_runs_it_once(
        self, make_scene: Callable[..., Scene], tmp_path: Path,
    ) -> None:
        answer = ByTree({'root': {T: FAIL}, 'tip': {T: FAIL}})
        scene = make_scene(answer)
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict())
        run = await _entered(scene)

        await scene.queue.stop()

        assert run.cancelled()
        assert [s.observation_id for s in scene.state.open_scans()] == ['obs1']
        assert all(scene.state.in_scan(rid) for rid in _OWN)
        assert scene.scan_rows() == []

        rebuilt = BatchState(
            store=scene.store, escalations=escalation_port(scene.escalations), settings=scene.settings,
            now=lambda: _NOW,
        )
        assert rebuilt.rebuild(set(_OWN)).ok
        runner = TreeScanRunner(answer)
        restarted = scene.make_queue(rebuilt, runner)
        restarted.start()
        try:
            await scene.wakes_reach(1)
        finally:
            await restarted.stop()

        assert runner.calls == ['reclaim', 'run:obs1']
        assert [row['outcome'] for row in scene.scan_rows()] == ['applied']
        assert rebuilt.open_scans() == ()
        assert scene.probes == []


class TestReclaim:

    async def test_reclaim_runs_once_per_start_before_the_first_run(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}, 'C2': {T: FAIL}})
        await asyncio.sleep(0)
        assert scene.runner.calls == ['reclaim']

        await scene.scanned(entry_verdict(observation_id='obs1'))
        await scene.scanned(entry_verdict(('C1', 'C2'), observation_id='obs2'))

        assert scene.runner.calls == ['reclaim', 'run:obs1', 'run:obs2']


def _streak_answer(name: str, files: frozenset[str] | None, checks: tuple[Check, ...]) -> TreeAnswer:
    """The tip fails every check; a member whose id starts with k fails it alone, others pass."""
    fails = name == 'tip' or name.startswith('k')
    return TreeAnswer(statuses={c: FAIL if fails else PASS for c in checks})


class TestTheUnsettledStreak:

    async def _scans(self, scene: Scene, first: int, count: int, *, culprit: bool = False) -> None:
        for i in range(first, first + count):
            own = (f'k{i}' if culprit else f'a{i}', f'b{i}')
            await scene.scanned(entry_verdict(own, observation_id=f'obs{i}'))

    def _l1s(self, scene: Scene) -> list[Any]:
        return [e for e in scene.escalations.filed if e.level == 1]

    async def test_twenty_unsettled_scans_in_a_row_file_one_l1(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(_streak_answer)

        await self._scans(scene, 0, 19)
        assert self._l1s(scene) == []
        await self._scans(scene, 19, 6)

        [l1] = self._l1s(scene)
        assert (l1.category, l1.level) == ('infra_issue', 1)

    async def test_a_scan_that_convicts_resets_the_streak(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(_streak_answer)

        await self._scans(scene, 0, 19)
        await self._scans(scene, 19, 1, culprit=True)
        await self._scans(scene, 20, 19)

        assert self._l1s(scene) == []

    async def test_abandoned_scans_count_as_unsettled(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene(_streak_answer)
        scene.runner.die = RuntimeError('boom')

        await self._scans(scene, 0, 20)

        assert len(self._l1s(scene)) == 1


class FullDiskEscalations(RecordingEscalations):
    """An escalation queue whose every submit fails as a full disk fails ``EscalationQueue.submit``'s fsync."""

    def submit(self, escalation: Any) -> None:
        raise OSError(errno.ENOSPC, 'No space left on device')


class NextWriteRaisesOnceArmed(EventStore):
    """An events store breaking ``emit_checked``'s never-raises contract: once armed, its next write raises a full disk."""

    armed = False

    def arm(self) -> None:
        self.armed = True

    def emit_checked(
        self,
        event_type: EventType,
        *,
        task_id: str | None = None,
        phase: str | None = None,
        role: str | None = None,
        data: dict | None = None,
        cost_usd: float | None = None,
        duration_ms: int | None = None,
    ) -> bool:
        if self.armed:
            self.armed = False
            raise OSError(errno.ENOSPC, 'No space left on device')
        return super().emit_checked(
            event_type, task_id=task_id, phase=phase, role=role, data=data,
            cost_usd=cost_usd, duration_ms=duration_ms,
        )


class FirstSpawnRaises:
    """A main-health probe spawner recording every probe it is handed and raising on the first."""

    def __init__(self) -> None:
        self.calls: list[ScanProbe] = []

    def __call__(self, probe: ScanProbe) -> None:
        self.calls.append(probe)
        if len(self.calls) == 1:
            raise RuntimeError('spawning the main-health probe failed')


class AlwaysSpawnRaises:
    """A main-health probe spawner recording every probe it is handed and raising on each."""

    def __init__(self) -> None:
        self.calls: list[ScanProbe] = []

    def __call__(self, probe: ScanProbe) -> None:
        self.calls.append(probe)
        raise RuntimeError('spawning the main-health probe failed')


def _settle_failure_scans(scene: Scene, scans: Sequence[str]) -> list[str]:
    """The ids among *scans*, in filing order, that a filed settle-failure L1 names."""
    return [
        obs for e in scene.escalations.filed if e.level == 1 and e.task_id == ESCALATION_TASK_ID
        for obs in scans if f'scan {obs}:' in e.summary
    ]


class TestASettleThatRaises:

    async def test_a_failing_l1_leaves_the_drain_running_and_stop_clean(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene(_streak_answer)
        await scene.queue.stop()
        scene.escalations = FullDiskEscalations()
        scene.queue = scene.make_queue(scene.state, scene.runner)
        scene.queue.start()

        for i in range(20):
            await scene.scanned(entry_verdict((f'a{i}', f'b{i}'), observation_id=f'obs{i}'))
        await scene.scanned(entry_verdict(('c1', 'c2'), observation_id='obs20'))

        assert not scene.state.in_scan('c1')
        assert scene.state.open_scans() == ()
        await scene.queue.stop()

    async def test_a_probe_spawn_that_raises_keeps_the_applied_verdict(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        spawner = FirstSpawnRaises()
        scene = make_scene({'root': {T: FAIL}, 'tip': {T: FAIL}}, spawn_probe=spawner)

        await scene.scanned(entry_verdict(observation_id='obs1'))

        assert tuple(scene.where(rid) for rid in _OWN) == ('new',) * 4
        assert scene.state.open_scans() == ()
        [l1] = [e for e in scene.escalations.filed if e.level == 1]
        assert (l1.task_id, l1.category) == (ESCALATION_TASK_ID, 'infra_issue')
        assert 'obs1' in l1.summary
        assert 'applied' in l1.detail
        assert 'fallback' not in l1.detail
        [row] = scene.scan_rows()
        assert (row['observation_id'], row['outcome'], row['request_ids']) == ('obs1', 'applied', list(_OWN))
        assert row['probe'] is True
        assert read_merge_scan(row).verdict is not None

        await scene.scanned(entry_verdict(('C1', 'C2'), observation_id='obs2'))

        assert len(spawner.calls) == 2
        assert [r['observation_id'] for r in scene.scan_rows()] == ['obs1', 'obs2']

    async def test_a_spawn_that_always_raises_still_writes_each_row_and_counts_the_streak(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        spawner = AlwaysSpawnRaises()
        scene = make_scene({'root': {T: FAIL}, 'tip': {T: FAIL}}, spawn_probe=spawner)

        for i in range(UNSETTLED_STREAK):
            await scene.scanned(entry_verdict((f'a{i}', f'b{i}'), observation_id=f'obs{i}'))

        rows = scene.scan_rows()
        assert [(r['observation_id'], r['outcome'], r['probe']) for r in rows] == [
            (f'obs{i}', 'applied', True) for i in range(UNSETTLED_STREAK)
        ]
        assert len(spawner.calls) == UNSETTLED_STREAK
        assert scene.state.open_scans() == ()
        l1s = [e for e in scene.escalations.filed if e.level == 1]
        assert any(f'{UNSETTLED_STREAK} scans in a row' in e.summary for e in l1s)
        assert len(l1s) == 2
        assert _settle_failure_scans(scene, [f'obs{i}' for i in range(UNSETTLED_STREAK)]) == ['obs0']

    async def test_repeated_settle_failures_file_one_l1_per_start(self, make_scene: Callable[..., Scene]) -> None:
        scene = make_scene({'root': {T: FAIL}, 'tip': {T: FAIL}}, spawn_probe=AlwaysSpawnRaises())
        scans = [f'obs{i}' for i in range(4)]

        for i in range(3):
            await scene.scanned(entry_verdict((f'a{i}', f'b{i}'), observation_id=f'obs{i}'))

        assert _settle_failure_scans(scene, scans) == ['obs0']

        await scene.queue.stop()
        scene.queue.start()
        await scene.scanned(entry_verdict(('a3', 'b3'), observation_id='obs3'))

        assert _settle_failure_scans(scene, scans) == ['obs0', 'obs3']

    async def test_a_settle_that_raises_before_the_verdict_commits_abandons_the_scan(
        self, make_scene: Callable[..., Scene], tmp_path: Path,
    ) -> None:
        store = NextWriteRaisesOnceArmed(tmp_path / 'raising.db', 'run-a')
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}, 'C2': {T: FAIL}}, store=store)
        scene.runner.hold = asyncio.Event()
        scene.queue.note_verdict(entry_verdict(observation_id='obs1'))
        await _entered(scene)

        store.arm()
        scene.runner.hold.set()
        await scene.wakes_reach(1)

        assert tuple(scene.where(rid) for rid in _OWN) == ('alone:scan_fallback',) * 4
        assert dict(scene.state.pending_convictions()) == {}
        assert scene.state.open_scans() == ()
        [l1] = [e for e in scene.escalations.filed if e.level == 1]
        assert (l1.task_id, l1.category) == (ESCALATION_TASK_ID, 'infra_issue')
        assert 'obs1' in l1.summary
        assert 'abandoned' in l1.detail
        assert 'fallback' in l1.detail

        await scene.scanned(entry_verdict(('C1', 'C2'), observation_id='obs2'))

        assert scene.where('C2') == 'convicted'


class AbandonRaises(BatchState):
    """A batch state whose abandon raises a full disk, as ``BatchState._write``'s unguarded L1 filing does at the write-failure streak."""

    def abandon_scan(self, observation_id: str) -> None:
        raise OSError(errno.ENOSPC, 'No space left on device')


async def _a_drain_that_dies(scene: Scene) -> asyncio.Task[Any]:
    """Rebuild *scene*'s queue over an ``AbandonRaises`` state, begin a scan whose run dies, and return the drain."""
    await scene.queue.stop()
    scene.state = AbandonRaises(
        store=scene.store, escalations=escalation_port(scene.escalations), settings=scene.settings,
        now=lambda: _NOW,
    )
    scene.queue = scene.make_queue(scene.state, scene.runner)
    scene.queue.start()
    [drain] = scene.background
    scene.runner.die = RuntimeError('scan worktree exploded')
    scene.queue.note_verdict(entry_verdict(observation_id='obs1'))
    await wait_responsive(asyncio.wait([drain]), label='the scan drain to die')
    return drain


class TestADrainThatDies:

    def _takes_the_fallback(self, scene: Scene) -> None:
        began = scene.queue.note_verdict(entry_verdict(('C1', 'C2'), observation_id='obs2'))

        assert began is False
        assert (scene.where('C1'), scene.where('C2')) == ('alone:unscannable', 'alone:unscannable')
        assert [e for e in scene.escalations.filed if e.task_id == AUTO_OFF_TASK_ID] == []

    @pytest.mark.defect('followup:11052:esc-11052-2-s1-drain')
    async def test_a_raising_abandon_turns_scanning_off_and_the_next_red_batch_takes_the_fallback(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}}, scan='auto')

        await _a_drain_that_dies(scene)

        assert scene.queue.scanning is False
        [l1] = [e for e in scene.escalations.filed if e.level == 1]
        assert (l1.task_id, l1.category) == (ESCALATION_TASK_ID, 'infra_issue')
        assert 'OSError' in l1.detail
        self._takes_the_fallback(scene)

    @pytest.mark.defect('followup:11052:esc-11052-2-s1-drain')
    async def test_a_death_l1_that_cannot_be_filed_still_turns_scanning_off(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}}, scan='auto')
        scene.escalations = FullDiskEscalations()

        await _a_drain_that_dies(scene)

        assert scene.queue.scanning is False
        assert scene.wakes == 1
        self._takes_the_fallback(scene)

    @pytest.mark.defect('followup:11052:esc-11052-2-s1-drain')
    async def test_a_restart_after_a_death_scans_again_and_runs_the_scan_left_open(
        self, make_scene: Callable[..., Scene],
    ) -> None:
        scene = make_scene({'tip': {T: FAIL}, 'B2': {T: FAIL}}, scan='auto')
        await _a_drain_that_dies(scene)
        scene.runner.die = None

        await scene.queue.stop()
        scene.queue.start()

        assert scene.queue.scanning is True
        await scene.wakes_reach(2)
        assert scene.runner.calls.count('run:obs1') == 2
        assert scene.where('B2') == 'convicted'
        assert len([e for e in scene.escalations.filed if e.level == 1]) == 1


@pytest.mark.large
class TestCulpritScanRunner:
    """The production runner: ``run_scan`` over the project's modules, and the reclaim of leaked scan trees."""

    async def test_it_returns_run_scan_s_runs_for_a_scan(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        root = repo.git('rev-parse', 'HEAD')
        tips = [
            repo.member_branch('m1', root, {'m1.txt': '1\n'}),
            repo.member_branch('m2', root, {'bad_t.txt': 'breaks test_t\n'}),
        ]
        batch = repo.build_batch(root, tips)
        probe_t = Check(CheckKind.TEST, None, probe_id('t'))
        scan = ScanInput(
            observation_id='obs-1', root_commit=root, base_commit=root, tip_commit=batch.tip,
            members=(ScanMember('r1', tips[0], batch.merge_commits[0]), ScanMember('r2', tips[1], None)),
            checks=(probe_t,), complete=True,
        )
        runner = _production_runner(repo.path, monkeypatch)

        runs = await runner.run(scan, tree_budget_secs=240.0, concurrency=2)

        assert {run.tree: dict(run.statuses) for run in runs} == {
            'root': {probe_t: PASS}, 'tip': {probe_t: FAIL}, 'r1': {probe_t: PASS}, 'r2': {probe_t: FAIL},
        }
        assert scan_worktrees(runner.git_ops) == ()

    async def test_reclaim_removes_a_leaked_scan_tree(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        runner = _production_runner(repo.path, monkeypatch)
        runner.git_ops.worktree_base.mkdir(parents=True, exist_ok=True)
        leaked = runner.git_ops.worktree_base / '_culpritscan-dead'
        repo.git('worktree', 'add', '--detach', str(leaked), 'HEAD')

        await runner.reclaim_leaked()

        assert not leaked.exists()
        assert scan_worktrees(runner.git_ops) == ()


def _production_runner(root: Path, monkeypatch: pytest.MonkeyPatch) -> CulpritScanRunner:
    """*root*'s ``CulpritScanRunner``, its modules discovered from the project config written into it."""
    config_path = write_project_config(root)
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(root))
    config = load_config(config_path)
    return CulpritScanRunner(GitOps(config.git, root), config)
