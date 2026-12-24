"""The known-red arm in mode on: control on the root, release without blame (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.6, §6.7 and §6.13; §7 rows 18-21, 25-27, 33,
34 and 41. Driven through ``verify_failure_outcome.py::red_verify_outcome`` over a real book
(``_known_red_fakes.make_book``) and a real EventStore, with the root control a by-check fake.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator, Sequence
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _known_red_fakes import BookScene, ByCheckRunner, evidence, file_check, make_book
from _merge_lane_fakes import FakeVerifier
from _orch_helpers import make_placeholder_future, wait_responsive
from shared.merge_evidence import Check, CheckKind, Evidence, FailingChecks, VerdictFacts

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import TreeProblem
from orchestrator.merge_lane.known_red import ArmSource, MainRedRelease
from orchestrator.merge_lane.known_red_arm import KnownRedHandles, LogControls
from orchestrator.merge_lane.main_health_probe import MainHealthProbeHandles
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest, QueuedBranch
from orchestrator.merge_lane.verify_failure_outcome import (
    KNOWN_RED_BLAME_NOTE_PREFIX,
    DryRunInvestigationHandles,
    RedVerifyContext,
    known_red_blame_note,
    red_verify_outcome,
)
from orchestrator.verify import VerifyResult, seed_main_baseline
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

pytestmark = pytest.mark.asyncio

MODULE = 'pkg'
ROOT = 'c' * 40
S3 = '3' * 40
S5 = '5' * 40
MAIN = 'm' * 40
T = file_check('t')
U = file_check('u')
V = file_check('v')
NON_COLLECTING = FileCheck(Check(CheckKind.TEST, None, 'tests/test_f.py'), 'pkg/tests/test_f.py')
RELEASE_KEYS = {
    'request_id', 'task_id', 'checks', 'checks_overflow', 'first_red_sha', 'root_sha', 'source', 'release_count',
}


def _red(*checks: FileCheck) -> VerifyResult:
    """A complete test-failure red of module ``pkg`` on *checks*, with pytest's ``FAILED`` line for each."""
    ids = [check.test_id for check in checks]
    return VerifyResult(
        passed=False, test_output=''.join(f'FAILED {test_id} - AssertionError\n' for test_id in ids), lint_output='', type_output='', summary='pytest failed',
        category='test_failure', failing_test_ids=ids, failing_test_ids_by_module={MODULE: ids},
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )


def _facts(*checks: FileCheck) -> VerdictFacts:
    return VerdictFacts(
        evidence=Evidence.RED, no_evidence=None,
        failing=FailingChecks(checks=tuple(check.check for check in checks), complete=True, blocker=None),
        duration_secs=3.0, host='local',
    )


def _shape(outcome: MergeOutcome | MainRedRelease) -> tuple:
    assert isinstance(outcome, MergeOutcome), outcome
    return outcome.status, outcome.reason, outcome.block_category


class _Scene:
    """A request, a book in *mode* and every red-path collaborator; one events database for book and lane."""

    def __init__(self, tmp_path: Path, book: BookScene, mode: KnownRedMode, *, release_cap: int = 2) -> None:
        config = OrchestratorConfig(
            project_root=tmp_path, max_concurrent_tasks=1, escalate_preexisting_main_break=True,
            git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
            merge_known_red=MergeKnownRedConfig(mode=mode, release_cap=release_cap),
        )
        worktree = tmp_path / 'task-wt'
        worktree.mkdir(exist_ok=True)
        self.req = MergeRequest(
            task_id='77', branch=QueuedBranch.parse('task/77', 'task/'), worktree=worktree, pre_rebased=False,
            task_files=None, module_configs=[], config=config, result=make_placeholder_future(), lane='normal',
        )
        self.git_ops = MagicMock(spec=GitOps)
        self.git_ops.get_main_sha = AsyncMock(return_value=MAIN)
        self.verifier = FakeVerifier()
        self.dry_runs = DryRunInvestigationHandles(scheduler=object())
        self.probes = MainHealthProbeHandles()
        self.book_scene = book
        self.tasks: set[asyncio.Task[Any]] = set()
        self.runner = ByCheckRunner()
        self.scanning = False
        #: Each ``(own_members, facts, tree, result)`` the arm asked the would-scan rule.
        self.would_scan_asked: list[tuple[Any, ...]] = []
        #: The dry runs and main probes the reds spawned, each cancelled before it ran any git.
        self.dry_run_tasks: list[asyncio.Task[Any]] = []
        self.probe_tasks: list[asyncio.Task[Any]] = []

    @property
    def db(self) -> Path:
        return self.book_scene.db

    def handles(self) -> KnownRedHandles:
        return KnownRedHandles(
            self.book_scene.book, LogControls(self.tasks, run=self.runner), would_scan=self._would_scan,
        )

    def _would_scan(self, own_members: int, facts: Any, tree: Any, result: Any) -> bool:
        self.would_scan_asked.append((own_members, facts, tree, result))
        return self.scanning

    def context(self, *checks: FileCheck, with_book: bool = True, **overrides: Any) -> RedVerifyContext:
        fields: dict[str, Any] = {
            'git_ops': self.git_ops, 'req': self.req, 'verifier': self.verifier, 'timeouts': {}, 'max_timeouts': 3,
            'event_store': self.book_scene.event_store, 'escalation_queue': self.book_scene.escalations,
            'dry_run_handles': self.dry_runs, 'main_health_probe_handles': self.probes,
            'merge_base_sha': None, 'main_sha': None, 'origin_is_local': True, 'own_members': 1,
            'root_commit': ROOT, 'known_red': self.handles() if with_book else None, 'facts': _facts(*checks),
            'member_task_ids': frozenset({self.req.task_id}),
        }
        fields.update(overrides)
        return RedVerifyContext(**fields)

    async def red(self, *checks: FileCheck, **overrides: Any) -> MergeOutcome | MainRedRelease:
        outcome = await red_verify_outcome(_red(*checks), self.context(*checks, **overrides))
        self._stop_investigations()
        return outcome

    async def today(self, *checks: FileCheck) -> MergeOutcome | MainRedRelease:
        """The outcome the same red earns with no book: what mode off and every refusal give."""
        return await self.red(*checks, known_red=None)

    def _stop_investigations(self) -> None:
        """Record and cancel the investigations the last red spawned, before the loop ever runs them."""
        for spawned, record in (
            (self.dry_runs.background_tasks, self.dry_run_tasks), (self.probes.background_tasks, self.probe_tasks),
        ):
            fresh = spawned - set(record)
            for task in fresh:
                task.cancel()
            record.extend(fresh)

    def rows(self, event_type: str) -> list[tuple[str | None, dict]]:
        with sqlite3.connect(self.db) as conn:
            rows = conn.execute(
                'SELECT task_id, data FROM events WHERE event_type = ? ORDER BY id', (event_type,),
            ).fetchall()
        return [(task_id, json.loads(data)) for task_id, data in rows]

    def open_checks(self) -> set[FileCheck]:
        return {entry.check for entry in self.book_scene.book.open()}

    def spawned(self) -> set[asyncio.Task[Any]]:
        return {*self.dry_run_tasks, *self.probe_tasks, *self.tasks}


@pytest_asyncio.fixture
async def scenes(tmp_path: Path) -> AsyncIterator[Any]:
    built: list[_Scene] = []

    async def build(mode: KnownRedMode = KnownRedMode.ON, **settings: Any) -> _Scene:
        root = tmp_path / f'scene-{len(built)}'
        root.mkdir()
        book = await make_book(root / 'book', mode=mode.value, **settings)
        scene = _Scene(root, book, mode, release_cap=settings.get('release_cap', 2))
        built.append(scene)
        return scene

    seed_main_baseline(MAIN, frozenset())
    yield build
    tasks = [task for scene in built for task in scene.spawned()]
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def _arm(scene: _Scene, checks: Sequence[FileCheck], sha: str = ROOT, **kwargs: Any) -> None:
    await scene.book_scene.book.arm(
        checks, first_red_sha=sha, source=ArmSource.ROOT_CONTROL, evidence=evidence(checks, sha), **kwargs,
    )


class TestTheRelease:
    async def test_scenario_18_red_outcome_all_failing_on_the_root_releases(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T)

        assert outcome == MainRedRelease(checks=(T,), first_red_sha=ROOT)
        [entry] = scene.book_scene.book.open()
        assert (entry.check, entry.armed_by) == (T, ArmSource.ROOT_CONTROL)
        [(_, control)] = scene.rows('control_run')
        assert (control['mode'], control['detached'], control['armed']) == ('on', False, 1)
        [(task_id, release)] = scene.rows('merge_main_red_release')
        assert task_id == scene.req.task_id
        assert set(release) == RELEASE_KEYS
        assert release['source'] == 'ROOT_CONTROL'
        assert release['release_count'] == 1
        assert (release['first_red_sha'], release['root_sha']) == (ROOT, ROOT)
        assert release['request_id'] == scene.req.request_id
        assert release['checks'] == [{'file': T.file, 'test_id': T.test_id}]
        assert release['checks_overflow'] == 0
        assert scene.verifier.investigations == []
        assert (scene.dry_run_tasks, scene.probe_tasks, scene.tasks) == ([], [], set())

    async def test_scenario_19_a_check_passing_on_the_root_is_blamed_as_today(self, scenes) -> None:
        scene = await scenes()

        outcome = await scene.red(T)

        assert _shape(outcome) == _shape(await scene.today(T))
        assert scene.open_checks() == set()

    async def test_scenario_20_only_the_checks_main_does_not_fail_are_blamed(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, U)

        assert scene.open_checks() == {T}
        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        headline, note = outcome.reason.split('\n\n')[:2]
        assert 'test_u' in headline and 'test_t' not in headline
        assert note == known_red_blame_note((T,))
        assert note.startswith(f'[{KNOWN_RED_BLAME_NOTE_PREFIX} {T.test_id}.')
        assert scene.probe_tasks == []

    async def test_scenario_21_without_handles_the_outcome_is_todays(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, known_red=None)

        assert _shape(outcome) == _shape(await scene.today(T))
        assert scene.runner.calls == []


class TestWhatTheControlIsNotSent:
    async def test_scenario_25_a_non_collecting_file_takes_todays_path(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({NON_COLLECTING.test_id})

        outcome = await scene.red(NON_COLLECTING)

        assert scene.runner.calls == []
        assert _shape(outcome) == _shape(await scene.today(NON_COLLECTING))

    async def test_scenario_26_a_red_left_after_subtraction_is_controlled_alone(self, scenes) -> None:
        scene = await scenes()
        await _arm(scene, [T])

        outcome = await scene.red(V)

        assert [checks for _sha, checks, _budget in scene.runner.calls] == [(V,)]
        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert 'test_v' in outcome.reason

    async def test_scenario_27_a_check_the_tree_owns_is_blamed_without_a_control(self, scenes) -> None:
        scene = await scenes()
        await _arm(scene, [T], fix_task_id='1001')
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, member_task_ids=frozenset({scene.req.task_id, '1001'}))

        assert scene.runner.calls == []
        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert 'test_t' in outcome.reason
        assert KNOWN_RED_BLAME_NOTE_PREFIX not in outcome.reason
        assert scene.probe_tasks == []
        assert scene.open_checks() == {T}


class TestTodaysPath:
    async def test_scenario_33_no_root_takes_todays_path(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, root_commit=None)

        assert scene.runner.calls == []
        assert _shape(outcome) == _shape(await scene.today(T))
        assert scene.open_checks() == set()

    async def test_scenario_33_an_over_budget_control_takes_todays_path(self, scenes) -> None:
        scene = await scenes()
        scene.runner.problem = TreeProblem.OVER_BUDGET

        outcome = await scene.red(T)

        assert _shape(outcome) == _shape(await scene.today(T))
        assert scene.open_checks() == set()
        [(_, control)] = scene.rows('control_run')
        assert control['over_budget'] is True
        assert control['armed'] == 0

    async def test_a_red_that_will_be_scanned_gets_no_control(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})
        scene.scanning = True

        outcome = await scene.red(T, own_members=2, will_be_scanned=True)

        assert scene.runner.calls == []
        assert isinstance(outcome, MergeOutcome)

    async def test_a_two_member_red_not_scanned_is_released(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, own_members=2, will_be_scanned=False)

        assert outcome == MainRedRelease(checks=(T,), first_red_sha=ROOT)

    async def test_mode_log_keeps_the_detached_control_and_todays_outcome(self, scenes) -> None:
        scene = await scenes(KnownRedMode.LOG)
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T)

        assert _shape(outcome) == _shape(await scene.today(T))
        await wait_responsive(asyncio.gather(*scene.tasks), label='the detached log-mode control')
        [(_, control)] = scene.rows('control_run')
        assert (control['mode'], control['detached'], control['armed']) == ('log', True, 0)
        assert scene.open_checks() == set()


class TestScenario34:
    async def test_scenario_34_an_older_root_moves_the_first_red_back_and_releases(self, scenes) -> None:
        scene = await scenes()
        await _arm(scene, [T], S5)
        scene.book_scene.ancestry.known[(S3, S5)] = True
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, root_commit=S3)

        assert [sha for sha, _checks, _budget in scene.runner.calls] == [S3]
        [entry] = scene.book_scene.book.open()
        assert entry.first_red_sha == S3
        assert outcome == MainRedRelease(checks=(T,), first_red_sha=S3)


class TestScenario41ReleaseCap:
    async def test_scenario_41_the_third_release_is_refused_with_one_l1(self, scenes) -> None:
        scene = await scenes(release_cap=2)
        scene.runner.failing = frozenset({T.test_id})

        assert isinstance(await scene.red(T), MainRedRelease)
        assert isinstance(await scene.red(T), MainRedRelease)
        await scene.book_scene.reopen()
        third = await scene.red(T)
        fourth = await scene.red(T)

        assert isinstance(third, MergeOutcome) and isinstance(fourth, MergeOutcome)
        assert len(scene.book_scene.escalations.of_category('known_red_release_cap')) == 1
        assert [data['release_count'] for _, data in scene.rows('merge_main_red_release')] == [1, 2]

