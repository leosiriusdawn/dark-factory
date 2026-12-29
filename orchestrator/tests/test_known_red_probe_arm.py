"""The PROBE arm: a confirming deferred main probe arms the red's checks in the book (task 12439).

Contract: plans/rotating-merge-test-schedule-prd.md §6.6 and §6.13 (K1: the signature probe and its
isolated confirm re-run are the two failures on the probed main sha); §7 rows 25 and 33. Driven through
``verify_failure_outcome.py::red_verify_outcome`` in deferred-probe mode over a real book and EventStore.
The probe's answer comes through ``main_health_probe.main_probe_verdict``, the seam every deferred
main-health test stubs; the auto-heal ensures the fix task through the book's own FakeFiler, so one
filer counts every fix task filed.
"""
from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from _known_red_fakes import BookScene, ByCheckRunner, file_check, make_book
from _main_probe_doubles import MainProbeHarness, script_bare_main
from _merge_lane_fakes import FakeVerifier
from _orch_helpers import make_placeholder_future
from shared.branch_names import QueuedBranch
from shared.merge_evidence import Check, CheckKind, Evidence, FailingChecks, VerdictFacts

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.main_health_fix_owner import MainBreak
from orchestrator.main_probe_answer import MainProbeAnswer, MainProbeVerdict
from orchestrator.merge_known_red_config import KnownRedMode, MergeKnownRedConfig
from orchestrator.merge_lane.culprit_scan import TreeProblem
from orchestrator.merge_lane.known_red import ArmSource, MainRedRelease
from orchestrator.merge_lane.known_red_arm import (
    KnownRedHandles,
    LogControls,
    arm_confirmed,
    arm_from_probe,
)
from orchestrator.merge_lane.main_health_probe import MainHealthProbeHandles
from orchestrator.merge_lane.root_control import FileCheck
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.verify_failure_outcome import (
    DryRunInvestigationHandles,
    RedVerifyContext,
    red_verify_outcome,
)
from orchestrator.verify import VerifyResult, seed_main_baseline
from orchestrator.verify_evidence import Leg, UnitOutcome, UnitTier, VerifyUnit, module_leg_name

pytestmark = pytest.mark.asyncio

MODULE = 'pkg'
ROOT = 'c' * 40
MAIN = 'm' * 40
FIX_TASK = '1001'
LAST_GREEN = 'g' * 40
T = file_check('t')
NON_COLLECTING = FileCheck(Check(CheckKind.TEST, None, 'tests/test_f.py'), 'pkg/tests/test_f.py')


def _run_id(check: FileCheck) -> str:
    """The repo-relative id main's confirm re-run names *check* by."""
    run_id = check.run_check.test_id
    assert run_id is not None
    return run_id


def _red(*checks: FileCheck) -> VerifyResult:
    ids = [check.test_id for check in checks]
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='pytest failed',
        category='test_failure', failing_test_ids=ids,
        failing_test_ids_by_module={MODULE: ids},
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name(MODULE, Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )


def _facts(*checks: FileCheck) -> VerdictFacts:
    return VerdictFacts(
        evidence=Evidence.RED, no_evidence=None,
        failing=FailingChecks(checks=tuple(check.check for check in checks), complete=True, blocker=None),
        duration_secs=3.0, host='local',
    )


class _MainPrintingInTurn(MainProbeHarness):
    """``MainProbeHarness`` at ``MAIN`` whose modules print *prints* one main-side run at a time, the last repeating.

    So a module's successive isolated confirm attempts can reproduce different failures.
    """

    def __init__(self, config: OrchestratorConfig, probe_dir: Path, prints: Mapping[str, tuple[str, ...]]) -> None:
        super().__init__(config, MAIN, probe_dir)
        self._prints = {prefix: list(outputs) for prefix, outputs in prints.items()}

    async def run_verification(self, worktree, config, module_config: ModuleConfig | None = None, **kwargs):
        assert module_config is not None
        outputs = self._prints.get(module_config.prefix, [])
        if outputs:
            self.module_output[module_config.prefix] = outputs.pop(0) if len(outputs) > 1 else outputs[0]
        return await super().run_verification(worktree, config, module_config, **kwargs)


class _Scene:
    """A request whose reds take the deferred probe, a book in *mode*, and an auto-heal over the book's filer."""

    def __init__(
        self, tmp_path: Path, book: BookScene, mode: KnownRedMode, *,
        module_configs: Sequence[ModuleConfig] = (), **config_fields: Any,
    ) -> None:
        config = OrchestratorConfig(
            project_root=tmp_path, max_concurrent_tasks=1, escalate_preexisting_main_break=True,
            git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
            merge_known_red=MergeKnownRedConfig(mode=mode), **config_fields,
        )
        self.tmp_path = tmp_path
        worktree = tmp_path / 'task-wt'
        worktree.mkdir(exist_ok=True)
        self.req = MergeRequest(
            task_id='77', branch=QueuedBranch.parse('task/77', 'task/'), worktree=worktree, pre_rebased=False,
            task_files=None, module_configs=list(module_configs), config=config, result=make_placeholder_future(),
            lane='normal',
        )
        self.git_ops = MagicMock(spec=GitOps)
        self.git_ops.get_main_sha = AsyncMock(return_value=MAIN)
        self.book_scene = book
        self.runner = ByCheckRunner()
        self.controls: set[asyncio.Task[Any]] = set()
        self.dry_runs = DryRunInvestigationHandles(scheduler=object())
        self.probes = MainHealthProbeHandles(auto_heal=self._heal)

    async def _heal(self, outcome: MergeOutcome, req: MergeRequest) -> str | None:
        """The worker's auto-heal as far as the arm sees it: ensure the break's fix task, return its id."""
        owner = await self.book_scene.filer.ensure(
            MainBreak('test_failure', 'pkg', outcome.reason), project_root=str(req.config.project_root),
        )
        return owner.task_id

    def context(self, *checks: FileCheck, **overrides: Any) -> RedVerifyContext:
        fields: dict[str, Any] = {
            'git_ops': self.git_ops, 'req': self.req, 'verifier': FakeVerifier(), 'timeouts': {},
            'max_timeouts': 3, 'event_store': self.book_scene.event_store,
            'escalation_queue': self.book_scene.escalations, 'dry_run_handles': self.dry_runs,
            'main_health_probe_handles': self.probes, 'merge_base_sha': None, 'main_sha': None, 'merge_sha': None,
            'origin_is_local': True, 'own_members': 1, 'root_commit': ROOT,
            'known_red': KnownRedHandles(self.book_scene.book, LogControls(self.controls, run=self.runner)),
            'facts': _facts(*checks), 'member_task_ids': frozenset({self.req.task_id}),
        }
        fields.update(overrides)
        return RedVerifyContext(**fields)

    async def red(
        self, *checks: FileCheck, answer: MainProbeAnswer = MainProbeAnswer.PREEXISTING, **overrides: Any,
    ) -> MergeOutcome | MainRedRelease:
        """One red, and every probe and control it spawned run to the end with main answering *answer*.

        A PREEXISTING answer says main failed every one of *checks* twice.
        """
        preexisting = answer is MainProbeAnswer.PREEXISTING
        verdict = MainProbeVerdict(
            answer, MAIN if preexisting else '',
            failed_twice_on_main=frozenset(_run_id(c) for c in checks) if preexisting else frozenset(),
        )
        with patch(
            'orchestrator.merge_lane.main_health_probe.main_probe_verdict', new=AsyncMock(return_value=verdict),
        ):
            outcome = await red_verify_outcome(_red(*checks), self.context(*checks, **overrides))
            await asyncio.gather(*self.probes.background_tasks, *self.controls)
        self._cancel_dry_runs()
        return outcome

    async def red_probed_by_main(
        self, verify: VerifyResult, *checks: FileCheck, main: VerifyResult | None = None,
        probe_files: Iterable[str] = (), main_ids: Mapping[str, list[str]] | None = None,
        module_prints: Mapping[str, tuple[str, ...]] | None = None,
    ) -> MergeOutcome | MainRedRelease:
        """One red whose deferred probe is the real ``verify.main_probe_verdict``, bare main answering *main*.

        With *main* None, main's answer comes from whatever the probe cache already holds. *probe_files* are
        written in main's probe tree, and each module's isolated confirm re-runs on main fail *main_ids* and
        print its *module_prints* in turn, as ``_MainPrintingInTurn`` documents.
        """
        harness = _MainPrintingInTurn(self.req.config, self.tmp_path / 'probe', module_prints or {})
        harness.scoped_result = main
        harness.main_ids.update(main_ids or {})
        for file in probe_files:
            path = self.tmp_path / 'probe' / file
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text('def test_x():\n    pass\n')
        with harness.patched():
            outcome = await red_verify_outcome(verify, self.context(*checks, git_ops=harness.git_ops))
            await asyncio.gather(*self.probes.background_tasks, *self.controls)
        self._cancel_dry_runs()
        return outcome

    def _cancel_dry_runs(self) -> None:
        for dry_run in self.dry_runs.background_tasks:
            dry_run.cancel()

    def entries(self) -> dict[FileCheck, Any]:
        return {entry.check: entry for entry in self.book_scene.book.open()}


@pytest_asyncio.fixture
async def scenes(tmp_path: Path) -> AsyncIterator[Any]:
    built: list[_Scene] = []

    async def build(
        mode: KnownRedMode = KnownRedMode.ON, *, module_configs: Sequence[ModuleConfig] = (), **config_fields: Any,
    ) -> _Scene:
        root = tmp_path / f'scene-{len(built)}'
        root.mkdir()
        scene = _Scene(
            root, await make_book(root / 'book', mode=mode.value), mode, module_configs=module_configs,
            **config_fields,
        )
        built.append(scene)
        return scene

    seed_main_baseline(MAIN, frozenset())
    yield build
    leftover = [
        task for scene in built
        for task in (*scene.probes.background_tasks, *scene.dry_runs.background_tasks, *scene.controls)
    ]
    for task in leftover:
        task.cancel()
    await asyncio.gather(*leftover, return_exceptions=True)


class TestAConfirmingProbeArms:
    @pytest.mark.parametrize('case', ['over_budget', 'no_root'])
    async def test_scenario_33_a_confirmed_probe_arms_the_check_with_its_fix_task(self, scenes, case) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})
        if case == 'over_budget':
            scene.runner.problem = TreeProblem.OVER_BUDGET
        overrides = {'root_commit': None} if case == 'no_root' else {}

        outcome = await scene.red(T, **overrides)

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        entry = scene.entries()[T]
        assert (entry.armed_by, entry.first_red_sha, entry.fix_task_id, entry.collects) == (
            ArmSource.PROBE, MAIN, FIX_TASK, True,
        )

    async def test_scenario_33_exactly_one_fix_task_is_filed(self, scenes) -> None:
        scene = await scenes()
        scene.runner.problem = TreeProblem.OVER_BUDGET

        await scene.red(T)
        wait = MergeKnownRedConfig().fix_filing_wait_secs
        await scene.book_scene.book.tick(scene.book_scene.clock.advance(seconds=wait + 1))

        assert len(scene.book_scene.filer.breaks) == 1
        assert scene.entries()[T].fix_task_id == FIX_TASK

    async def test_scenario_25_a_non_collecting_file_is_recorded_owned_and_never_covered(self, scenes) -> None:
        scene = await scenes()

        first = await scene.red(NON_COLLECTING)

        assert isinstance(first, MergeOutcome) and first.status == 'blocked'
        assert scene.runner.calls == []
        entry = scene.entries()[NON_COLLECTING]
        assert (entry.armed_by, entry.collects, entry.fix_task_id, entry.first_red_sha) == (
            ArmSource.PROBE, False, FIX_TASK, MAIN,
        )
        assert NON_COLLECTING not in scene.book_scene.book.cover_for(MAIN, member_task_ids=()).checks

        later = await scene.red(NON_COLLECTING, answer=MainProbeAnswer.NOT_MAIN)

        assert isinstance(later, MergeOutcome) and later.status == 'blocked'
        assert scene.runner.calls == []

    async def test_a_non_collecting_check_beside_armed_ones_is_probed_and_armed(self, scenes) -> None:
        scene = await scenes()
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T, NON_COLLECTING)

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        entries = scene.entries()
        assert entries[T].armed_by is ArmSource.ROOT_CONTROL
        assert (entries[NON_COLLECTING].armed_by, entries[NON_COLLECTING].collects) == (ArmSource.PROBE, False)


V1 = file_check('v1')
V2 = file_check('v2')
PRINTED_V1 = 'FAILED pkg/tests/test_probe.py::test_v1 - AssertionError'
PRINTED_V2 = 'FAILED pkg/tests/test_probe.py::test_v2 - AssertionError'
PROBE_ARM_DEFECT = 'followup:15225:ec36ee048080aa07'
HOOK_RAISED = 'the confirmed main-break hook raised'


def _signature_red() -> VerifyResult:
    """A merge red failing V1 then V2 with no junit ids, so the merge-role probe compares signatures."""
    return replace(
        _red(V1, V2), test_output=f'{PRINTED_V1}\n{PRINTED_V2}\n2 failed in 1.00s\n', cause_hint=PRINTED_V1,
        failing_test_ids=None, failing_test_ids_by_module=None,
    )


MAIN_FAILING_V1 = VerifyResult(
    passed=False, test_output=f'{PRINTED_V1}\n1 failed in 1.00s\n', lint_output='', type_output='',
    summary='Failures: main', cause_hint=PRINTED_V1, category='test_failure',
)
PKG_MODULE = ModuleConfig('pkg', 'pytest tests', None, None)
PROBE_FILE = 'pkg/tests/test_probe.py'
UNCONFIRMABLE_GATE_DEFECT = 'followup:15254:c1d507939e1153b8'
CROSS_MODULE_DEFECT = 'followup:15254:3d2f3f4729ba382a'

#: Module a's check, and the line both module a's red and main print for a failure under the same relative id.
A_CHECK = FileCheck(Check(CheckKind.TEST, None, 'tests/test_x.py::test_y'), 'a/tests/test_x.py')
PRINTED_RELATIVE = 'FAILED tests/test_x.py::test_y - AssertionError'
MAIN_FAILING_RELATIVE = replace(
    MAIN_FAILING_V1, test_output=f'{PRINTED_RELATIVE}\n1 failed in 1.00s\n', cause_hint=PRINTED_RELATIVE,
)
MODULE_A = ModuleConfig('a', 'pytest tests', None, None)
MODULE_B = ModuleConfig('b', 'pytest tests', None, None)
B_TEST_Y = 'b/tests/test_x.py::test_y'
#: The relative path ``tests/test_x.py`` under both modules, so the confirm gate's attribution is ambiguous.
TEST_X_IN_BOTH = ('a/tests/test_x.py', 'b/tests/test_x.py')


def _module_a_red() -> VerifyResult:
    """Module a's test leg red on ``tests/test_x.py::test_y``, printed module-relative with no junit ids."""
    return VerifyResult(
        passed=False, test_output=f'{PRINTED_RELATIVE}\n1 failed in 1.00s\n', lint_output='', type_output='',
        summary='pytest failed', category='test_failure', cause_hint=PRINTED_RELATIVE,
        failing_test_ids=None, failing_test_ids_by_module=None,
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(VerifyUnit(module_leg_name('a', Leg.TEST), UnitTier.MODULE, None, UnitOutcome.RAN_RED),),
    )


@pytest.mark.medium
class TestAProbeArmsOnlyWhatMainFailed:
    """A red whose first failure is main's and whose second is its own arms only main's (K1, PRD §6.13).

    Medium: the real probe's record sink reads main's commit time with ``git show``.
    """

    @pytest.mark.defect(PROBE_ARM_DEFECT)
    async def test_a_fresh_signature_probe_arms_only_the_check_main_printed_failing(self, scenes) -> None:
        scene = await scenes(verify_admission_enabled=False, module_configs=[PKG_MODULE])
        scene.runner.problem = TreeProblem.OVER_BUDGET

        outcome = await scene.red_probed_by_main(
            _signature_red(), V1, V2, main=MAIN_FAILING_V1, probe_files=[PROBE_FILE],
            main_ids={'pkg': [V1.run_check.test_id]}, module_prints={'pkg': (f'{PRINTED_V1}\n1 failed\n',)},
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        entries = scene.entries()
        assert V2 not in entries
        assert (entries[V1].armed_by, entries[V1].first_red_sha, entries[V1].fix_task_id) == (
            ArmSource.PROBE, MAIN, FIX_TASK,
        )

    @pytest.mark.defect(UNCONFIRMABLE_GATE_DEFECT)
    async def test_an_unconfirmable_confirm_gate_confirms_but_arms_nothing(self, scenes, caplog) -> None:
        caplog.set_level(logging.WARNING, logger='orchestrator.merge_lane')
        scene = await scenes(verify_admission_enabled=False)
        scene.runner.problem = TreeProblem.OVER_BUDGET

        outcome = await scene.red_probed_by_main(_signature_red(), V1, V2, main=MAIN_FAILING_V1)

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert len(scene.book_scene.filer.breaks) == 1
        assert scene.entries() == {}
        assert HOOK_RAISED not in caplog.text, 'the PROBE arm ran and chose to arm nothing'

    async def test_a_mixed_confirm_rerun_arms_only_the_check_that_failed_again(self, scenes) -> None:
        scene = await scenes(verify_admission_enabled=False, module_configs=[PKG_MODULE])
        scene.runner.problem = TreeProblem.OVER_BUDGET
        main = replace(MAIN_FAILING_V1, test_output=f'{PRINTED_V1}\n{PRINTED_V2}\n2 failed in 1.00s\n')

        outcome = await scene.red_probed_by_main(
            _signature_red(), V1, V2, main=main, probe_files=[PROBE_FILE],
            main_ids={'pkg': [V1.run_check.test_id]}, module_prints={'pkg': (f'{PRINTED_V1}\n1 failed\n',)},
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        entries = scene.entries()
        assert V2 not in entries
        assert (entries[V1].armed_by, entries[V1].first_red_sha, entries[V1].fix_task_id) == (
            ArmSource.PROBE, MAIN, FIX_TASK,
        )

    async def test_a_check_failed_again_on_either_confirm_attempt_is_armed(self, scenes) -> None:
        scene = await scenes(verify_admission_enabled=False, module_configs=[PKG_MODULE])
        scene.runner.problem = TreeProblem.OVER_BUDGET
        main = replace(MAIN_FAILING_V1, test_output=f'{PRINTED_V1}\n{PRINTED_V2}\n2 failed in 1.00s\n')

        outcome = await scene.red_probed_by_main(
            _signature_red(), V1, V2, main=main, probe_files=[PROBE_FILE],
            main_ids={'pkg': [_run_id(V1), _run_id(V2)]},
            module_prints={'pkg': (f'{PRINTED_V1}\n{PRINTED_V2}\n2 failed\n', f'{PRINTED_V1}\n1 failed\n')},
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert {check: entry.armed_by for check, entry in scene.entries().items()} == {
            V1: ArmSource.PROBE, V2: ArmSource.PROBE,
        }

    @pytest.mark.defect(CROSS_MODULE_DEFECT)
    async def test_another_modules_failure_under_the_same_relative_id_arms_nothing(self, scenes) -> None:
        scene = await scenes(verify_admission_enabled=False, module_configs=[MODULE_A, MODULE_B])
        scene.runner.problem = TreeProblem.OVER_BUDGET

        outcome = await scene.red_probed_by_main(
            _module_a_red(), A_CHECK, main=MAIN_FAILING_RELATIVE, probe_files=['b/tests/test_x.py'],
            main_ids={'b': [B_TEST_Y]}, module_prints={'b': (f'FAILED {B_TEST_Y} - AssertionError\n1 failed\n',)},
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert len(scene.book_scene.filer.breaks) == 1
        assert scene.entries() == {}

    async def test_an_id_under_two_modules_rerun_in_the_other_module_arms_nothing(self, scenes, caplog) -> None:
        caplog.set_level(logging.WARNING, logger='orchestrator.verify')
        scene = await scenes(verify_admission_enabled=False, module_configs=[MODULE_B, MODULE_A])
        scene.runner.problem = TreeProblem.OVER_BUDGET

        outcome = await scene.red_probed_by_main(
            _module_a_red(), A_CHECK, main=MAIN_FAILING_RELATIVE, probe_files=TEST_X_IN_BOTH,
            main_ids={'b': [B_TEST_Y]}, module_prints={'b': (f'FAILED {B_TEST_Y} - AssertionError\n1 failed\n',)},
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert len(scene.book_scene.filer.breaks) == 1
        assert scene.entries() == {}
        assert "using 'b'" in caplog.text

    async def test_an_id_under_two_modules_arms_the_check_of_the_module_rerun_first(self, scenes, caplog) -> None:
        """``verify.py::_group_node_ids_by_subproject``'s first candidate picks the module, not main's output."""
        caplog.set_level(logging.WARNING, logger='orchestrator.verify')
        scene = await scenes(verify_admission_enabled=False, module_configs=[MODULE_A, MODULE_B])
        scene.runner.problem = TreeProblem.OVER_BUDGET
        a_test_y = _run_id(A_CHECK)

        outcome = await scene.red_probed_by_main(
            _module_a_red(), A_CHECK, main=MAIN_FAILING_RELATIVE, probe_files=TEST_X_IN_BOTH,
            main_ids={'a': [a_test_y]}, module_prints={'a': (f'FAILED {a_test_y} - AssertionError\n1 failed\n',)},
        )

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert scene.entries()[A_CHECK].armed_by is ArmSource.PROBE
        assert "using 'a'" in caplog.text

    @pytest.mark.defect(PROBE_ARM_DEFECT)
    async def test_a_signature_cache_hit_confirms_but_arms_nothing(self, scenes, caplog) -> None:
        caplog.set_level(logging.WARNING, logger='orchestrator.merge_lane')
        scene = await scenes(verify_admission_enabled=False)
        scene.runner.problem = TreeProblem.OVER_BUDGET
        red = _signature_red()
        script_bare_main(red, fails=True, main_sha=MAIN)

        outcome = await scene.red_probed_by_main(red, V1, V2)

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert len(scene.book_scene.filer.breaks) == 1
        assert scene.entries() == {}
        assert HOOK_RAISED not in caplog.text, 'the PROBE arm ran and chose to arm nothing'


class TestNothingArmsWithoutAConfirmation:
    async def test_a_probe_answering_not_main_arms_nothing(self, scenes) -> None:
        scene = await scenes()
        scene.runner.problem = TreeProblem.OVER_BUDGET

        await scene.red(T, answer=MainProbeAnswer.NOT_MAIN)

        assert scene.entries() == {}
        assert scene.book_scene.filer.breaks == []

    async def test_a_log_mode_red_arms_nothing_even_when_the_probe_confirms(self, scenes) -> None:
        scene = await scenes(KnownRedMode.LOG)
        scene.runner.failing = frozenset({T.test_id})

        outcome = await scene.red(T)

        assert isinstance(outcome, MergeOutcome) and outcome.status == 'blocked'
        assert scene.entries() == {}
        assert len(scene.book_scene.filer.breaks) == 1


class TestArmConfirmed:
    """The collects split every confirmed arm shares, called directly on a book (task 12440)."""

    async def test_an_audit_arm_records_its_source_commit_and_last_green(self, tmp_path) -> None:
        scene = await make_book(tmp_path)

        await arm_confirmed(
            scene.book, (T, NON_COLLECTING), MAIN, source=ArmSource.AUDIT, last_green_sha=LAST_GREEN,
        )

        entries = {entry.check: entry for entry in scene.book.open()}
        assert {check: entry.collects for check, entry in entries.items()} == {T: True, NON_COLLECTING: False}
        assert all(
            (entry.armed_by, entry.first_red_sha, entry.last_green_sha, entry.fix_task_id)
            == (ArmSource.AUDIT, MAIN, LAST_GREEN, None)
            for entry in entries.values()
        )

    async def test_arm_from_probe_still_arms_with_probe_and_its_fix_task(self, tmp_path) -> None:
        scene = await make_book(tmp_path)

        verdict = MainProbeVerdict(
            MainProbeAnswer.PREEXISTING, MAIN, failed_twice_on_main=frozenset({_run_id(T)}),
        )

        await arm_from_probe(scene.book, (T,), verdict, FIX_TASK)

        (entry,) = scene.book.open()
        assert (entry.check, entry.armed_by, entry.fix_task_id, entry.first_red_sha, entry.last_green_sha) == (
            T, ArmSource.PROBE, FIX_TASK, MAIN, None,
        )

    async def test_arm_from_probe_arms_nothing_main_did_not_fail_twice(self, tmp_path) -> None:
        scene = await make_book(tmp_path)
        verdict = MainProbeVerdict(
            MainProbeAnswer.PREEXISTING, MAIN, failed_twice_on_main=frozenset({'pkg/tests/test_other.py::test_x'}),
        )

        await arm_from_probe(scene.book, (T, NON_COLLECTING), verdict, FIX_TASK)

        assert scene.book.open() == ()

    async def test_arm_from_probe_ignores_a_module_relative_spelling(self, tmp_path) -> None:
        scene = await make_book(tmp_path)
        verdict = MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN, failed_twice_on_main=frozenset({T.test_id}))

        await arm_from_probe(scene.book, (T,), verdict, FIX_TASK)

        assert scene.book.open() == ()
