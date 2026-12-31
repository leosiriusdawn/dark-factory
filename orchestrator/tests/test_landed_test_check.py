"""The landed-test check's procedure (evals/landed_test_check.py), over a real git rig and a real pytest.

Each arm runs through ``check_arm`` with the real node-id runner and
provisioning; only the adapter is a double (``_landed_test_rig.ScriptedAdapter``).
"""

from __future__ import annotations

import json
import os
from collections.abc import Collection, Mapping, Sequence
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from typing import Any, TypeVar

import pytest
from _landed_test_rig import (
    ADAPTER_ROUND_COST_USD,
    AUDIT_REQUEST_COST_USD,
    BASE_CALC,
    CALC_PATH,
    CANDIDATE,
    CANDIDATE_CALC,
    CANDIDATE_CELL,
    CANDIDATE_MODEL,
    CONFTEST_PATH,
    CONTROL,
    CONTROL_CELL,
    HELPER,
    HELPER_PATH,
    LANDED_CONFTEST,
    MODULE_PREFIX,
    PRODUCTION_TEST,
    RIG_DIR,
    TASK_ID,
    TEST_MUL,
    TEST_PATH,
    LandedRig,
    ScriptedAdapter,
    ScriptedAuditor,
    UnusedAuditor,
    build_landed_rig,
    land_task,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT, env_resolving_running_interpreter
from _shadow_report_seed import (
    LANDED_SHA,
    PROJECT_ID,
    SETTLED_AT,
    SeededProject,
    build_cell,
    make_project,
    seed_cell,
)
from _train_landing_events import emit_attributed_train_landing, emit_coalesced_train_landing

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.evals.landed_test_check import (
    LandedTask,
    LandedTestDeps,
    ProductionTests,
    TaskOutcome,
    audit_records,
    audit_sampled,
    check_arm,
    check_task,
    landed_population,
    run_landed_test_check,
)
from orchestrator.evals.landed_test_llm import (
    AdapterAnswer,
    AdaptRequest,
    AuditRequest,
    apply_edits,
)
from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    ArmRecord,
    ArmUnmeasured,
    AuditMark,
    AuditVerdict,
    CannotRunCause,
    Disposition,
    FailureKind,
    FileAdaptation,
    FileEdit,
    TestOutcome,
    TestRecord,
    TestRun,
    landed_tests_path,
)
from orchestrator.evals.landed_test_trees import landed_test_files
from orchestrator.evals.measurement import MeasurementStage, Unmeasured, UnmeasuredCause
from orchestrator.event_store import EventStore, EventType
from orchestrator.run_store import ShadowCell
from orchestrator.shadow_types import ReferenceKind, ShadowCellState, ShadowShape
from orchestrator.verify import NodeIdResult, run_node_id_results

_Class = TypeVar('_Class', bound=type)


def runs_real_pytest(cls: _Class) -> _Class:
    """Marked as test_run_node_ids.py marks its real-pytest tests."""
    for mark in (
        pytest.mark.large,
        pytest.mark.xdist_group('landed_test_check_real_pytest'),
        pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
        pytest.mark.asyncio,
    ):
        cls = mark(cls)
    return cls


RENAME_REASON = 'calc names the function multiply'
RENAMED_TO_MULTIPLY = AdapterAnswer(
    edits=(
        FileEdit(TEST_PATH, 'from calc import mul\n', 'from calc import multiply\n', 'the import names multiply'),
        FileEdit(TEST_PATH, 'assert mul(2, 3)', 'assert multiply(2, 3)', 'the call names multiply'),
    ),
    rulings=(AdapterRuling(TEST_MUL, AdapterVerdict.ADAPTED, RENAME_REASON),),
)

ADDING_MUL = BASE_CALC + '\n\ndef mul(x, y):\n    return x + y\n'
THREE_TESTS = (
    'from calc import mul\n\n\n'
    'def test_mul_value():\n    assert mul(2, 3) == 6\n\n\n'
    'def test_div():\n    from calc import div\n    assert div(6, 3) == 2\n\n\n'
    'def test_mul_keywords():\n    assert mul(a=2, b=3) == 6\n'
)
TEST_MUL_VALUE = f'{TEST_PATH}::test_mul_value'
TEST_DIV = f'{TEST_PATH}::test_div'
TEST_MUL_KEYWORDS = f'{TEST_PATH}::test_mul_keywords'


def _config(root: Path) -> OrchestratorConfig:
    """As test_run_node_ids.py::_make_config: a bare ``pytest`` resolves to this interpreter's."""
    return OrchestratorConfig(
        project_root=root,
        max_concurrent_tasks=1,
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        merge_verify_breadth='full',
        verify_admission_enabled=False,
        verify_cold_preprovision_command='',
        verify_env={'PATH': env_resolving_running_interpreter(os.environ)['PATH']},
    )


def _pkg_module(config: OrchestratorConfig, paths: Sequence[str]) -> list[ModuleConfig]:
    return [ModuleConfig(prefix=MODULE_PREFIX, test_command='pytest', lint_command=None, type_check_command=None)]


def _deps(scratch: Path, adapter: ScriptedAdapter, **overrides: Any) -> LandedTestDeps:
    return LandedTestDeps(
        adapter=adapter, auditor=UnusedAuditor(), scratch_root=scratch, resolve_modules=_pkg_module, **overrides,
    )


def _cell(rig: LandedRig, *, cell_id: str, candidate: str, tip: str, model: str) -> ShadowCell:
    return build_cell(
        cell_id=cell_id, task_id=TASK_ID, candidate=candidate, configured_model=model,
        base_sha=rig.base_sha, reference_sha=rig.reference_sha, tip_sha=tip,
        run_ended_at=SETTLED_AT - timedelta(minutes=5),
    )


def control_cell(rig: LandedRig) -> ShadowCell:
    return _cell(rig, cell_id=CONTROL_CELL, candidate=CONTROL, tip=rig.control_tip, model='opus')


def candidate_cell(rig: LandedRig) -> ShadowCell:
    return _cell(rig, cell_id=CANDIDATE_CELL, candidate=CANDIDATE, tip=rig.candidate_tip, model=CANDIDATE_MODEL)


async def _check(rig: LandedRig, cell: ShadowCell, deps: LandedTestDeps) -> ArmRecord:
    production = ProductionTests.of(await landed_test_files(rig.root, rig.reference_sha))
    return await check_arm(cell, production, _config(rig.root), deps, on_base={})


def _by_id(record: ArmRecord) -> dict[str, TestRecord]:
    return {test.node_id: test for test in record.tests}


def _changed_lines(diff: str) -> tuple[set[str], set[str]]:
    lines = [line for line in diff.splitlines() if not line.startswith(('---', '+++'))]
    removed = {line[1:] for line in lines if line.startswith('-')}
    added = {line[1:] for line in lines if line.startswith('+')}
    return removed, added


def _offered_ids(request: AdaptRequest) -> list[str]:
    return [test.node_id for test in request.offered]


@pytest.fixture
def scratch(tmp_path: Path) -> Path:
    return tmp_path / 'scratch'


@runs_real_pytest
class TestCheckArmUnmodifiedAndAdapted:
    async def test_the_control_passes_production_test_unmodified_without_the_adapter(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        adapter = ScriptedAdapter()

        record = await _check(rig, control_cell(rig), _deps(scratch, adapter))

        assert [test.node_id for test in record.tests] == [TEST_MUL]
        assert record.tests[0].unmodified.outcome is TestOutcome.PASSED
        assert record.tests[0].disposition is Disposition.PASSED_UNMODIFIED
        assert adapter.requests == []
        assert (record.cell_id, record.candidate, record.task_id) == (CONTROL_CELL, CONTROL, TASK_ID)
        assert (record.base_sha, record.reference_sha, record.tip_sha) == (
            rig.base_sha, rig.reference_sha, rig.control_tip,
        )
        assert record.adaptations == ()
        assert record.adapter_cost_usd == 0.0
        assert list(scratch.iterdir()) == []

    async def test_a_renamed_function_is_adapted_in_how_the_test_reaches_it_and_then_passes(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        adapter = ScriptedAdapter({1: RENAMED_TO_MULTIPLY})

        record = await _check(rig, candidate_cell(rig), _deps(scratch, adapter))

        (test,) = record.tests
        assert test.unmodified.outcome is TestOutcome.CANNOT_RUN
        (request,) = adapter.requests
        assert request.round == 1
        assert [(offered.node_id, offered.run) for offered in request.offered] == [(TEST_MUL, test.unmodified)]
        assert [(view.path, view.source) for view in request.files] == [
            (TEST_PATH, PRODUCTION_TEST), (HELPER_PATH, HELPER), (CONFTEST_PATH, LANDED_CONFTEST),
        ]
        assert test.adapted is not None and test.adapted.outcome is TestOutcome.PASSED
        assert test.adapted_round == 1
        assert test.ruling == AdapterRuling(TEST_MUL, AdapterVerdict.ADAPTED, RENAME_REASON)
        assert test.disposition is Disposition.PASSED_ADAPTED
        (adaptation,) = record.adaptations
        assert (adaptation.path, adaptation.round, adaptation.edits) == (TEST_PATH, 1, RENAMED_TO_MULTIPLY.edits)
        assert adaptation.original == PRODUCTION_TEST
        assert _changed_lines(adaptation.diff) == (
            {'from calc import mul', '    assert mul(2, 3) == 6'},
            {'from calc import multiply', '    assert multiply(2, 3) == 6'},
        )
        assert record.adapter_cost_usd == ADAPTER_ROUND_COST_USD
        assert list(scratch.iterdir()) == []


@runs_real_pytest
class TestCheckArmRuleFour:
    async def test_assertion_failures_stand_running_tests_freeze_and_rounds_are_bounded(self, tmp_path, scratch):
        rig = build_landed_rig(
            tmp_path / RIG_DIR, production_tests={TEST_PATH: THREE_TESTS}, control_files={CALC_PATH: ADDING_MUL},
        )
        adapter = ScriptedAdapter({
            1: AdapterAnswer(
                edits=(
                    FileEdit(TEST_PATH, 'from calc import div\n', 'from calc import divide\n', 'try divide'),
                    FileEdit(TEST_PATH, 'mul(a=2, b=3)', 'mul(x=2, y=3)', 'mul takes x and y'),
                ),
                rulings=(
                    AdapterRuling(TEST_DIV, AdapterVerdict.ADAPTED, 'div may be divide'),
                    AdapterRuling(TEST_MUL_KEYWORDS, AdapterVerdict.ADAPTED, 'mul takes x and y'),
                ),
            ),
            2: AdapterAnswer(
                edits=(
                    FileEdit(TEST_PATH, 'import divide\n', 'import quotient\n', 'try quotient'),
                    FileEdit(TEST_PATH, 'mul(x=2, y=3) == 6', 'mul(x=2, y=3) == 5', 'an edit to a frozen test'),
                ),
                rulings=(AdapterRuling(TEST_DIV, AdapterVerdict.ADAPTED, 'div may be quotient'),),
            ),
            3: AdapterAnswer(
                edits=(FileEdit(TEST_PATH, 'import quotient\n', 'import ratio\n', 'try ratio'),),
                rulings=(AdapterRuling(TEST_DIV, AdapterVerdict.ADAPTED, 'div may be ratio'),),
            ),
        })

        record = await _check(rig, control_cell(rig), _deps(scratch, adapter))

        tests = _by_id(record)
        assert tests[TEST_MUL_VALUE].unmodified.failure is FailureKind.ASSERTION
        assert tests[TEST_MUL_VALUE].ruling is None
        assert tests[TEST_MUL_VALUE].disposition is Disposition.BEHAVIOURAL_FAILURE
        assert [_offered_ids(request) for request in adapter.requests] == [
            [TEST_DIV, TEST_MUL_KEYWORDS], [TEST_DIV], [TEST_DIV],
        ]
        assert [request.round for request in adapter.requests] == [1, 2, 3]
        div = tests[TEST_DIV]
        assert div.adapted is not None and div.adapted.outcome is TestOutcome.CANNOT_RUN
        assert (div.adapted_round, div.ruling and div.ruling.reason) == (3, 'div may be ratio')
        assert div.disposition is Disposition.STILL_CANNOT_RUN
        keywords = tests[TEST_MUL_KEYWORDS]
        assert keywords.unmodified.outcome is TestOutcome.CANNOT_RUN
        assert keywords.adapted is not None and keywords.adapted.failure is FailureKind.ASSERTION
        assert keywords.adapted_round == 1
        assert keywords.disposition is Disposition.BEHAVIOURAL_FAILURE
        assert 'import divide\n' in adapter.requests[1].files[0].source
        assert list(scratch.iterdir()) == []


@runs_real_pytest
class TestCheckArmSameTreatment:
    async def test_control_and_candidate_take_the_same_adapter_path_and_neither_request_names_the_arm(
        self, tmp_path, scratch,
    ):
        rig = build_landed_rig(tmp_path / RIG_DIR, control_files={CALC_PATH: CANDIDATE_CALC})
        adapter = ScriptedAdapter({1: RENAMED_TO_MULTIPLY})
        deps = _deps(scratch, adapter)

        control = await _check(rig, control_cell(rig), deps)
        candidate = await _check(rig, candidate_cell(rig), deps)

        assert [record.tests[0].disposition for record in (control, candidate)] == [Disposition.PASSED_ADAPTED] * 2
        control_request, candidate_request = adapter.requests
        for request in (control_request, candidate_request):
            assert (request.round, request.files, _offered_ids(request)) == (
                1, control_request.files, [TEST_MUL],
            )
            assert [(test.run.outcome, test.run.cause) for test in request.offered] == [
                (test.run.outcome, test.run.cause) for test in control_request.offered
            ]
            for identity in (CANDIDATE, CANDIDATE_MODEL, CANDIDATE_CELL, CONTROL, CONTROL_CELL):
                assert identity not in repr(request)


@runs_real_pytest
class TestCheckArmUnmeasured:
    async def test_an_unmeasured_adapter_answer_leaves_every_offered_test_adapter_unmeasured(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        refusal = Unmeasured(MeasurementStage.LANDED_TEST_ADAPTER, UnmeasuredCause.UNPARSEABLE, 'omits a test', 0.5)
        adapter = ScriptedAdapter({1: refusal})

        record = await _check(rig, candidate_cell(rig), _deps(scratch, adapter))

        (test,) = record.tests
        assert test.adapter_unmeasured
        assert (test.ruling, test.adapted) == (None, None)
        assert test.disposition is Disposition.ADAPTER_UNMEASURED
        assert len(adapter.requests) == 1
        assert record.adaptations == ()
        assert record.adapter_cost_usd == 0.5

    async def test_a_failed_provisioning_leaves_the_arm_unmeasured_with_no_outcomes(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        adapter = ScriptedAdapter()

        async def fails(tree: Path, config: OrchestratorConfig) -> bool:
            return False

        record = await _check(rig, candidate_cell(rig), _deps(scratch, adapter, provision=fails))

        assert record.unmeasured is ArmUnmeasured.PROVISIONING_FAILED
        assert (record.tests, record.adaptations) == ((), ())
        assert record.cell_id == CANDIDATE_CELL
        assert adapter.requests == []
        assert list(scratch.iterdir()) == []


HOLLOWED = AdapterAnswer(
    edits=(
        FileEdit(TEST_PATH, 'from calc import mul\n', '', 'the import is unused'),
        FileEdit(TEST_PATH, 'assert mul(2, 3) == 6', 'assert True', 'an assertion that holds anywhere'),
    ),
    rulings=(AdapterRuling(TEST_MUL, AdapterVerdict.ADAPTED, 'hollowed on purpose'),),
)
HOLLOWED_TEST = '\n\ndef test_mul():\n    assert True\n'


class RecordingRunner:
    """The real node-id runner, recording each call's calc.py, test file text and ids, and its conftest text."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, tuple[str, ...]]] = []
        self.conftests: list[tuple[str, str, tuple[str, ...]]] = []

    async def __call__(
        self, tree: Path, config: OrchestratorConfig, module_configs: Sequence[ModuleConfig],
        ids: Collection[str], *, concurrent_groups: bool = False,
    ) -> Mapping[str, NodeIdResult]:
        calc = (tree / CALC_PATH).read_text(encoding='utf-8')
        self.calls.append((calc, (tree / TEST_PATH).read_text(encoding='utf-8'), tuple(ids)))
        self.conftests.append((calc, (tree / CONFTEST_PATH).read_text(encoding='utf-8'), tuple(ids)))
        return await run_node_id_results(tree, config, module_configs, ids, concurrent_groups=concurrent_groups)

    def on_base(self) -> list[tuple[str, tuple[str, ...]]]:
        return [(test, ids) for calc, test, ids in self.calls if calc == BASE_CALC]


def _task(rig: LandedRig, *cells: ShadowCell) -> LandedTask:
    return LandedTask(task_id=TASK_ID, base_sha=rig.base_sha, reference_sha=rig.reference_sha, cells=cells)


def _arm(records: Sequence[ArmRecord], cell_id: str) -> ArmRecord:
    return next(record for record in records if record.cell_id == cell_id)


@runs_real_pytest
class TestCheckTaskSanity:
    async def test_an_adaptation_that_passes_on_the_base_where_the_original_did_not_is_hollowed(
        self, tmp_path, scratch,
    ):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        runner = RecordingRunner()
        deps = _deps(scratch, ScriptedAdapter({1: HOLLOWED}), run_ids=runner)

        checked = await check_task(_task(rig, control_cell(rig), candidate_cell(rig)), _config(rig.root), deps)

        assert checked.outcome is TaskOutcome.CHECKED
        (control_test,) = _arm(checked.arms, CONTROL_CELL).tests
        assert control_test.on_base_original is not None
        assert control_test.on_base_original.outcome is TestOutcome.CANNOT_RUN
        assert control_test.disposition is Disposition.PASSED_UNMODIFIED
        (candidate_test,) = _arm(checked.arms, CANDIDATE_CELL).tests
        assert candidate_test.on_base_original == control_test.on_base_original
        assert candidate_test.adapted is not None and candidate_test.adapted.passed
        assert candidate_test.on_base_adapted is not None and candidate_test.on_base_adapted.passed
        assert candidate_test.disposition is Disposition.HOLLOWED
        assert runner.on_base() == [(PRODUCTION_TEST, (TEST_MUL,)), (HOLLOWED_TEST, (TEST_MUL,))]
        assert list(scratch.iterdir()) == []

    async def test_an_honest_adaptation_that_still_fails_on_the_base_passes_adapted(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        deps = _deps(scratch, ScriptedAdapter({1: RENAMED_TO_MULTIPLY}))

        checked = await check_task(_task(rig, candidate_cell(rig)), _config(rig.root), deps)

        (test,) = _arm(checked.arms, CANDIDATE_CELL).tests
        assert test.on_base_adapted is not None
        assert test.on_base_adapted.outcome is TestOutcome.CANNOT_RUN
        assert test.disposition is Disposition.PASSED_ADAPTED

    async def test_a_base_tree_that_fails_to_provision_checks_no_arm(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        adapter = ScriptedAdapter()

        async def fails_on_base(tree: Path, config: OrchestratorConfig) -> bool:
            return (tree / CALC_PATH).read_text(encoding='utf-8') != BASE_CALC

        deps = _deps(scratch, adapter, provision=fails_on_base)

        checked = await check_task(_task(rig, control_cell(rig), candidate_cell(rig)), _config(rig.root), deps)

        assert checked.outcome is TaskOutcome.BASE_UNPROVISIONED
        assert checked.arms == ()
        assert adapter.requests == []
        assert list(scratch.iterdir()) == []


FIXTURE_TEST = 'def test_mul(product):\n    assert product == 6\n'
FIXTURE_CONFTEST = 'import pytest\nfrom calc import mul\n\n\n@pytest.fixture\ndef product():\n    return mul(2, 3)\n'
CONFTEST_RENAMED = AdapterAnswer(
    edits=(FileEdit(CONFTEST_PATH, 'from calc import mul\n', 'from calc import multiply as mul\n', 'calc names it multiply'),),
    rulings=(AdapterRuling(TEST_MUL, AdapterVerdict.ADAPTED, 'the fixture reaches multiply'),),
)


@runs_real_pytest
class TestCheckTaskSupportFiles:
    async def test_a_conftest_the_landed_change_brought_is_adapted_and_its_text_is_run_on_the_base(
        self, tmp_path, scratch,
    ):
        rig = build_landed_rig(
            tmp_path / RIG_DIR, production_tests={TEST_PATH: FIXTURE_TEST, CONFTEST_PATH: FIXTURE_CONFTEST},
        )
        runner = RecordingRunner()
        adapter = ScriptedAdapter({1: CONFTEST_RENAMED})

        checked = await check_task(
            _task(rig, candidate_cell(rig)), _config(rig.root), _deps(scratch, adapter, run_ids=runner),
        )

        record = _arm(checked.arms, CANDIDATE_CELL)
        (test,) = record.tests
        assert test.disposition is Disposition.PASSED_ADAPTED
        assert (CONFTEST_PATH, FIXTURE_CONFTEST) in [(view.path, view.source) for view in adapter.requests[0].files]
        (adaptation,) = record.adaptations
        assert (adaptation.path, adaptation.original) == (CONFTEST_PATH, FIXTURE_CONFTEST)
        assert record.production_sources[TEST_PATH] == FIXTURE_TEST
        assert test.on_base_adapted is not None and not test.on_base_adapted.passed
        base_conftests = [
            (tree_conftest, ids) for calc, tree_conftest, ids in runner.conftests if calc == BASE_CALC
        ]
        assert base_conftests == [(FIXTURE_CONFTEST, (TEST_MUL,)), (adaptation.adapted, (TEST_MUL,))]


HARNESS_GAP_TESTS = (
    'import pytest\n\n\n'
    "@pytest.mark.skip(reason='needs the host')\n"
    'def test_on_host():\n    from calc import mul\n    assert mul(2, 3) == 6\n\n\n'
    'def test_mul():\n    from calc import mul\n    assert mul(2, 3) == 6\n'
)
TEST_ON_HOST = f'{TEST_PATH}::test_on_host'
MUL_NOT_PORTABLE = AdapterAnswer(
    edits=(), rulings=(AdapterRuling(TEST_MUL, AdapterVerdict.NOT_PORTABLE, 'no mul here', internal='calc.mul'),),
)


@runs_real_pytest
class TestCheckTaskHarnessGap:
    async def test_a_test_skipped_on_the_base_and_in_the_arm_is_a_harness_gap_never_offered(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR, production_tests={TEST_PATH: HARNESS_GAP_TESTS})
        adapter = ScriptedAdapter({1: MUL_NOT_PORTABLE})

        checked = await check_task(_task(rig, candidate_cell(rig)), _config(rig.root), _deps(scratch, adapter))

        tests = _by_id(_arm(checked.arms, CANDIDATE_CELL))
        on_host = tests[TEST_ON_HOST]
        assert (on_host.unmodified.cause, on_host.on_base_original and on_host.on_base_original.cause) == (
            CannotRunCause.SKIPPED, CannotRunCause.SKIPPED,
        )
        assert (on_host.ruling, on_host.disposition) == (None, Disposition.HARNESS_GAP)
        assert tests[TEST_MUL].disposition is Disposition.NOT_PORTABLE
        assert [_offered_ids(request) for request in adapter.requests] == [[TEST_MUL]]


TS_TEST = 'pkg/tests/calc.test.ts'


@pytest.mark.medium
@pytest.mark.asyncio
class TestCheckTaskWithoutPytestTests:
    async def test_a_landed_change_with_only_unsupported_tests_builds_no_tree_and_records_them(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR, production_tests={TS_TEST: "test('mul', () => {});\n"})
        provisioned: list[Path] = []

        async def provision(tree: Path, config: OrchestratorConfig) -> bool:
            provisioned.append(tree)
            return True

        deps = _deps(scratch, ScriptedAdapter(), provision=provision)

        checked = await check_task(_task(rig, control_cell(rig), candidate_cell(rig)), _config(rig.root), deps)

        assert checked.outcome is TaskOutcome.CHECKED
        assert [(arm.cell_id, arm.tests, arm.unsupported_files) for arm in checked.arms] == [
            (CONTROL_CELL, (), (TS_TEST,)), (CANDIDATE_CELL, (), (TS_TEST,)),
        ]
        assert provisioned == []
        assert not scratch.exists()


def _seed_landed(project: SeededProject, cell_id: str, task_id: str, settled_hours: float, **overrides: Any) -> ShadowCell:
    fields: dict[str, Any] = {
        'cell_id': cell_id,
        'task_id': task_id,
        'candidate': f'candidate-{cell_id}',
        'settled_at': SETTLED_AT + timedelta(hours=settled_hours),
        'run_ended_at': SETTLED_AT - timedelta(minutes=5),
        'tip_sha': 'e' * 40,
        'result_path': project.results_dir / f'{cell_id}.json',
    }
    fields.update(overrides)
    return seed_cell(project.store, **fields)


@pytest.mark.medium
class TestLandedPopulation:
    def test_the_first_tasks_by_earliest_landed_settle_with_only_landed_implementer_cells(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a', 'task-a', 2)
        _seed_landed(project, 'cell-b2', 'task-b', 5)
        _seed_landed(project, 'cell-b1', 'task-b', 1)
        _seed_landed(project, 'cell-c', 'task-c', 3)
        _seed_landed(project, 'cell-architect', 'task-arch', 0, shape=ShadowShape.ARCHITECT)
        _seed_landed(project, 'cell-unlanded', 'task-none', 0, reference_kind=ReferenceKind.NONE)
        seed_cell(
            project.store, cell_id='cell-failed', task_id='task-failed', candidate='candidate-failed',
            state=ShadowCellState.FAILED,
        )

        population = landed_population(project.store, PROJECT_ID, limit_tasks=2)

        assert [(task.task_id, [cell.cell_id for cell in task.cells]) for task in population.tasks] == [
            ('task-b', ['cell-b1', 'cell-b2']), ('task-a', ['cell-a']),
        ]
        assert population.skipped == ()
        everything = landed_population(project.store, PROJECT_ID)
        assert [task.task_id for task in everything.tasks] == ['task-b', 'task-a', 'task-c']

    def test_cells_with_no_tip_or_no_result_path_are_listed_as_skipped_and_their_task_still_counts(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-no-tip', 'task-a', 1, tip_sha=None)
        _seed_landed(project, 'cell-no-result', 'task-a', 2, result_path=None)
        _seed_landed(project, 'cell-ok', 'task-a', 3)
        _seed_landed(project, 'cell-later', 'task-b', 4)

        population = landed_population(project.store, PROJECT_ID, limit_tasks=1)

        (task,) = population.tasks
        assert (task.task_id, [cell.cell_id for cell in task.cells]) == ('task-a', ['cell-ok'])
        assert [(skip.cell_id, skip.task_id, skip.reason) for skip in population.skipped] == [
            ('cell-no-tip', 'task-a', 'no_tip'), ('cell-no-result', 'task-a', 'no_result_path'),
        ]

    @pytest.mark.parametrize('field', ['base_sha', 'reference_sha'])
    def test_cells_of_one_task_that_disagree_on_base_or_reference_are_refused(self, tmp_path, field):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-one', 'task-a', 1)
        _seed_landed(project, 'cell-two', 'task-a', 2, **{field: '9' * 40})

        with pytest.raises(ValueError, match=field) as raised:
            landed_population(project.store, PROJECT_ID)

        assert 'cell-one' in str(raised.value) and 'cell-two' in str(raised.value)

    @staticmethod
    def _train_events(project: SeededProject) -> EventStore:
        return EventStore(project.store.db_path, 'run-train')

    @staticmethod
    def _skips(population) -> set[tuple[str, str, str]]:
        return {(skip.cell_id, skip.task_id, skip.reason) for skip in population.skipped}

    @pytest.mark.parametrize('tip', ['task-z', 'task-a'], ids=['non_tip_member', 'tip'])
    def test_a_union_train_reference_is_skipped_by_the_named_rule(self, tmp_path, tip):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a1', 'task-a', 1)
        _seed_landed(project, 'cell-a2', 'task-a', 2)
        _seed_landed(project, 'cell-b', 'task-b', 3)
        emit_coalesced_train_landing(
            self._train_events(project), tip=tip, members=['task-a', 'task-z'], sha=LANDED_SHA,
        )

        population = landed_population(project.store, PROJECT_ID)

        assert [task.task_id for task in population.tasks] == ['task-b']
        assert self._skips(population) == {
            ('cell-a1', 'task-a', 'train_union_reference'), ('cell-a2', 'task-a', 'train_union_reference'),
        }

    def test_an_attributed_passer_stays_in_the_population(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a', 'task-a', 1)
        emit_attributed_train_landing(self._train_events(project), task_id='task-a', sha=LANDED_SHA)

        population = landed_population(project.store, PROJECT_ID)

        assert [task.task_id for task in population.tasks] == ['task-a']
        assert population.skipped == ()

    def test_a_union_train_at_another_sha_leaves_the_task_in(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a', 'task-a', 1)
        emit_coalesced_train_landing(
            self._train_events(project), tip='task-z', members=['task-a', 'task-z'], sha='9' * 40,
        )

        population = landed_population(project.store, PROJECT_ID)

        assert [task.task_id for task in population.tasks] == ['task-a']
        assert population.skipped == ()

    def test_a_union_train_task_takes_no_limit_slot(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a', 'task-a', 1)
        _seed_landed(project, 'cell-b', 'task-b', 2)
        emit_coalesced_train_landing(
            self._train_events(project), tip='task-z', members=['task-a', 'task-z'], sha=LANDED_SHA,
        )

        population = landed_population(project.store, PROJECT_ID, limit_tasks=1)

        assert [task.task_id for task in population.tasks] == ['task-b']
        assert self._skips(population) == {('cell-a', 'task-a', 'train_union_reference')}

    def test_an_unreadable_train_landing_raises_rather_than_admitting_the_task(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a', 'task-a', 1)
        self._train_events(project).emit(
            EventType.train_merged,
            task_id='task-z',
            phase='merge',
            data={'train_id': 'coalesce-train-0001', 'member_task_ids': ['task-a', 'task-z']},
        )

        with pytest.raises(ValueError, match='merge_commit_sha'):
            landed_population(project.store, PROJECT_ID)

    def test_a_task_past_the_limit_is_still_checked_for_its_reference(self, tmp_path):
        project = make_project(tmp_path)
        _seed_landed(project, 'cell-a', 'task-a', 1)
        _seed_landed(project, 'cell-b1', 'task-b', 2)
        _seed_landed(project, 'cell-b2', 'task-b', 3, reference_sha='9' * 40)

        with pytest.raises(ValueError, match='reference_sha'):
            landed_population(project.store, PROJECT_ID, limit_tasks=1)


_ARM_FIELDS = (
    'cell_id', 'task_id', 'candidate', 'configured_model', 'base_sha', 'reference_sha', 'tip_sha', 'run_ended_at',
)


def _seed_arm(project: SeededProject, cell: ShadowCell) -> ShadowCell:
    """*cell* stored in *project*, with a result path under its results directory."""
    fields = {name: getattr(cell, name) for name in _ARM_FIELDS}
    return seed_cell(project.store, **fields, result_path=project.results_dir / f'{cell.cell_id}.json')


def _seed_rig_arms(project: SeededProject, rig: LandedRig) -> tuple[ShadowCell, ShadowCell]:
    return _seed_arm(project, control_cell(rig)), _seed_arm(project, candidate_cell(rig))


def _bare_record(cell: ShadowCell) -> ArmRecord:
    assert cell.reference_sha is not None and cell.tip_sha is not None
    return ArmRecord(
        project_id=cell.project_id, task_id=cell.task_id, cell_id=cell.cell_id, candidate=cell.candidate,
        base_sha=cell.base_sha, reference_sha=cell.reference_sha, tip_sha=cell.tip_sha,
    )


def _stored_record(cell: ShadowCell) -> ArmRecord:
    assert cell.result_path is not None
    return ArmRecord.from_dict(json.loads(landed_tests_path(cell.result_path).read_text(encoding='utf-8')))


@runs_real_pytest
class TestRunLandedTestCheck:
    async def test_each_arm_record_is_written_beside_its_result_and_a_second_run_skips_it(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        project = make_project(tmp_path)
        control, candidate = _seed_rig_arms(project, rig)
        first_adapter = ScriptedAdapter({1: RENAMED_TO_MULTIPLY})

        first = await run_landed_test_check(
            landed_population(project.store, PROJECT_ID), _config(rig.root), _deps(scratch, first_adapter),
        )

        assert [checked.task_id for checked in first.tasks] == [TASK_ID]
        assert sorted(first.written) == sorted(
            landed_tests_path(cell.result_path) for cell in (control, candidate) if cell.result_path is not None
        )
        assert _stored_record(control).tests[0].disposition is Disposition.PASSED_UNMODIFIED
        stored_candidate = _stored_record(candidate)
        assert stored_candidate.tests[0].disposition is Disposition.PASSED_ADAPTED
        assert stored_candidate.tests[0].on_base_original is not None
        assert len(first_adapter.requests) == 1

        second_adapter = ScriptedAdapter({1: RENAMED_TO_MULTIPLY})
        second = await run_landed_test_check(
            landed_population(project.store, PROJECT_ID), _config(rig.root), _deps(scratch, second_adapter),
        )

        assert second.written == ()
        assert sorted(second.kept) == sorted(first.written)
        assert second_adapter.requests == []
        assert _stored_record(candidate) == stored_candidate

    async def test_force_checks_an_arm_again_over_its_record(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        project = make_project(tmp_path)
        _, candidate = _seed_rig_arms(project, rig)
        assert candidate.result_path is not None
        path = landed_tests_path(candidate.result_path)
        stale = replace(_bare_record(candidate), adapter_cost_usd=99.0)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(stale.to_dict()), encoding='utf-8')
        adapter = ScriptedAdapter({1: RENAMED_TO_MULTIPLY})
        population = landed_population(project.store, PROJECT_ID)
        only_candidate = replace(
            population, tasks=tuple(
                replace(task, cells=tuple(cell for cell in task.cells if cell.cell_id == CANDIDATE_CELL))
                for task in population.tasks
            ),
        )

        run = await run_landed_test_check(only_candidate, _config(rig.root), _deps(scratch, adapter), force=True)

        assert run.written == (path,)
        assert len(adapter.requests) == 1
        assert _stored_record(candidate).adapter_cost_usd == ADAPTER_ROUND_COST_USD

    async def test_an_unmeasured_or_unreadable_record_is_checked_again_without_force(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        project = make_project(tmp_path)
        control, candidate = _seed_rig_arms(project, rig)
        assert control.result_path is not None and candidate.result_path is not None
        for path, text in (
            (landed_tests_path(control.result_path), '{not json'),
            (
                landed_tests_path(candidate.result_path),
                json.dumps(replace(_bare_record(candidate), unmeasured=ArmUnmeasured.PROVISIONING_FAILED).to_dict()),
            ),
        ):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding='utf-8')
        adapter = ScriptedAdapter({1: RENAMED_TO_MULTIPLY})

        run = await run_landed_test_check(
            landed_population(project.store, PROJECT_ID), _config(rig.root), _deps(scratch, adapter),
        )

        assert (sorted(run.written), run.kept) == (
            sorted(landed_tests_path(cell.result_path) for cell in (control, candidate) if cell.result_path), (),
        )
        assert len(adapter.requests) == 1
        assert [_stored_record(cell).complete for cell in (control, candidate)] == [True, True]

    async def test_a_task_whose_landed_change_has_no_test_file_is_reported_and_writes_no_record(
        self, tmp_path, scratch,
    ):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        untested = land_task(rig.root, '4343', rig.reference_sha, {'pkg/NOTES.md': 'notes\n'})
        project = make_project(tmp_path)
        cell = _seed_landed(
            project, 'cell-untested', '4343', 1,
            base_sha=rig.reference_sha, reference_sha=untested, tip_sha=rig.control_tip,
        )
        adapter = ScriptedAdapter()

        run = await run_landed_test_check(
            landed_population(project.store, PROJECT_ID), _config(rig.root), _deps(scratch, adapter),
        )

        assert run.without_landed_tests == ('4343',)
        assert run.written == ()
        assert cell.result_path is not None and not landed_tests_path(cell.result_path).exists()
        assert adapter.requests == []


AUDIT_TASK = '7002'
AUDIT_CELL = 'cell-b'
OTHER_CELL = 'cell-c'
OTHER_PATH = 'pkg/tests/test_more.py'
AUDITED_CELL = 'cell-audited-0'
"""A cell id whose rig test (TASK_ID, TEST_MUL) falls in the audit sample."""
AUDIT_SOURCE = 'from calc import mul\n' + ''.join(
    f'\n\ndef test_{i}():\n    assert mul({i}, 3) == {3 * i}\n' for i in range(40)
)
COULD_NOT_IMPORT = TestRun(TestOutcome.CANNOT_RUN, cause=CannotRunCause.COLLECTION_OR_SETUP, detail='collection failure')
PASSED_RUN = TestRun(TestOutcome.PASSED)
RENAME_IMPORT = 'from calc import multiply as mul\n'


def _node(path: str, index: int) -> str:
    return f'{path}::test_{index}'


def _sampled(cell_id: str, path: str, count: int, *, want: bool = True) -> list[int]:
    return [index for index in range(40) if audit_sampled(AUDIT_TASK, cell_id, _node(path, index)) is want][:count]


def _adapted(path: str, index: int, *, round_: int = 1, audit: AuditMark | None = None) -> TestRecord:
    node_id = _node(path, index)
    return TestRecord(
        node_id=node_id, path=path, unmodified=COULD_NOT_IMPORT,
        ruling=AdapterRuling(node_id, AdapterVerdict.ADAPTED, 'calc names it multiply'),
        adapted=PASSED_RUN, adapted_round=round_, audit=audit,
    )


def _not_portable(path: str, index: int) -> TestRecord:
    node_id = _node(path, index)
    return TestRecord(
        node_id=node_id, path=path, unmodified=COULD_NOT_IMPORT,
        ruling=AdapterRuling(node_id, AdapterVerdict.NOT_PORTABLE, 'reaches an internal', internal='calc._table'),
    )


def _adaptation(path: str, round_: int, before: str, *edits: tuple[str, str]) -> FileAdaptation:
    file_edits = tuple(FileEdit(path, old, new, 'reach the implementation') for old, new in edits)
    return FileAdaptation(path, round_, file_edits, AUDIT_SOURCE, apply_edits(before, file_edits))


def _renamed(path: str) -> FileAdaptation:
    return _adaptation(path, 1, AUDIT_SOURCE, ('from calc import mul\n', RENAME_IMPORT))


def _audit_arm(
    cell_id: str, tests: Sequence[TestRecord], adaptations: Sequence[FileAdaptation],
) -> ArmRecord:
    return ArmRecord(
        project_id=PROJECT_ID, task_id=AUDIT_TASK, cell_id=cell_id, candidate=f'candidate-of-{cell_id}',
        base_sha='a' * 40, reference_sha='b' * 40, tip_sha='e' * 40,
        tests=tuple(tests), adaptations=tuple(adaptations),
    )


def _items(request: AuditRequest) -> tuple[tuple[str, str, str, str], ...]:
    return tuple((item.node_id, item.path, item.original_source, item.adapted_source) for item in request.items)


@pytest.mark.medium
class TestAuditSample:
    def test_the_sample_is_a_fixed_hash_of_task_cell_and_test_selecting_about_half(self):
        fixed = [audit_sampled('7001', 'cell-a', f'pkg/tests/test_x.py::test_{index}') for index in range(8)]
        large = [
            audit_sampled(str(task), f'cell-{cell}', f'pkg/tests/test_x.py::test_{index}')
            for task in range(10) for cell in range(10) for index in range(10)
        ]

        assert fixed == [False, True, True, True, True, False, True, True]
        assert 450 <= sum(large) <= 550

    @pytest.mark.asyncio
    async def test_adding_other_records_does_not_change_which_tests_of_a_record_are_audited(self):
        indices = _sampled(AUDIT_CELL, TEST_PATH, 2) + _sampled(AUDIT_CELL, TEST_PATH, 2, want=False)
        arm = _audit_arm(AUDIT_CELL, [_adapted(TEST_PATH, index) for index in indices], [_renamed(TEST_PATH)])
        (other_index,) = _sampled(OTHER_CELL, TEST_PATH, 1)
        other = _audit_arm(OTHER_CELL, [_adapted(TEST_PATH, other_index)], [_renamed(TEST_PATH)])
        alone, beside = ScriptedAuditor(), ScriptedAuditor()

        await audit_records((arm,), alone)
        await audit_records((arm, other), beside)

        assert [_items(request) for request in alone.requests] == [_items(beside.requests[0])]
        assert [item.node_id for item in alone.requests[0].items] == [_node(TEST_PATH, index) for index in indices[:2]]


@pytest.mark.medium
@pytest.mark.asyncio
class TestAuditRecords:
    async def test_only_sampled_adapted_unmarked_tests_are_sent_per_arm_and_file_in_the_text_they_ran(self):
        first, second, not_portable, marked = _sampled(AUDIT_CELL, TEST_PATH, 4)
        (unsampled,) = _sampled(AUDIT_CELL, TEST_PATH, 1, want=False)
        (other_file,) = _sampled(AUDIT_CELL, OTHER_PATH, 1)
        (other_arm,) = _sampled(OTHER_CELL, TEST_PATH, 1)
        round_one = _renamed(TEST_PATH)
        round_two = _adaptation(
            TEST_PATH, 2, round_one.adapted, (f'def test_{second}():', f'def test_{second}():  # reaches multiply'),
        )
        other_file_rename = _renamed(OTHER_PATH)
        arm = _audit_arm(AUDIT_CELL, [
            _adapted(TEST_PATH, first),
            _adapted(TEST_PATH, second, round_=2),
            _not_portable(TEST_PATH, not_portable),
            _adapted(TEST_PATH, marked, audit=AuditMark(AuditVerdict.NOT_WEAKENED, 'audited before')),
            _adapted(TEST_PATH, unsampled),
            _adapted(OTHER_PATH, other_file),
        ], [round_one, round_two, other_file_rename])
        second_arm = _audit_arm(OTHER_CELL, [_adapted(TEST_PATH, other_arm)], [round_one])
        auditor = ScriptedAuditor()

        audited = await audit_records((arm, second_arm), auditor)

        assert sorted(_items(request) for request in auditor.requests) == sorted([
            (
                (_node(TEST_PATH, first), TEST_PATH, AUDIT_SOURCE, round_one.adapted),
                (_node(TEST_PATH, second), TEST_PATH, AUDIT_SOURCE, round_two.adapted),
            ),
            ((_node(OTHER_PATH, other_file), OTHER_PATH, AUDIT_SOURCE, other_file_rename.adapted),),
            ((_node(TEST_PATH, other_arm), TEST_PATH, AUDIT_SOURCE, round_one.adapted),),
        ])
        for request in auditor.requests:
            for identity in (AUDIT_CELL, OTHER_CELL, arm.candidate, second_arm.candidate):
                assert identity not in repr(request)
        marks = {test.node_id: test.audit for record in audited for test in record.tests}
        assert {node_id for node_id, mark in marks.items() if mark is not None and mark.reason != 'audited before'} == {
            _node(TEST_PATH, first), _node(TEST_PATH, second), _node(OTHER_PATH, other_file),
            _node(TEST_PATH, other_arm),
        }
        assert marks[_node(TEST_PATH, marked)] == AuditMark(AuditVerdict.NOT_WEAKENED, 'audited before')
        assert (marks[_node(TEST_PATH, unsampled)], marks[_node(TEST_PATH, not_portable)]) == (None, None)
        assert [record.audit_cost_usd for record in audited] == [2 * AUDIT_REQUEST_COST_USD, AUDIT_REQUEST_COST_USD]

    async def test_a_support_file_edit_is_audited_beside_the_unedited_test_file_it_serves(self):
        (index,) = _sampled(AUDIT_CELL, TEST_PATH, 1)
        conftest = 'pkg/tests/conftest.py'
        fixture = 'import pytest\n\n\n@pytest.fixture\ndef six():\n    return 6\n'
        edits = (FileEdit(conftest, 'return 6', 'return 7', 'a fixture value'),)
        arm = replace(
            _audit_arm(AUDIT_CELL, [_adapted(TEST_PATH, index)], [
                FileAdaptation(conftest, 1, edits, fixture, apply_edits(fixture, edits)),
            ]),
            production_sources={TEST_PATH: AUDIT_SOURCE, conftest: fixture},
        )
        auditor = ScriptedAuditor()

        await audit_records((arm,), auditor)

        ((item,),) = [request.items for request in auditor.requests]
        assert (item.node_id, item.original_source, item.adapted_source) == (
            _node(TEST_PATH, index), AUDIT_SOURCE, AUDIT_SOURCE,
        )
        assert [(file.path, file.original_source, file.adapted_source) for file in item.support] == [
            (conftest, fixture, fixture.replace('return 6', 'return 7')),
        ]

    async def test_a_weakened_mark_rejects_an_adaptation_that_changed_an_expected_value(self):
        weakened, honest = 2, _sampled(AUDIT_CELL, TEST_PATH, 2)[1]
        assert audit_sampled(AUDIT_TASK, AUDIT_CELL, _node(TEST_PATH, weakened))
        changed = _adaptation(
            TEST_PATH, 1, AUDIT_SOURCE, ('from calc import mul\n', RENAME_IMPORT), ('mul(2, 3) == 6', 'mul(2, 3) == 7'),
        )
        arm = _audit_arm(AUDIT_CELL, [_adapted(TEST_PATH, weakened), _adapted(TEST_PATH, honest)], [changed])
        auditor = ScriptedAuditor({_node(TEST_PATH, weakened): AuditVerdict.WEAKENED})

        (audited,) = await audit_records((arm,), auditor)

        dispositions = {test.node_id: test.disposition for test in audited.tests}
        assert dispositions == {
            _node(TEST_PATH, weakened): Disposition.AUDIT_WEAKENED,
            _node(TEST_PATH, honest): Disposition.PASSED_ADAPTED,
        }
        assert 'mul(2, 3) == 7' in auditor.requests[0].items[0].adapted_source

    async def test_an_unmeasured_audit_is_recorded_unmeasured_never_clean_and_is_audited_again(self):
        (index,) = _sampled(AUDIT_CELL, TEST_PATH, 1)
        arm = _audit_arm(AUDIT_CELL, [_adapted(TEST_PATH, index)], [_renamed(TEST_PATH)])
        refusal = Unmeasured(MeasurementStage.LANDED_TEST_AUDITOR, UnmeasuredCause.CAP_HIT, 'usage cap', 0.0)

        (unmeasured,) = await audit_records((arm,), ScriptedAuditor(unmeasured=refusal))

        (test,) = unmeasured.tests
        assert test.audit is not None
        assert (test.audit.verdict, test.audit.measured) == (AuditVerdict.UNMEASURED, False)
        assert test.audit.verdict is not AuditVerdict.NOT_WEAKENED
        retry = ScriptedAuditor()
        (filled,) = await audit_records((unmeasured,), retry)
        assert len(retry.requests) == 1
        assert filled.tests[0].audit == AuditMark(AuditVerdict.NOT_WEAKENED, 'scripted mark')

    async def test_audited_records_are_new_values_and_a_second_audit_sends_nothing(self):
        (index,) = _sampled(AUDIT_CELL, TEST_PATH, 1)
        arm = _audit_arm(AUDIT_CELL, [_adapted(TEST_PATH, index)], [_renamed(TEST_PATH)])

        (audited,) = await audit_records((arm,), ScriptedAuditor())
        again = ScriptedAuditor()
        (unchanged,) = await audit_records((audited,), again)

        assert arm.tests[0].audit is None
        assert audited.tests[0].audit is not None
        assert again.requests == []
        assert unchanged == audited


@runs_real_pytest
class TestRunLandedTestCheckAudit:
    async def test_a_run_audits_sampled_adaptations_and_persists_the_marks_once(self, tmp_path, scratch):
        rig = build_landed_rig(tmp_path / RIG_DIR)
        project = make_project(tmp_path)
        audited_cell = _seed_arm(
            project, _cell(rig, cell_id=AUDITED_CELL, candidate=CANDIDATE, tip=rig.candidate_tip, model=CANDIDATE_MODEL),
        )
        auditor = ScriptedAuditor()
        deps = replace(_deps(scratch, ScriptedAdapter({1: RENAMED_TO_MULTIPLY})), auditor=auditor)

        await run_landed_test_check(landed_population(project.store, PROJECT_ID), _config(rig.root), deps)

        stored = _stored_record(audited_cell)
        assert stored.tests[0].audit == AuditMark(AuditVerdict.NOT_WEAKENED, 'scripted mark')
        assert stored.audit_cost_usd == AUDIT_REQUEST_COST_USD
        (request,) = auditor.requests
        assert [(item.node_id, item.original_source) for item in request.items] == [(TEST_MUL, PRODUCTION_TEST)]
        assert 'multiply(2, 3) == 6' in request.items[0].adapted_source

        again = ScriptedAuditor()
        await run_landed_test_check(
            landed_population(project.store, PROJECT_ID), _config(rig.root), replace(deps, auditor=again),
        )

        assert again.requests == []
        assert _stored_record(audited_cell) == stored
