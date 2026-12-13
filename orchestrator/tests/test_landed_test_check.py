"""The landed-test check's procedure (evals/landed_test_check.py), over a real git rig and a real pytest.

Each arm runs through ``check_arm`` with the real node-id runner and
provisioning; only the adapter is a double (``_landed_test_rig.ScriptedAdapter``).
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path
from typing import Any, TypeVar

import pytest
from _landed_test_rig import (
    ADAPTER_ROUND_COST_USD,
    BASE_CALC,
    CALC_PATH,
    CANDIDATE,
    CANDIDATE_CALC,
    CANDIDATE_CELL,
    CANDIDATE_MODEL,
    CONTROL,
    CONTROL_CELL,
    MODULE_PREFIX,
    PRODUCTION_TEST,
    RIG_DIR,
    TASK_ID,
    TEST_MUL,
    TEST_PATH,
    LandedRig,
    ScriptedAdapter,
    UnusedAuditor,
    build_landed_rig,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT, env_resolving_running_interpreter
from _shadow_report_seed import SETTLED_AT, build_cell

from orchestrator.config import GitConfig, ModuleConfig, OrchestratorConfig
from orchestrator.evals.landed_test_check import LandedTestDeps, check_arm
from orchestrator.evals.landed_test_llm import AdapterAnswer, AdaptRequest
from orchestrator.evals.landed_test_records import (
    AdapterRuling,
    AdapterVerdict,
    ArmRecord,
    ArmUnmeasured,
    Disposition,
    FailureKind,
    FileEdit,
    TestOutcome,
    TestRecord,
)
from orchestrator.evals.landed_test_trees import landed_test_files
from orchestrator.evals.measurement import MeasurementStage, Unmeasured, UnmeasuredCause
from orchestrator.run_store import ShadowCell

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
    landed = await landed_test_files(rig.root, rig.reference_sha)
    return await check_arm(cell, landed, _config(rig.root), deps)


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
        assert [(view.path, view.source) for view in request.files] == [(TEST_PATH, PRODUCTION_TEST)]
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
