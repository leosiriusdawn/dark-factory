"""Every call of the contagion guard hands exactly one record to its sink (task 12045).

``verify.verify_failure_is_preexisting_on_main`` runs for real; ``MainProbeHarness``
supplies the main SHA, the probe worktree and main's verifies. The returned
verdict must agree with the record: ``(True, main_sha)`` iff the record's
verdict is inherited.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from _main_probe_doubles import (
    PROBE_MODULES,
    EphemeralWorktreeError,
    MainProbeHarness,
    script_bare_main,
)
from _verify_artifact_fixtures import registry_config

from orchestrator import verify, verify_fallback_floor
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.junit_ids import junit_spelling
from orchestrator.known_red_wire import CoveredCheck, WireCover
from orchestrator.main_probe_answer import MainProbeAnswer, MainProbeVerdict
from orchestrator.main_probe_record import (
    BaselineShadow,
    MainProbeRecord,
    ProbePath,
    ProbeReason,
    ProbeVerdict,
    TipSeeded,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_command_resources import Capture, CommandResources
from orchestrator.verify_evidence import UnitFailure, module_leg_unit, plan_hash
from orchestrator.verify_known_red import subtract_known_red

pytestmark = pytest.mark.medium

MAIN_SHA = 'abcdef12' * 5
TASK_FILES = ['A/src/a.py']
NODE = 'A/tests/test_a.py::test_x'

FAILING = VerifyResult(
    passed=False,
    test_output=f'FAILED {NODE} - AssertionError\nFAILED A/tests/test_a.py::test_y - boom\n2 failed in 1.00s\n',
    lint_output='', type_output='', summary='Failures: tests failed',
    cause_hint=f'FAILED {NODE}', category='test_failure',
    units=(module_leg_unit('A', 'test', 1),),
)
PASSED = VerifyResult(
    passed=True, test_output='', lint_output='', type_output='', summary='All checks passed', category='passed',
)
MAIN_ALIKE = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='', summary='Failures: main',
    cause_hint=FAILING.cause_hint, category=FAILING.category,
)
MAIN_OTHER = VerifyResult(
    passed=False, test_output='', lint_output='', type_output='', summary='Failures: main',
    cause_hint='FAILED A/tests/test_other.py::test_z', category='test_failure',
)


class _Sink:
    def __init__(self) -> None:
        self.records: list[MainProbeRecord] = []

    async def __call__(self, record: MainProbeRecord) -> None:
        self.records.append(record)


@pytest.fixture(autouse=True)
def _fresh_probe_caches() -> Iterator[None]:
    verify.clear_main_probe_caches()
    yield
    verify.clear_main_probe_caches()


@pytest.fixture
def config(tmp_path: Path) -> OrchestratorConfig:
    return registry_config(list(PROBE_MODULES.values()), project_root=tmp_path, verify_admission_enabled=False)


@pytest.fixture
def harness(config: OrchestratorConfig, tmp_path: Path) -> MainProbeHarness:
    return MainProbeHarness(config, MAIN_SHA, tmp_path / 'probe')


def _guard(
    config: OrchestratorConfig,
    harness: MainProbeHarness,
    failing: VerifyResult,
    sink: _Sink | None,
    *,
    role: Literal['merge', 'task'] = 'task',
) -> tuple[bool, str]:
    with harness.patched():
        return asyncio.run(verify.verify_failure_is_preexisting_on_main(
            config.project_root, config, list(PROBE_MODULES.values()), TASK_FILES, failing,
            harness.git_ops, role=role, record_sink=sink,
        ))


def _answered(
    config: OrchestratorConfig,
    harness: MainProbeHarness,
    failing: VerifyResult,
    *,
    role: Literal['merge', 'task'] = 'task',
) -> tuple[MainProbeVerdict, MainProbeRecord]:
    """``verify.main_probe_verdict``'s answer and its one record, which agree on what main failed twice."""
    sink = _Sink()
    with harness.patched():
        verdict = asyncio.run(verify.main_probe_verdict(
            config.project_root, config, list(PROBE_MODULES.values()), TASK_FILES, failing,
            harness.git_ops, role=role, record_sink=sink,
        ))
    [record] = sink.records
    assert verdict.failed_twice_on_main == record.decision.failed_twice_on_main
    return verdict, record


def _one(sink: _Sink, verdict: tuple[bool, str]) -> MainProbeRecord:
    assert len(sink.records) == 1, sink.records
    record = sink.records[0]
    expected = (True, record.main_sha) if record.decision.verdict is ProbeVerdict.INHERITED else (False, '')
    assert verdict == expected
    return record


def _probed(config, harness, failing=FAILING, **kwargs) -> MainProbeRecord:
    sink = _Sink()
    verdict = _guard(config, harness, failing, sink, **kwargs)
    record = _one(sink, verdict)
    return record


class TestPathsBeforeAnyProbe:
    def test_no_tests_ran_is_skipped_without_resolving_main(self, config, harness):
        failing = VerifyResult(
            passed=False, test_output='', lint_output='', type_output='', summary='no tests ran',
            category=verify_fallback_floor.NO_TESTS_RAN_CATEGORY,
        )

        record = _probed(config, harness, failing)

        assert record.decision.path is ProbePath.SKIPPED_NO_TESTS_RAN
        assert record.decision.verdict is ProbeVerdict.FAILSAFE
        assert record.main_sha is None
        harness.git_ops.get_main_sha.assert_not_awaited()

    def test_a_raising_main_sha_lookup_is_no_main_sha(self, config, harness):
        harness.git_ops.get_main_sha.side_effect = RuntimeError('git down')

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.NO_MAIN_SHA, ProbeVerdict.FAILSAFE)

    def test_an_empty_main_sha_is_no_main_sha(self, config, harness):
        harness.git_ops.get_main_sha.return_value = ''

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.NO_MAIN_SHA, ProbeVerdict.FAILSAFE)
        assert harness.worktrees == []


class TestLegacyProbe:
    def test_main_passing_is_task_own_probe_passed(self, config, harness):
        harness.scoped_result = PASSED

        record = _probed(config, harness)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED,
        )
        assert record.main_sha == MAIN_SHA
        assert decision.probe_host == 'local'
        assert decision.probe is not None and decision.probe.times is not None
        times = decision.probe.times
        assert min(times.setup_secs, times.probe_secs, times.teardown_secs) >= 0
        assert record.duration_secs >= times.probe_secs

    def test_main_failing_alike_is_inherited_signature_match(self, config, harness):
        harness.scoped_result = MAIN_ALIKE

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict, record.decision.reason) == (
            ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH,
        )
        assert record.main_sha == MAIN_SHA

    def test_main_failing_otherwise_is_task_own_signature_mismatch(self, config, harness):
        harness.scoped_result = MAIN_OTHER

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict, record.decision.reason) == (
            ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.SIGNATURE_MISMATCH,
        )

    def test_a_raising_probe_verify_is_failsafe(self, config, harness):
        harness.scoped_result = RuntimeError('probe blew up')

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.LEGACY_PROBE, ProbeVerdict.FAILSAFE)

    @pytest.mark.parametrize(('main', 'verdict'), [
        (MAIN_ALIKE, ProbeVerdict.INHERITED), (PASSED, ProbeVerdict.TASK_OWN),
    ])
    def test_a_second_identical_call_is_a_cache_hit(self, config, harness, main, verdict):
        harness.scoped_result = main
        _probed(config, harness)

        record = _probed(config, harness)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (ProbePath.PROBE_CACHE_HIT, verdict, None)
        assert decision.cache_entry_age_secs is not None and decision.cache_entry_age_secs >= 0
        assert decision.probe is None
        assert len(harness.whole_tree_runs) == 1

    def test_the_probe_records_its_scope_and_cpu(self, config, harness):
        runs = [
            {'module': 'A', 'scope_kind': 'file_scoped', 'cmd': 'pytest a/tests/test_a.py'},
            {'module': 'A', 'scope_kind': 'full_suite', 'cmd': 'pytest a/tests'},
        ]
        harness.scoped_result = VerifyResult(
            passed=True, test_output='', lint_output='', type_output='', summary='All checks passed',
            category='passed', plan={'runs': runs},
            command_resources=(
                CommandResources(capture=Capture.EXIT, capture_reason='exited', cpu_usec=2_000_000),
                CommandResources(capture=Capture.EXIT, capture_reason='exited', cpu_usec=500_000),
            ),
        )

        record = _probed(config, harness)

        probe = record.decision.probe
        assert probe is not None and probe.scope is not None
        assert probe.scope.modules == ('A',)
        assert probe.scope.test_scope_kinds == ('file_scoped', 'full_suite')
        assert probe.scope.plan_hash == plan_hash({'runs': runs})
        assert probe.cpu_secs == 2.5

    @pytest.mark.parametrize(('role', 'modules'), [('task', ('A',)), ('merge', ('A', 'B', 'C'))])
    def test_an_unnarrowed_probe_names_the_modules_its_role_runs(self, config, harness, role, modules):
        harness.scoped_result = PASSED
        failing = replace(FAILING, units=None)
        sink = _Sink()

        with harness.patched():
            verdict = asyncio.run(verify.verify_failure_is_preexisting_on_main(
                config.project_root, config, [PROBE_MODULES['A']], TASK_FILES, failing,
                harness.git_ops, role=role, record_sink=sink,
            ))

        probe = _one(sink, verdict).decision.probe
        assert probe is not None and probe.scope is not None
        assert probe.scope.modules == modules

    def test_a_probe_with_no_command_resources_has_no_cpu(self, config, harness):
        harness.scoped_result = PASSED

        record = _probed(config, harness)

        assert record.decision.probe is not None
        assert record.decision.probe.cpu_secs is None


class TestWorktreeFailures:
    def test_a_worktree_add_failure_is_worktree_error(self, config, harness):
        harness.worktree_error = EphemeralWorktreeError('git worktree add failed')

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.WORKTREE_ERROR, ProbeVerdict.FAILSAFE)
        assert record.main_sha == MAIN_SHA

    def test_any_other_exception_is_error(self, config, harness):
        harness.worktree_error = RuntimeError('unexpected')

        record = _probed(config, harness)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.ERROR, ProbeVerdict.FAILSAFE)


class TestTheRecordNeverChangesTheVerdict:
    @pytest.mark.parametrize('main', [PASSED, MAIN_ALIKE, MAIN_OTHER])
    def test_a_raising_sink_leaves_the_verdict_and_warns(self, config, harness, main, caplog):
        harness.scoped_result = main
        expected = _guard(config, harness, FAILING, None)
        verify.clear_main_probe_caches()

        async def _raising(record: MainProbeRecord) -> None:
            raise RuntimeError('store down')

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'), harness.patched():
            verdict = asyncio.run(verify.verify_failure_is_preexisting_on_main(
                config.project_root, config, list(PROBE_MODULES.values()), TASK_FILES, FAILING,
                harness.git_ops, role='task', record_sink=_raising,
            ))

        assert verdict == expected
        assert any('record_sink' in r.getMessage() for r in caplog.records)

    @pytest.mark.parametrize('main', [PASSED, MAIN_ALIKE, MAIN_OTHER])
    def test_the_verdict_with_a_sink_equals_the_verdict_without(self, config, harness, main):
        harness.scoped_result = main
        without = _guard(config, harness, FAILING, None)
        verify.clear_main_probe_caches()

        sink = _Sink()
        with_sink = _guard(config, harness, FAILING, sink)

        assert with_sink == without
        _one(sink, with_sink)


def test_the_failure_counts_the_ids_extracted_from_test_output(config, harness):
    harness.scoped_result = PASSED

    record = _probed(config, harness)

    assert record.failure.tests.count == 2
    assert record.failure.tests.ids == ('A/tests/test_a.py::test_x', 'A/tests/test_a.py::test_y')
    assert record.failure.category == 'test_failure'
    assert [leg.module for leg in record.failure.legs] == ['A']


# --- merge-role id diff (task μ) --------------------------------------------

JUNIT_X = 'tests.test_a::test_x'
JUNIT_Y = 'tests.test_a::test_y'


def _merge_failing(by_module: dict[str, list[str]], *, test_output: str = '') -> VerifyResult:
    return VerifyResult(
        passed=False, test_output=test_output, lint_output='', type_output='', summary='Failures: merge',
        cause_hint='merge red', category='test_failure',
        failing_test_ids=[test_id for ids in by_module.values() for test_id in ids],
        failing_test_ids_by_module=by_module, failing_leg_categories=['test_failure'],
    )


def _with_and_without_sink(
    config, harness, failing, setup, *, role: Literal['merge', 'task'] = 'merge',
) -> MainProbeRecord:
    """The record of one call, after checking the same call with no sink returns the same verdict."""
    setup()
    without = _guard(config, harness, failing, None, role=role)
    verify.clear_main_probe_caches()
    setup()
    sink = _Sink()
    verdict = _guard(config, harness, failing, sink, role=role)
    assert verdict == without
    return _one(sink, verdict)


class TestIdDiffPaths:
    def test_a_seeded_baseline_holding_every_id_is_a_baseline_hit(self, config, harness):
        record = _with_and_without_sink(
            config, harness, _merge_failing({'A': [JUNIT_X]}),
            lambda: verify.seed_main_baseline(MAIN_SHA, {JUNIT_X, JUNIT_Y}),
        )

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_HIT, ProbeVerdict.INHERITED, ProbeReason.ID_DIFF_PREEXISTING,
        )
        assert decision.cold_fill is None
        assert decision.flake_gate_secs is None
        assert decision.cache_entry_age_secs is not None and decision.cache_entry_age_secs >= 0
        assert harness.module_runs == []

    def test_a_cold_baseline_is_filled_and_an_id_green_on_main_is_attributable(self, config, harness):
        def setup() -> None:
            harness.main_ids = {'A': [JUNIT_Y]}

        record = _with_and_without_sink(config, harness, _merge_failing({'A': [JUNIT_X]}), setup)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_COLD_FILL, ProbeVerdict.TASK_OWN, ProbeReason.ID_DIFF_ATTRIBUTABLE,
        )
        assert decision.cold_fill is not None
        assert decision.cold_fill.modules == ('A',)
        assert decision.cold_fill.secs >= 0
        assert decision.probe_host == 'local'

    @pytest.mark.parametrize('by_module', [
        pytest.param(None, id='unattributed-ids'),
        pytest.param({'Z': [JUNIT_X]}, id='unregistered-module'),
    ])
    def test_a_whole_tree_cold_fill_names_every_merge_module(self, config, harness, by_module):
        failing = replace(_merge_failing({'A': [JUNIT_X]}), failing_test_ids_by_module=by_module)

        def setup() -> None:
            harness.whole_tree_ids = [JUNIT_Y]

        record = _with_and_without_sink(config, harness, failing, setup)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_COLD_FILL, ProbeVerdict.TASK_OWN, ProbeReason.ID_DIFF_ATTRIBUTABLE,
        )
        assert decision.cold_fill is not None
        assert decision.cold_fill.modules == ('A', 'B', 'C')
        assert harness.module_runs == []
        assert len(harness.whole_tree_runs) == 2

    def test_no_failing_ids_is_task_own_with_nothing_to_probe(self, config, harness):
        record = _with_and_without_sink(config, harness, _merge_failing({}), lambda: None)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.ID_DIFF_NO_FAILING_IDS,
        )
        assert decision.cold_fill is None
        assert harness.module_runs == []

    def test_ids_main_only_skipped_fall_through_to_the_signature_probe(self, config, harness):
        failing = _merge_failing({'A': [JUNIT_X]})

        def setup() -> None:
            verify.seed_main_baseline(MAIN_SHA, set(), skipped={JUNIT_X})
            harness.scoped_result = VerifyResult(
                passed=False, test_output='', lint_output='', type_output='', summary='Failures: main',
                cause_hint=failing.cause_hint, category=failing.category,
            )

        record = _with_and_without_sink(config, harness, failing, setup)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_UNATTRIBUTABLE_FALLTHROUGH, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH,
        )
        assert decision.probe is not None and decision.probe.times is not None
        assert decision.cold_fill is None

    def test_a_cached_signature_after_a_fallthrough_stays_a_cache_hit(self, config, harness):
        failing = _merge_failing({'A': [JUNIT_X]})

        def setup() -> None:
            verify.seed_main_baseline(MAIN_SHA, set(), skipped={JUNIT_X})
            script_bare_main(failing, fails=True, main_sha=MAIN_SHA)

        record = _with_and_without_sink(config, harness, failing, setup)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.PROBE_CACHE_HIT, ProbeVerdict.INHERITED, None,
        )

    def test_a_baseline_main_cannot_answer_keeps_the_signature_path_and_the_cold_fill(self, config, harness):
        failing = _merge_failing({'A': [JUNIT_X]})

        def setup() -> None:
            harness.main_ids = {'A': None}
            script_bare_main(failing, fails=False, main_sha=MAIN_SHA)

        record = _with_and_without_sink(config, harness, failing, setup)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.PROBE_CACHE_HIT, ProbeVerdict.TASK_OWN, None,
        )
        assert decision.cold_fill is not None
        assert decision.cold_fill.modules == ('A',)

    def test_an_isolated_pass_on_main_downgrades_the_wholly_preexisting_verdict(self, config, harness, monkeypatch):
        node_file = harness.config.project_root / 'probe' / 'A' / 'tests' / 'test_a.py'
        node_file.parent.mkdir(parents=True, exist_ok=True)
        node_file.write_text('def test_x(): pass\ndef test_y(): pass\n')
        failing = _merge_failing(
            {'A': [JUNIT_X, JUNIT_Y]},
            test_output=f'FAILED {NODE} - AssertionError\nFAILED A/tests/test_a.py::test_y - boom\n2 failed\n',
        )

        async def _isolated_pass(worktree, config, module_config=None, **kwargs) -> VerifyResult:
            return VerifyResult(
                passed=True, test_output='', lint_output='', type_output='', summary='isolated re-run',
                category='',
            )

        def setup() -> None:
            verify.seed_main_baseline(MAIN_SHA, {JUNIT_X, JUNIT_Y})

        setup()
        with patch.object(verify, 'run_verification', side_effect=_isolated_pass):
            without = asyncio.run(verify.verify_failure_is_preexisting_on_main(
                config.project_root, config, list(PROBE_MODULES.values()), TASK_FILES, failing,
                harness.git_ops, role='merge',
            ))
            verify.clear_main_probe_caches()
            setup()
            sink = _Sink()
            verdict = asyncio.run(verify.verify_failure_is_preexisting_on_main(
                config.project_root, config, list(PROBE_MODULES.values()), TASK_FILES, failing,
                harness.git_ops, role='merge', record_sink=sink,
            ))

        assert verdict == without == (False, '')
        decision = _one(sink, verdict).decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.MU_FORK_DOWNGRADE_3788,
        )
        assert decision.flake_gate_secs is not None and decision.flake_gate_secs >= 0
        assert decision.probe_host == 'local'


# --- lint and type units (task 12046) ---------------------------------------

LINT_MODULES = [
    ModuleConfig(prefix='A', test_command='pytest a/tests', lint_command='ruff check A', type_check_command=None),
]
LINT_RED = UnitFailure(FailureCategory.LINT_ERROR, 'Found 1 error.')


def _lint_failing(failure: UnitFailure) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='Failures: branch',
        category=str(failure.category), cause_hint=failure.cause_hint,
        units=(module_leg_unit('A', 'test', 0), module_leg_unit('A', 'lint', 1, failure=failure)),
    )


def _lint_side(main_red: UnitFailure | None):
    async def run_verification(worktree, config, module_config=None, **kwargs) -> VerifyResult:
        assert module_config is not None
        rc = 1 if main_red is not None and module_config.lint_command else 0
        units = (module_leg_unit('A', 'lint', rc, failure=main_red if rc else None),)
        if not rc:
            return VerifyResult(
                passed=True, test_output='', lint_output='', type_output='', summary='All checks passed',
                category='passed', units=units,
            )
        assert main_red is not None
        return VerifyResult(
            passed=False, test_output='', lint_output='', type_output='', summary='Failures: main',
            category=str(main_red.category), cause_hint=main_red.cause_hint, units=units,
        )
    return run_verification


@pytest.fixture
def lint_config(tmp_path: Path) -> OrchestratorConfig:
    return registry_config(LINT_MODULES, project_root=tmp_path, verify_admission_enabled=False)


@pytest.fixture
def lint_harness(lint_config: OrchestratorConfig, tmp_path: Path) -> MainProbeHarness:
    harness = MainProbeHarness(lint_config, MAIN_SHA, tmp_path / 'probe')
    for task_file in TASK_FILES:
        path = tmp_path / 'probe' / task_file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('x = 1\n')
    return harness


def _unit_record(config, harness, failing, main_red: UnitFailure | None) -> MainProbeRecord:
    async def _call(sink: _Sink | None) -> tuple[bool, str]:
        return await verify.verify_failure_is_preexisting_on_main(
            config.project_root, config, LINT_MODULES, TASK_FILES, failing, harness.git_ops,
            role='task', record_sink=sink,
        )

    with patch.object(verify, 'run_verification', side_effect=_lint_side(main_red)):
        without = asyncio.run(_call(None))
        verify.clear_main_probe_caches()
        sink = _Sink()
        verdict = asyncio.run(_call(sink))
    assert verdict == without
    return _one(sink, verdict)


class TestUnitPaths:
    def test_a_lint_red_main_reproduces_is_inherited(self, lint_config, lint_harness):
        record = _unit_record(lint_config, lint_harness, _lint_failing(LINT_RED), LINT_RED)

        decision = record.decision
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.UNIT_PROBE, ProbeVerdict.INHERITED, ProbeReason.UNITS_REPRODUCED,
        )
        assert decision.probe is not None and decision.probe.times is not None
        assert decision.probe_host == 'local'

    def test_a_lint_red_main_does_not_reproduce_is_task_own(self, lint_config, lint_harness):
        record = _unit_record(lint_config, lint_harness, _lint_failing(LINT_RED), None)

        assert (record.decision.path, record.decision.verdict, record.decision.reason) == (
            ProbePath.UNIT_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.UNITS_NOT_REPRODUCED,
        )

    def test_a_red_unit_in_a_probe_skip_category_is_skipped_category(self, lint_config, lint_harness):
        transient = UnitFailure(FailureCategory.ENV_TRANSIENT, 'partially provisioned venv')

        record = _unit_record(lint_config, lint_harness, _lint_failing(transient), transient)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.SKIPPED_CATEGORY, ProbeVerdict.FAILSAFE)
        assert lint_harness.worktrees == []

    def test_a_unit_probe_that_cannot_answer_is_failsafe(self, lint_config, lint_harness):
        lint_harness.worktree_error = EphemeralWorktreeError('git worktree add failed')

        record = _unit_record(lint_config, lint_harness, _lint_failing(LINT_RED), LINT_RED)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.UNIT_PROBE, ProbeVerdict.FAILSAFE)


# --- entry-time shadow fields -----------------------------------------------


def _red(test_output: str) -> VerifyResult:
    return replace(FAILING, test_output=test_output)


class TestTipSeeded:
    def test_no_tip_is_measured_before_main_resolves(self, config, harness):
        skipped = _probed(config, harness, replace(FAILING, category=verify_fallback_floor.NO_TESTS_RAN_CATEGORY))
        harness.git_ops.get_main_sha.return_value = ''
        unresolved = _probed(config, harness)

        assert (skipped.tip_seeded, skipped.ids_wholly_in_baseline) == (None, None)
        assert (unresolved.tip_seeded, unresolved.ids_wholly_in_baseline) == (None, None)

    def test_a_cold_cache_is_not_seeded(self, config, harness):
        harness.scoped_result = PASSED

        record = _probed(config, harness)

        assert record.tip_seeded == TipSeeded(seeded=False, entry_age_secs=None)

    def test_a_seeded_tip_reports_its_entry_age(self, config, harness):
        harness.scoped_result = PASSED
        verify.seed_main_baseline(MAIN_SHA, set())

        record = _probed(config, harness)

        assert record.tip_seeded is not None and record.tip_seeded.seeded
        assert record.tip_seeded.entry_age_secs is not None and record.tip_seeded.entry_age_secs >= 0

    def test_a_cold_fill_is_measured_at_entry_before_it_seeds_the_tip(self, config, harness):
        harness.main_ids = {'A': [JUNIT_Y]}

        record = _probed(config, harness, _merge_failing({'A': [JUNIT_X]}), role='merge')

        assert record.decision.path is ProbePath.BASELINE_COLD_FILL
        assert record.tip_seeded == TipSeeded(seeded=False, entry_age_secs=None)
        assert verify.known_failing_ids_on_main(MAIN_SHA) == {JUNIT_Y}


class TestIdsWhollyInBaseline:
    def test_none_when_the_tip_is_unseeded(self, config, harness):
        harness.scoped_result = PASSED

        assert _probed(config, harness).ids_wholly_in_baseline is None

    def test_none_when_the_output_names_no_node_id(self, config, harness):
        harness.scoped_result = PASSED
        verify.seed_main_baseline(MAIN_SHA, {JUNIT_X})

        assert _probed(config, harness, _red('2 failed in 1.00s\n')).ids_wholly_in_baseline is None

    def test_module_relative_ids_compare_as_spelled(self, config, harness):
        harness.scoped_result = PASSED
        verify.seed_main_baseline(MAIN_SHA, {JUNIT_X, JUNIT_Y})

        record = _probed(config, harness, _red(
            'FAILED tests/test_a.py::test_x - AssertionError\nFAILED tests/test_a.py::test_y - boom\n',
        ))

        assert record.ids_wholly_in_baseline == BaselineShadow(wholly=True, mapped_root_to_module=False)

    def test_repo_root_ids_are_mapped_to_their_module(self, config, harness):
        harness.scoped_result = PASSED
        verify.seed_main_baseline(MAIN_SHA, {JUNIT_X, JUNIT_Y})

        record = _probed(config, harness, _red(
            'FAILED A/tests/test_a.py::test_x - AssertionError\nFAILED A/tests/test_a.py::test_y - boom\n',
        ))

        assert record.ids_wholly_in_baseline == BaselineShadow(wholly=True, mapped_root_to_module=True)

    def test_one_id_absent_from_the_baseline_is_not_wholly(self, config, harness):
        harness.scoped_result = PASSED
        verify.seed_main_baseline(MAIN_SHA, {JUNIT_X})

        record = _probed(config, harness, _red(
            'FAILED tests/test_a.py::test_x - AssertionError\nFAILED tests/test_a.py::test_y - boom\n',
        ))

        assert record.ids_wholly_in_baseline == BaselineShadow(wholly=False, mapped_root_to_module=False)


class TestASkipRecordNeverRaises:
    """``record_skipped_main_probe`` is the call-site skip's hand-off, fire-safe like the guard's own."""

    def test_a_skip_hands_one_failsafe_record(self):
        sink = _Sink()

        asyncio.run(verify.record_skipped_main_probe(sink, FAILING, ProbePath.SKIPPED_TIMED_OUT))

        [record] = sink.records
        assert (record.decision.path, record.decision.verdict) == (ProbePath.SKIPPED_TIMED_OUT, ProbeVerdict.FAILSAFE)
        assert record.failure.tests.count == 2

    def test_a_failure_building_the_record_is_logged_not_raised(self, caplog, monkeypatch):
        def _unreadable(result: VerifyResult) -> None:
            raise ValueError('unreadable failure')

        monkeypatch.setattr(verify, 'probed_failure', _unreadable)
        sink = _Sink()

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            asyncio.run(verify.record_skipped_main_probe(sink, FAILING, ProbePath.SKIPPED_CATEGORY))

        assert sink.records == []
        assert any('record_sink' in r.getMessage() for r in caplog.records)

    def test_a_raising_sink_is_logged_not_raised(self, caplog):
        async def _raising(record: MainProbeRecord) -> None:
            raise RuntimeError('store down')

        with caplog.at_level(logging.WARNING, logger='orchestrator.verify'):
            asyncio.run(verify.record_skipped_main_probe(_raising, FAILING, ProbePath.SKIPPED_DISABLED))

        assert any('path=skipped_disabled' in r.getMessage() for r in caplog.records)


# --- a red that passed over known reds (task 15225) -------------------------

T_ID = 'tests/test_a.py::test_t'
V_ID = 'tests/test_a.py::test_v'
T_CHECK = CoveredCheck(module='A', test_id=T_ID, file='A/tests/test_a.py')


def _main_failing(test_id: str) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='Failures: main',
        cause_hint=f'FAILED {test_id} - AssertionError', category='test_failure',
    )


def _passed_over_t() -> VerifyResult:
    """A red failing T then V, with T passed over as a known red by the real subtraction."""
    red = VerifyResult(
        passed=False,
        test_output=f'FAILED {T_ID} - AssertionError\nFAILED {V_ID} - AssertionError\n2 failed in 1.00s\n',
        lint_output='', type_output='', summary='Failures: tests failed',
        cause_hint=f'FAILED {T_ID} - AssertionError', category='test_failure',
        failing_test_ids=[T_ID, V_ID], failing_test_ids_by_module={'A': [T_ID, V_ID]},
        failing_leg_categories=['test_failure'], incomplete_causes=[],
        units=(module_leg_unit('A', 'test', 1),),
    )
    subtracted = subtract_known_red(red, WireCover(root_sha='f' * 40, checks=(T_CHECK,)))
    assert subtracted.failing_test_ids == [V_ID]
    assert subtracted.over_known_red == (T_CHECK,)
    return subtracted


def _probed_on_signature(config, harness, role: Literal['merge', 'task']) -> MainProbeRecord:
    if role == 'merge':
        harness.main_ids = {'A': None}
    return _probed(config, harness, _passed_over_t(), role=role)


class TestARedThatPassedOverKnownReds:
    @pytest.mark.parametrize('role', ['task', 'merge'])
    def test_main_failing_only_the_passed_over_check_is_task_own(self, config, harness, role):
        harness.scoped_result = _main_failing(T_ID)

        record = _probed_on_signature(config, harness, role)

        assert (record.decision.path, record.decision.verdict, record.decision.reason) == (
            ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.SIGNATURE_MISMATCH,
        )

    @pytest.mark.parametrize('role', ['task', 'merge'])
    def test_main_failing_what_remains_alike_is_still_inherited(self, config, harness, role):
        harness.scoped_result = _main_failing(V_ID)

        record = _probed_on_signature(config, harness, role)

        assert (record.decision.path, record.decision.verdict, record.decision.reason) == (
            ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH,
        )
        assert record.main_sha == MAIN_SHA

    def test_the_record_names_only_the_ids_not_passed_over(self, config, harness):
        harness.scoped_result = PASSED

        record = _probed(config, harness, _passed_over_t())

        assert record.failure.tests.ids == (V_ID,)
        assert record.failure.tests.count == 1

    def test_the_baseline_shadow_ignores_a_passed_over_id(self, config, harness):
        harness.scoped_result = PASSED
        verify.seed_main_baseline(MAIN_SHA, {junit_spelling(V_ID)})

        record = _probed(config, harness, _passed_over_t())

        assert record.ids_wholly_in_baseline == BaselineShadow(wholly=True, mapped_root_to_module=False)


# --- what main failed twice (tasks 15254, 15275) ----------------------------

OTHER_NODE = 'A/tests/test_other.py::test_z'
Y_NODE = 'A/tests/test_a.py::test_y'
RELATIVE_B = 'tests/test_b.py::test_q'


def _probe_files(harness: MainProbeHarness, *files: str) -> None:
    for file in files:
        path = harness.config.project_root / 'probe' / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('def test_x(): pass\n')


def _wholly_preexisting_red() -> VerifyResult:
    verify.seed_main_baseline(MAIN_SHA, {JUNIT_X, JUNIT_Y})
    return _merge_failing(
        {'A': [JUNIT_X, JUNIT_Y]}, test_output=f'FAILED {NODE} - AssertionError\nFAILED {Y_NODE} - boom\n2 failed\n',
    )


class TestWhatMainFailedTwice:
    def test_a_signature_match_names_what_the_confirm_rerun_failed_again(self, config, harness):
        _probe_files(harness, 'A/tests/test_a.py', 'A/tests/test_other.py')
        harness.scoped_result = replace(
            MAIN_ALIKE, test_output=f'FAILED {NODE} - AssertionError\nFAILED {OTHER_NODE} - boom\n2 failed\n',
        )
        harness.main_ids = {'A': [JUNIT_X]}
        harness.module_output = {'A': f'FAILED {NODE} - AssertionError\n1 failed\n'}

        verdict, record = _answered(config, harness, FAILING)

        assert (record.decision.path, record.decision.reason) == (ProbePath.LEGACY_PROBE, ProbeReason.SIGNATURE_MATCH)
        assert set(harness.probed_prefixes()) == {'A'}, 'the confirm gate re-ran main\'s failures'
        assert record.decision.flake_gate_secs is not None
        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA, failed_twice_on_main=frozenset({NODE}))

    def test_a_module_relative_id_is_named_as_its_modules_rerun_named_it(self, config, harness):
        hint = f'FAILED {RELATIVE_B} - AssertionError'
        _probe_files(harness, 'B/tests/test_b.py')
        harness.scoped_result = replace(MAIN_ALIKE, test_output=f'{hint}\n1 failed\n', cause_hint=hint)
        harness.main_ids = {'B': ['tests.test_b::test_q']}
        harness.module_output = {'B': f'FAILED B/{RELATIVE_B} - AssertionError\n1 failed\n'}

        verdict, _ = _answered(config, harness, replace(FAILING, cause_hint=hint))

        assert verdict == MainProbeVerdict(
            MainProbeAnswer.PREEXISTING, MAIN_SHA, failed_twice_on_main=frozenset({f'B/{RELATIVE_B}'}),
        )

    def test_a_signature_match_whose_gate_could_not_rerun_names_nothing(self, config, harness):
        harness.scoped_result = replace(MAIN_ALIKE, test_output=f'FAILED {NODE} - AssertionError\n1 failed\n')

        verdict, record = _answered(config, harness, FAILING)

        assert (record.decision.verdict, record.decision.reason) == (ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH)
        assert harness.module_runs == []
        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA)

    def test_a_wholly_preexisting_id_diff_names_what_the_mu_fork_rerun_failed_again(self, config, harness):
        _probe_files(harness, 'A/tests/test_a.py')
        harness.main_ids = {'A': [JUNIT_X]}
        harness.module_output = {'A': f'FAILED {NODE} - AssertionError\n1 failed\n'}

        verdict, record = _answered(config, harness, _wholly_preexisting_red(), role='merge')

        assert record.decision.reason is ProbeReason.ID_DIFF_PREEXISTING
        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA, failed_twice_on_main=frozenset({NODE}))

    def test_a_wholly_preexisting_id_diff_whose_gate_could_not_rerun_names_nothing(self, config, harness):
        verdict, record = _answered(config, harness, _wholly_preexisting_red(), role='merge')

        assert (record.decision.verdict, record.decision.reason) == (
            ProbeVerdict.INHERITED, ProbeReason.ID_DIFF_PREEXISTING,
        )
        assert harness.module_runs == []
        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA)

    def test_a_mu_fork_cache_hit_names_the_ids_its_rerun_failed_again(self, config, harness):
        _probe_files(harness, 'A/tests/test_a.py')
        harness.main_ids = {'A': [JUNIT_X]}
        harness.module_output = {'A': f'FAILED {NODE} - AssertionError\n1 failed\n'}
        red = _wholly_preexisting_red()
        first, _ = _answered(config, harness, red, role='merge')
        reruns = len(harness.module_runs)

        again, record = _answered(config, harness, red, role='merge')

        assert record.decision.reason is ProbeReason.ID_DIFF_PREEXISTING
        assert len(harness.module_runs) == reruns, 'a cached confirmed red is not re-run'
        assert again == first == MainProbeVerdict(
            MainProbeAnswer.PREEXISTING, MAIN_SHA, failed_twice_on_main=frozenset({NODE}),
        )

    def test_a_signature_cache_hit_names_nothing(self, config, harness):
        harness.scoped_result = replace(MAIN_ALIKE, test_output=f'FAILED {NODE} - AssertionError\n1 failed\n')
        _answered(config, harness, FAILING)

        verdict, record = _answered(config, harness, FAILING)

        assert (record.decision.path, record.decision.verdict) == (ProbePath.PROBE_CACHE_HIT, ProbeVerdict.INHERITED)
        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA)

    @pytest.mark.parametrize('main', [PASSED, MAIN_OTHER], ids=['main-passing', 'signature-mismatch'])
    def test_a_task_own_answer_names_nothing(self, config, harness, main):
        harness.scoped_result = main

        verdict, record = _answered(config, harness, FAILING)

        assert record.decision.verdict is ProbeVerdict.TASK_OWN
        assert verdict == MainProbeVerdict(MainProbeAnswer.NOT_MAIN)
