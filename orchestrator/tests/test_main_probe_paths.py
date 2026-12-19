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
from pathlib import Path
from typing import Literal

import pytest
from _main_probe_doubles import PROBE_MODULES, EphemeralWorktreeError, MainProbeHarness
from _verify_artifact_fixtures import registry_config

from orchestrator import verify, verify_fallback_floor
from orchestrator.config import OrchestratorConfig
from orchestrator.main_probe_record import (
    MainProbeRecord,
    ProbePath,
    ProbeReason,
    ProbeVerdict,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_command_resources import Capture, CommandResources
from orchestrator.verify_evidence import module_leg_unit, plan_hash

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

    ids = verify._extract_failing_test_ids(FAILING.test_output)
    assert record.failure.tests.count == len(ids) == 2
    assert record.failure.tests.ids == tuple(sorted(ids))
    assert record.failure.category == 'test_failure'
    assert [leg.module for leg in record.failure.legs] == ['A']
