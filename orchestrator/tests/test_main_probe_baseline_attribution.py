"""When a merge-gate pass at main's tip answers the task-role guard without a probe (task 15697).

``verify.main_probe_verdict`` runs for real over ``MainProbeHarness``. Main
fails alike in every scene unless a test says otherwise, so a probe that ran
would answer inherited.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Literal
from unittest.mock import patch

import pytest
from _main_probe_doubles import PROBE_MODULES, EphemeralWorktreeError, MainProbeHarness
from _verify_artifact_fixtures import registry_config

from orchestrator import main_probe_units, verify
from orchestrator.config import OrchestratorConfig
from orchestrator.main_probe_answer import MainProbeAnswer, MainProbeVerdict
from orchestrator.main_probe_record import (
    AuditOutcome,
    MainProbeRecord,
    ProbePath,
    ProbeReason,
    ProbeVerdict,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import UnitFailure, VerifyUnit, module_leg_unit

pytestmark = pytest.mark.medium

MAIN_SHA = 'abcdef12' * 5
OTHER_SHA = '12abcdef' * 5
TEST_FILES = (
    'A/tests/test_a.py', 'B/tests/test_b.py', 'C/tests/test_c.py', 'A/tests/test_both.py', 'B/tests/test_both.py',
)
A_ID = 'A/tests/test_a.py::test_x'
B_ID = 'B/tests/test_b.py::test_y'
LINT_RED = module_leg_unit('A', 'lint', 1, failure=UnitFailure(FailureCategory.LINT_ERROR, 'Found 1 error.'))
LINT_RED_UNRECORDED = module_leg_unit('A', 'lint', 1)

Seed = Callable[[], None]


def red(*node_ids: str, modules: Sequence[str] = ('A',), beside: Sequence[VerifyUnit] = ()) -> VerifyResult:
    """A verify whose *modules*' test legs failed on *node_ids*, with the units *beside* them."""
    failed = ''.join(f'FAILED {node_id} - AssertionError\n' for node_id in node_ids)
    return VerifyResult(
        passed=False, test_output=f'{failed}{len(node_ids)} failed in 1.00s\n', lint_output='', type_output='',
        summary='Failures: tests failed', cause_hint=f'FAILED {node_ids[0]}' if node_ids else 'tests failed',
        category='test_failure',
        units=(*(module_leg_unit(module, 'test', 1) for module in modules), *beside),
    )


RED = red(A_ID)
PASSED = VerifyResult(
    passed=True, test_output='', lint_output='', type_output='', summary='All checks passed', category='passed',
)


def fails_like(failing: VerifyResult) -> VerifyResult:
    return VerifyResult(
        passed=False, test_output='', lint_output='', type_output='', summary='Failures: main',
        cause_hint=failing.cause_hint, category=failing.category,
    )


def gate_verify(
    *skipped: str, failed_first: Mapping[str, list[str]] | None = None, reported: Sequence[str] = ('A', 'B', 'C'),
) -> VerifyResult:
    """A passing full-breadth gate verify that skipped *skipped*, and saw *failed_first* fail before it passed."""
    by_module = {module: list((failed_first or {}).get(module, ())) for module in reported}
    return replace(
        PASSED, failing_test_ids=sorted(test_id for ids in by_module.values() for test_id in ids),
        failing_test_ids_by_module=by_module, skipped_test_ids=list(skipped),
    )


def seeded(gate: VerifyResult, sha: str = MAIN_SHA) -> Seed:
    return lambda: verify.seed_gate_pass_baseline(sha, gate)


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


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    tree = tmp_path / 'task'
    for file in TEST_FILES:
        (tree / file).parent.mkdir(parents=True, exist_ok=True)
        (tree / file).write_text('')
    return tree


class Guard:
    """The guard over one task worktree and one scripted main."""

    def __init__(self, config: OrchestratorConfig, harness: MainProbeHarness, worktree: Path) -> None:
        self._config = config
        self._harness = harness
        self._worktree = worktree

    def ask(
        self, failing: VerifyResult, *, role: Literal['merge', 'task'] = 'task',
        main: VerifyResult | Exception | None = None, audit_skip: bool = False,
    ) -> tuple[MainProbeVerdict, MainProbeRecord]:
        """The answer on *failing* and its record, when main answers *main*, or by default fails like it."""
        self._harness.scoped_result = fails_like(failing) if main is None else main
        sink = _Sink()
        with self._harness.patched():
            verdict = asyncio.run(verify.main_probe_verdict(
                self._worktree, self._config, list(PROBE_MODULES.values()), ['A/src/a.py'], failing,
                self._harness.git_ops, role=role, record_sink=sink, audit_skip=audit_skip,
            ))
        [record] = sink.records
        return verdict, record

    def assert_main_untouched(self) -> None:
        assert self._harness.worktrees == []
        assert self._harness.module_runs == []
        assert self._harness.whole_tree_runs == []

    def assert_only_the_legacy_probe_ran(self) -> None:
        assert len(self._harness.worktrees) == 1
        assert self._harness.module_runs == []
        assert len(self._harness.whole_tree_runs) == 1


@pytest.fixture
def guard(config: OrchestratorConfig, harness: MainProbeHarness, worktree: Path) -> Guard:
    return Guard(config, harness, worktree)


def described(record: MainProbeRecord) -> tuple[ProbePath, ProbeVerdict, ProbeReason | None]:
    return record.decision.path, record.decision.verdict, record.decision.reason


ATTRIBUTED = (ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.BASELINE_ATTRIBUTED)
LEGACY_INHERITED = (ProbePath.LEGACY_PROBE, ProbeVerdict.INHERITED, ProbeReason.SIGNATURE_MATCH)


class TestTheGatePassAnswers:
    @pytest.mark.parametrize('failing', [
        pytest.param(red(A_ID, 'A/tests/test_a.py::TestC::test_m'), id='repo-root-ids'),
        pytest.param(red('tests/test_a.py::test_x'), id='module-relative-id'),
        pytest.param(red(A_ID, 'tests/test_b.py::test_y', modules=('A', 'B')), id='two-red-modules'),
    ])
    def test_a_red_main_proved_green_is_the_tasks_own_without_a_probe(self, guard, failing):
        seeded(gate_verify('tests.test_a::test_elsewhere'))()

        verdict, record = guard.ask(failing)

        assert verdict == MainProbeVerdict(MainProbeAnswer.NOT_MAIN)
        assert described(record) == ATTRIBUTED
        decision = record.decision
        assert decision.cache_entry_age_secs is not None and decision.cache_entry_age_secs >= 0
        assert (decision.probe, decision.probe_host, decision.cold_fill) == (None, None, None)
        assert record.main_sha == MAIN_SHA
        guard.assert_main_untouched()


class TestTheProbeStillRuns:
    @pytest.mark.parametrize(('failing', 'gate'), [
        pytest.param(RED, gate_verify('tests.test_a::test_x'), id='main-skipped-it-spelled-module-relative'),
        pytest.param(RED, gate_verify('tests.test_a'), id='main-skipped-the-whole-file'),
        pytest.param(
            RED, gate_verify(failed_first={'A': ['tests.test_a::test_x']}), id='the-gate-saw-it-fail-before-passing',
        ),
        pytest.param(RED, gate_verify(reported=('B', 'C')), id='the-gate-collected-no-junit-for-the-red-module'),
        pytest.param(red(A_ID, 'C/tests/test_c.py::test_z'), gate_verify(), id='an-id-in-a-module-that-is-not-red'),
        pytest.param(red(A_ID, 'A/tests/test_gone.py::test_x'), gate_verify(), id='an-id-whose-file-is-not-there'),
        pytest.param(
            red(A_ID, B_ID, 'tests/test_both.py::test_z', modules=('A', 'B')), gate_verify(),
            id='an-id-two-red-modules-could-own',
        ),
        pytest.param(red(A_ID, modules=('A', 'B')), gate_verify(), id='a-red-module-no-id-names'),
        pytest.param(red(A_ID, beside=(LINT_RED,)), gate_verify(), id='a-red-lint-leg'),
        pytest.param(red(A_ID, beside=(LINT_RED_UNRECORDED,)), gate_verify(), id='a-red-lint-leg-without-a-failure'),
        pytest.param(replace(RED, units=None), gate_verify(), id='units-unrecorded'),
        pytest.param(red(), gate_verify(), id='no-id-named'),
    ])
    def test_a_red_the_gate_pass_cannot_answer_for(self, guard, failing, gate):
        seeded(gate)()

        verdict, record = guard.ask(failing)

        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA)
        assert described(record) == LEGACY_INHERITED
        guard.assert_only_the_legacy_probe_ran()

    @pytest.mark.parametrize('seed', [
        pytest.param(lambda: None, id='an-empty-cache'),
        pytest.param(seeded(gate_verify(), OTHER_SHA), id='a-gate-pass-at-another-sha'),
        pytest.param(
            lambda: verify.seed_main_baseline(MAIN_SHA, frozenset(), skipped=frozenset()), id='a-probes-own-fill',
        ),
        pytest.param(seeded(replace(gate_verify(), skipped_test_ids=None)), id='a-gate-pass-without-skip-evidence'),
    ])
    def test_a_tip_no_gate_pass_vouches_for(self, guard, seed):
        seed()

        _, record = guard.ask(RED)

        assert described(record) == LEGACY_INHERITED
        guard.assert_only_the_legacy_probe_ran()

    def test_an_attribution_that_raises_is_logged_and_probes(self, guard, caplog):
        seeded(gate_verify())()

        with (
            patch.object(main_probe_units, 'red_test_modules_only', side_effect=RuntimeError('unreadable units')),
            caplog.at_level(logging.WARNING, logger='orchestrator.verify'),
        ):
            _, record = guard.ask(RED)

        assert described(record) == LEGACY_INHERITED
        [warning] = [r for r in caplog.records if r.exc_info and 'unreadable units' in str(r.exc_info[1])]
        assert MAIN_SHA[:8] in warning.getMessage()


MERGE_RED = replace(
    RED, failing_test_ids=['tests.test_a::test_x'], failing_test_ids_by_module={'A': ['tests.test_a::test_x']},
)
ID_DIFF_ATTRIBUTABLE = (ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.ID_DIFF_ATTRIBUTABLE)


def test_merge_role_keeps_its_own_id_diff_over_the_same_gate_pass(guard):
    seeded(gate_verify())()

    _, record = guard.ask(MERGE_RED, role='merge')

    assert described(record) == ID_DIFF_ATTRIBUTABLE
    guard.assert_main_untouched()


class TestAnAuditedSkip:
    """With ``audit_skip`` the guard probes main although the gate pass had answered, and the probe's answer stands."""

    @pytest.fixture(autouse=True)
    def _a_gate_pass_at_the_tip(self) -> None:
        seeded(gate_verify())()

    def test_main_passing_agrees(self, guard):
        verdict, record = guard.ask(RED, main=PASSED, audit_skip=True)

        assert verdict == MainProbeVerdict(MainProbeAnswer.NOT_MAIN)
        assert described(record) == (ProbePath.LEGACY_PROBE, ProbeVerdict.TASK_OWN, ProbeReason.PROBE_PASSED)
        assert record.audit is AuditOutcome.AGREED
        guard.assert_only_the_legacy_probe_ran()

    def test_main_failing_alike_disagrees_and_is_the_answer(self, guard):
        verdict, record = guard.ask(RED, audit_skip=True)

        assert verdict == MainProbeVerdict(MainProbeAnswer.PREEXISTING, MAIN_SHA)
        assert described(record) == LEGACY_INHERITED
        assert record.audit is AuditOutcome.DISAGREED

    def test_a_probe_verify_that_raises_is_inconclusive(self, guard):
        verdict, record = guard.ask(RED, main=RuntimeError('probe blew up'), audit_skip=True)

        assert verdict == MainProbeVerdict(MainProbeAnswer.DROPPED)
        assert described(record) == (ProbePath.LEGACY_PROBE, ProbeVerdict.FAILSAFE, None)
        assert record.audit is AuditOutcome.INCONCLUSIVE

    @pytest.mark.parametrize(('error', 'path'), [
        (EphemeralWorktreeError('no worktree'), ProbePath.WORKTREE_ERROR),
        (RuntimeError('disk gone'), ProbePath.ERROR),
    ])
    def test_a_probe_with_no_worktree_is_inconclusive(self, guard, harness, error, path):
        harness.worktree_error = error

        verdict, record = guard.ask(RED, audit_skip=True)

        assert verdict == MainProbeVerdict(MainProbeAnswer.DROPPED)
        assert described(record) == (path, ProbeVerdict.FAILSAFE, None)
        assert record.audit is AuditOutcome.INCONCLUSIVE

    @pytest.mark.parametrize(('failing', 'sha'), [
        pytest.param(red(A_ID, beside=(LINT_RED,)), MAIN_SHA, id='a-red-lint-leg'),
        pytest.param(RED, OTHER_SHA, id='a-tip-no-gate-pass-vouches-for'),
    ])
    def test_a_probe_that_would_have_run_anyway_is_no_audit(self, guard, failing, sha):
        verify.clear_main_probe_caches()
        seeded(gate_verify(), sha)()

        _, record = guard.ask(failing, audit_skip=True)

        assert described(record) == LEGACY_INHERITED
        assert record.audit is None

    def test_a_skip_not_asked_to_be_audited_has_no_audit(self, guard):
        _, record = guard.ask(RED)

        assert described(record) == ATTRIBUTED
        assert record.audit is None


class TestAnInheritedVerdictWithdrawsTheGatePass:
    """Main failing at the tip refutes its gate pass, so every later red there is probed again."""

    SIBLING_RED = red('A/tests/test_a.py::test_sibling')

    @pytest.fixture(autouse=True)
    def _a_gate_pass_at_the_tip(self) -> None:
        seeded(gate_verify())()

    @pytest.mark.parametrize('inherited', [
        pytest.param({'failing': RED, 'audit_skip': True}, id='an-audit'),
        pytest.param({'failing': red(A_ID, beside=(LINT_RED,))}, id='a-red-the-gate-pass-never-answered'),
    ])
    def test_a_later_red_at_the_same_tip_is_probed(self, guard, inherited):
        guard.ask(**inherited)

        _, record = guard.ask(self.SIBLING_RED)

        assert described(record) == LEGACY_INHERITED

    def test_main_passing_an_audit_keeps_it(self, guard):
        guard.ask(RED, main=PASSED, audit_skip=True)

        _, record = guard.ask(self.SIBLING_RED)

        assert described(record) == ATTRIBUTED

    def test_the_merge_role_answer_and_the_entrys_age_are_unchanged(self, guard):
        _, before = guard.ask(MERGE_RED, role='merge')
        guard.ask(RED, audit_skip=True)

        _, after = guard.ask(MERGE_RED, role='merge')

        assert described(before) == described(after) == ID_DIFF_ATTRIBUTABLE
        assert before.decision.cache_entry_age_secs is not None and after.decision.cache_entry_age_secs is not None
        assert after.decision.cache_entry_age_secs > before.decision.cache_entry_age_secs
