"""Before a merge-role probe blames a branch, it runs each new failure by itself on bare main (task 4585).

A real git repo whose main holds, in modules ``pkg`` and ``lib``, a test that
passes only after a neighbour has run. Main's baseline is seeded as a merge
gate that passed there seeds it, and the real ``verify.main_probe_verdict``
runs real pytest on main. ``TestWhatTheFixerIsTold`` asks through the merge
lane's own classifier.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
from _culprit_scan_repo import ScanRepo, make_config
from _git_fixtures import RepoSeed, build_repo
from _merge_worker_drive import make_merge_request
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT

from orchestrator import verify
from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.git_ops import GitOps, WorktreeKind
from orchestrator.main_health_fix_owner import (
    FixSpawnContext,
    MainBreak,
    build_main_fix_task_arguments,
)
from orchestrator.main_probe_answer import MainProbeAnswer, MainProbeVerdict
from orchestrator.main_probe_record import (
    MainProbeRecord,
    ProbeDecision,
    ProbePath,
    ProbeReason,
    ProbeVerdict,
)
from orchestrator.merge_lane.main_health_probe import (
    MAIN_HEALTH_RED_REASON_PREFIX,
    classify_main_health_red,
)
from orchestrator.verify import VerifyResult
from orchestrator.verify_categories import FailureCategory
from orchestrator.verify_evidence import UnitFailure, module_leg_unit
from orchestrator.verify_spec_shared import apply_spec_to_host_config

pytestmark = [
    pytest.mark.large,
    pytest.mark.xdist_group('new_failures_alone_on_main_real_pytest'),
    pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
]

TEST_FILE = 'tests/test_order.py'
NEIGHBOURLY = 'test_needs_a_neighbour'
SOUND = 'test_sound'
SKIPPED = 'test_skipped'

_TEST_ORDER = '''\
import pytest

FILLED = []


def test_fills():
    FILLED.append(1)


def test_needs_a_neighbour():
    assert FILLED


def test_sound():
    pass


@pytest.mark.skip(reason='main does not run it')
def test_skipped():
    raise AssertionError
'''

MODULES = {
    prefix: ModuleConfig(prefix=prefix, test_command='pytest', lint_command=None, type_check_command=None)
    for prefix in ('lib', 'pkg')
}


def node_id(module: str, name: str) -> str:
    return f'{module}/{TEST_FILE}::{name}'


def junit_id(name: str) -> str:
    return f'tests.test_order::{name}'


def red(*names: str, modules: Sequence[str] = ('pkg',)) -> VerifyResult:
    """A merge verify in which *names*, and nothing else, failed in each of *modules*."""
    ids = [junit_id(name) for name in names]
    printed = ''.join(f'FAILED {TEST_FILE}::{name} - AssertionError\n' for _ in modules for name in names)
    return VerifyResult(
        passed=False, test_output=f'{printed}{len(names) * len(modules)} failed in 1.00s\n',
        lint_output='', type_output='', summary='Failures: tests failed',
        cause_hint=f'FAILED {TEST_FILE}::{names[0]}', category='test_failure',
        failing_test_ids=ids, failing_test_ids_by_module={module: ids for module in modules},
        failing_leg_categories=['test_failure'],
        units=tuple(module_leg_unit(module, 'test', 1) for module in modules),
    )


INCIDENT = red(NEIGHBOURLY)

GATE_PASS = VerifyResult(
    passed=True, test_output='', lint_output='', type_output='', summary='All checks passed', category='passed',
    failing_test_ids=[], failing_test_ids_by_module={module: [] for module in MODULES},
    skipped_test_ids=[junit_id(SKIPPED)],
)


@pytest.fixture(autouse=True)
def _fresh_probe_caches() -> Iterator[None]:
    verify.clear_main_probe_caches()
    yield
    verify.clear_main_probe_caches()


@dataclass(frozen=True)
class Rig:
    """The repo, whose main tip a merge gate has just passed on."""

    repo: ScanRepo
    main_sha: str
    config: OrchestratorConfig
    git_ops: GitOps

    @classmethod
    def build(cls, root: Path, *, preprovision_command: str = '') -> Rig:
        files = {
            path: text
            for module in MODULES
            for path, text in ((f'{module}/pytest.ini', '[pytest]\n'), (f'{module}/{TEST_FILE}', _TEST_ORDER))
        }
        repo = ScanRepo(build_repo(root, RepoSeed(files=tuple(files.items()), message='Initial commit')))
        main_sha = repo.git('rev-parse', 'HEAD')
        config = apply_spec_to_host_config(
            make_config(repo.path), verify_env={}, global_verify_command=None,
            module_configs=list(MODULES.values()), field_overrides={'escalate_preexisting_main_break': True},
            git_field_overrides={}, verify_cold_preprovision_command=preprovision_command,
        )
        verify.seed_gate_pass_baseline(main_sha, GATE_PASS)
        return cls(repo, main_sha, config, GitOps(config.git, repo.path))

    def probe(self, failing: VerifyResult) -> tuple[MainProbeVerdict, ProbeDecision]:
        """The merge lane's question about *failing*, asked for a task that touched only ``pkg``."""
        records: list[MainProbeRecord] = []

        async def sink(record: MainProbeRecord) -> None:
            records.append(record)

        verdict = asyncio.run(verify.main_probe_verdict(
            self.repo.path, self.config, [MODULES['pkg']], None, failing, self.git_ops,
            role='merge', record_sink=sink,
        ))
        [record] = records
        return verdict, record.decision

    @property
    def probe_worktrees(self) -> list[Path]:
        return sorted(self.git_ops.worktree_base.glob(f'{WorktreeKind.MAIN_PROBE.value}*'))


@pytest.fixture
def rig(tmp_path: Path) -> Rig:
    return Rig.build(tmp_path / 'repo')


def assert_blamed(verdict: MainProbeVerdict, decision: ProbeDecision) -> None:
    assert verdict == MainProbeVerdict(MainProbeAnswer.NOT_MAIN)
    assert (decision.path, decision.verdict, decision.reason) == (
        ProbePath.BASELINE_HIT, ProbeVerdict.TASK_OWN, ProbeReason.ID_DIFF_ATTRIBUTABLE,
    )


class TestNewFailuresAreRunAloneOnMain:
    """Main owns new failures only when every one of them fails there by itself."""

    def test_a_test_that_fails_alone_on_main_is_not_the_branchs(self, rig: Rig) -> None:
        verdict, decision = rig.probe(INCIDENT)

        assert (verdict.answer, verdict.main_sha) == (MainProbeAnswer.PREEXISTING, rig.main_sha)
        assert verdict.failed_twice_on_main == {node_id('pkg', NEIGHBOURLY)}
        assert verdict.fails_only_alone is True
        assert (decision.path, decision.verdict, decision.reason) == (
            ProbePath.BASELINE_HIT, ProbeVerdict.INHERITED, ProbeReason.ID_DIFF_FAILS_ALONE,
        )
        assert decision.flake_gate_secs is not None
        assert decision.probe_host == 'local'
        assert rig.probe_worktrees == []

    def test_a_test_that_passes_alone_on_main_is_the_branchs(self, rig: Rig) -> None:
        verdict, decision = rig.probe(red(SOUND))

        assert_blamed(verdict, decision)
        assert decision.flake_gate_secs is not None

    @pytest.mark.parametrize(
        'beside', [pytest.param(SOUND, id='main passes it'), pytest.param(SKIPPED, id='main never ran it')],
    )
    def test_a_failure_main_does_not_show_beside_an_order_dependent_test_is_still_the_branchs(
        self, rig: Rig, beside: str,
    ) -> None:
        assert_blamed(*rig.probe(red(NEIGHBOURLY, beside)))

    def test_one_relative_id_red_in_two_modules_is_run_in_both(self, rig: Rig) -> None:
        verdict, _ = rig.probe(red(NEIGHBOURLY, modules=('lib', 'pkg')))

        assert (verdict.answer, verdict.main_sha) == (MainProbeAnswer.PREEXISTING, rig.main_sha)
        assert verdict.failed_twice_on_main == {node_id('lib', NEIGHBOURLY), node_id('pkg', NEIGHBOURLY)}

    @pytest.mark.parametrize(
        'failing',
        [
            pytest.param(
                replace(
                    INCIDENT, lint_output='Found 1 error.', failing_leg_categories=['test_failure', 'lint_error'],
                    units=(
                        *(INCIDENT.units or ()),
                        module_leg_unit(
                            'pkg', 'lint', 1, failure=UnitFailure(FailureCategory.LINT_ERROR, 'Found 1 error.'),
                        ),
                    ),
                ),
                id='a lint red beside it',
            ),
            pytest.param(replace(INCIDENT, failing_leg_categories=None), id='unrecorded leg categories'),
            pytest.param(replace(INCIDENT, test_output='1 failed in 1.00s\n'), id='no node id in the output'),
            pytest.param(
                replace(
                    INCIDENT, units=(*(INCIDENT.units or ()), module_leg_unit('lib', 'test', 1)),
                    failing_test_ids_by_module={**(INCIDENT.failing_test_ids_by_module or {}), 'lib': []},
                ),
                id='a red module that reported no failing id',
            ),
            pytest.param(red(NEIGHBOURLY, modules=('gone',)), id='a module that is not registered'),
        ],
    )
    def test_a_red_the_new_ids_do_not_wholly_explain_is_blamed_without_a_run_on_main(
        self, rig: Rig, failing: VerifyResult,
    ) -> None:
        verdict, decision = rig.probe(failing)

        assert_blamed(verdict, decision)
        assert decision.flake_gate_secs is None
        assert decision.probe_host is None

    def test_a_tree_that_did_not_provision_exonerates_nobody(self, tmp_path: Path) -> None:
        verdict, decision = Rig.build(tmp_path / 'repo', preprovision_command='false').probe(INCIDENT)

        assert_blamed(verdict, decision)
        assert decision.flake_gate_secs is not None


class TestWhatTheFixerIsTold:
    """The fix-main brief says to close the task when main is green, and main's whole suite is green here."""

    def test_the_break_says_how_to_reproduce_it(self, rig: Rig) -> None:
        req = make_merge_request('99', 'task/99', rig.repo.path, rig.config)

        outcome = asyncio.run(classify_main_health_red(rig.git_ops, req, INCIDENT))

        assert outcome is not None
        summary, *paragraphs = outcome.reason.split('\n\n')
        assert summary == f"{MAIN_HEALTH_RED_REASON_PREFIX} (category='test_failure'): {INCIDENT.cause_hint}"
        [note] = [text for text in paragraphs if node_id('pkg', NEIGHBOURLY) in text]
        assert rig.main_sha[:8] in note
        task = build_main_fix_task_arguments(
            MainBreak.of_outcome(outcome), project_root=str(rig.repo.path), spawn_context=FixSpawnContext.FILED,
        )
        assert note in task['details']
