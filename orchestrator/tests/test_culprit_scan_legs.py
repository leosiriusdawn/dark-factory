"""The culprit scan's lint and type-check checks: each runs as its module's leg alone, on real git repos.

The repos come from ``_culprit_scan_repo.py``, whose modules' lint and type
legs fail on ``<module>/bad_lint.txt`` and ``<module>/bad_type.txt``. Every
test also checks that no ``_culpritscan-*`` worktree, lock or registration is
left behind (N3).
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pytest
from _culprit_scan_repo import (
    ScanRepo,
    init_scan_repo,
    module_configs,
    probe_id,
    run_repo_scan,
    run_repo_tree,
    scan_on_main,
    scan_worktrees,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from shared.merge_evidence import Check, CheckKind

from orchestrator.config import ModuleConfig
from orchestrator.merge_lane import culprit_scan
from orchestrator.merge_lane.culprit_scan import CheckStatus, MemberVerdict, ScanOutcome

pytestmark = [
    pytest.mark.xdist_group('culprit_scan_real_pytest'),
    pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
]

PASS, FAIL, ABSENT, ERROR = CheckStatus.PASS, CheckStatus.FAIL, CheckStatus.ABSENT, CheckStatus.ERROR
CULPRIT, CLEARED = MemberVerdict.CULPRIT, MemberVerdict.CLEARED

LINT = Check(CheckKind.LINT, 'pkg', None)
TYPE = Check(CheckKind.TYPE, 'pkg', None)
LIB_LINT = Check(CheckKind.LINT, 'lib', None)
T = Check(CheckKind.TEST, None, probe_id('t'))
FLAKY = Check(CheckKind.TEST, None, probe_id('flaky'))

#: A lint leg that fails the first time it runs in a tree and passes after.
_FLAKY_LINT = 'test -e pkg/.lint-ran || { touch pkg/.lint-ran; exit 1; }'

#: A lint leg that fails as a full disk does, an infra-transient category.
_DISK_FULL_LINT = "echo 'OSError: [Errno 28] No space left on device' >&2; exit 1"


def _pkg_with(**overrides: str | float | None) -> dict[str, ModuleConfig]:
    """The repo's ``pkg`` module with *overrides* applied."""
    return {'pkg': replace(module_configs()['pkg'], **overrides)}


@pytest.mark.large
class TestRunTreeLegs:
    """A leg check on one tree: PASS or FAIL by its exit, ABSENT without its module, ERROR when it cannot run."""

    def test_a_red_type_leg_fails_twice_and_a_clean_lint_leg_passes(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({'pkg/bad_type.txt': 'breaks the type leg\n'})

        run, git_ops = run_repo_tree(repo, commit, [LINT, TYPE])

        assert run.problem is None
        assert dict(run.statuses) == {LINT: PASS, TYPE: FAIL}
        assert dict(run.confirm) == {TYPE: FAIL}
        assert run.failure is not None
        assert run.failure.category == 'type_error'
        assert scan_worktrees(git_ops) == ()

    def test_a_leg_of_a_module_not_in_the_tree_is_absent(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = run_repo_tree(repo, commit, [LIB_LINT], modules=module_configs(lib=True))

        assert dict(run.statuses) == {LIB_LINT: ABSENT}
        assert run.problem is None
        assert scan_worktrees(git_ops) == ()

    def test_a_leg_of_an_unregistered_module_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')
        nowhere, global_lint = Check(CheckKind.LINT, 'nowhere', None), Check(CheckKind.LINT, '__global__', None)

        run, git_ops = run_repo_tree(repo, commit, [nowhere, global_lint, LINT])

        assert dict(run.statuses) == {nowhere: ERROR, global_lint: ERROR, LINT: PASS}
        assert scan_worktrees(git_ops) == ()

    def test_a_leg_the_module_has_no_command_for_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = run_repo_tree(repo, commit, [LINT, TYPE], modules=_pkg_with(lint_command=None))

        assert dict(run.statuses) == {LINT: ERROR, TYPE: PASS}
        assert scan_worktrees(git_ops) == ()

    @pytest.mark.timing(reason='the leg timeout expiring is the behaviour under test')
    def test_a_leg_that_times_out_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = run_repo_tree(
            repo, commit, [LINT], modules=_pkg_with(lint_command='sleep 30', verify_command_timeout_secs=1),
        )

        assert dict(run.statuses) == {LINT: ERROR}
        assert run.problem is None
        assert scan_worktrees(git_ops) == ()

    def test_a_leg_that_hits_a_full_disk_is_an_error_and_is_not_rerun(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = run_repo_tree(repo, commit, [LINT], modules=_pkg_with(lint_command=_DISK_FULL_LINT))

        assert dict(run.statuses) == {LINT: ERROR}
        assert dict(run.confirm) == {}
        assert run.failure is None
        assert scan_worktrees(git_ops) == ()

    def test_a_failing_leg_is_run_a_second_time(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = run_repo_tree(repo, commit, [LINT], modules=_pkg_with(lint_command=_FLAKY_LINT))

        assert dict(run.statuses) == {LINT: FAIL}
        assert dict(run.confirm) == {LINT: PASS}
        assert run.failure is None
        assert scan_worktrees(git_ops) == ()

    def test_a_test_and_a_leg_on_one_tree_the_failure_is_the_tests(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({'bad_t.txt': 'breaks test_t\n', 'pkg/bad_lint.txt': 'breaks the lint leg\n'})

        run, git_ops = run_repo_tree(repo, commit, [T, LINT])

        assert dict(run.statuses) == {T: FAIL, LINT: FAIL}
        assert dict(run.confirm) == {T: FAIL, LINT: FAIL}
        assert run.failure is not None
        assert run.failure.category == 'test_failure'
        assert 'test_t' in run.failure.report
        assert scan_worktrees(git_ops) == ()

    def test_the_failure_is_the_confirmed_legs_not_a_flaky_tests(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({'pkg/bad_lint.txt': 'breaks the lint leg\n'})

        run, git_ops = run_repo_tree(repo, commit, [FLAKY, LINT])

        assert dict(run.statuses) == {FLAKY: FAIL, LINT: FAIL}
        assert dict(run.confirm) == {FLAKY: PASS, LINT: FAIL}
        assert run.failure is not None
        assert run.failure.category == 'lint_error'
        assert scan_worktrees(git_ops) == ()


def _three_on_main(repo: ScanRepo, brought: dict[int, dict[str, str]], checks: list[Check]) -> culprit_scan.ScanInput:
    """Members ``r1``..``r3`` on main, each bringing its ``m<i>.txt`` and what *brought* gives it."""
    root = repo.git('rev-parse', 'HEAD')
    tips = [
        repo.member_branch(f'm{i}', root, {f'm{i}.txt': f'{i}\n', **brought.get(i, {})})
        for i in (1, 2, 3)
    ]
    return scan_on_main(root, repo.build_batch(root, tips), checks)


@pytest.mark.large
class TestRunScanLegs:
    """run_scan on leg checks, then attribute: a red leg is scanned like a red test (row 21)."""

    def test_row_21_the_member_that_broke_the_type_leg_is_the_culprit(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        scan = _three_on_main(repo, {2: {'pkg/bad_type.txt': 'breaks the type leg\n'}}, [TYPE])

        runs, order, git_ops = run_repo_scan(repo, scan)

        assert order == ('root', 'tip', 'r1', 'r2', 'r3')
        assert {name: dict(run.statuses) for name, run in runs.items()} == {
            'root': {TYPE: PASS}, 'tip': {TYPE: FAIL}, 'r1': {TYPE: PASS}, 'r2': {TYPE: FAIL}, 'r3': {TYPE: PASS},
        }
        assert dict(runs['r2'].confirm) == {TYPE: FAIL}
        assert runs['r2'].failure is not None
        assert runs['r2'].failure.category == 'type_error'
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CULPRIT, 'r3': CLEARED}
        assert dict(verdict.culprit_checks) == {'r2': (TYPE,)}
        assert scan_worktrees(git_ops) == ()

    def test_a_leg_of_the_module_its_culprit_brought(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        scan = _three_on_main(repo, {2: {'lib/bad_lint.txt': 'brings lib and breaks its lint leg\n'}}, [LIB_LINT])

        runs, _order, git_ops = run_repo_scan(repo, scan, lib=True)

        assert {name: dict(run.statuses) for name, run in runs.items()} == {
            'root': {LIB_LINT: ABSENT}, 'tip': {LIB_LINT: FAIL},
            'r1': {LIB_LINT: ABSENT}, 'r2': {LIB_LINT: FAIL}, 'r3': {LIB_LINT: ABSENT},
        }
        assert dict(runs['r2'].confirm) == {LIB_LINT: FAIL}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CULPRIT, 'r3': CLEARED}
        assert scan_worktrees(git_ops) == ()

    def test_a_test_and_a_leg_with_different_culprits(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        scan = _three_on_main(repo, {
            1: {'bad_t.txt': 'breaks test_t\n'}, 3: {'pkg/bad_lint.txt': 'breaks the lint leg\n'},
        }, [T, LINT])

        runs, _order, git_ops = run_repo_scan(repo, scan)

        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CULPRIT, 'r2': CLEARED, 'r3': CULPRIT}
        assert dict(verdict.culprit_checks) == {'r1': (T,), 'r3': (LINT,)}
        assert scan_worktrees(git_ops) == ()
