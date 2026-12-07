"""The culprit scan engine on real git repos and a real pytest: ``run_tree``, ``run_scan`` and the command.

The repos come from ``_culprit_scan_repo.py``; every test also checks that no
``_culpritscan-*`` worktree, lock or registration is left behind (N3).
"""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path

import pytest
from _culprit_scan_repo import (
    ScanRepo,
    init_scan_repo,
    make_config,
    module_configs,
    probe_id,
    scan_worktrees,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from shared.merge_evidence import Check, CheckKind

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import culprit_scan
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem, TreeRun

pytestmark = [
    pytest.mark.xdist_group('culprit_scan_real_pytest'),
    pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
]

PASS, FAIL, ABSENT, ERROR = CheckStatus.PASS, CheckStatus.FAIL, CheckStatus.ABSENT, CheckStatus.ERROR


def _check(test_id: str) -> Check:
    return Check(kind=CheckKind.TEST, module=None, test_id=test_id)


T = _check(probe_id('t'))
FLAKY = _check(probe_id('flaky'))
OK = _check(probe_id('ok'))
HANG = _check(probe_id('hang'))
ABSENT_FILE = _check('pkg/tests/test_not_here.py::test_x')
MISSING_TEST = _check('pkg/tests/test_probe.py::test_missing')
BROKEN = _check('pkg/tests/test_broken.py::test_x')
NO_MODULE = _check('tests/test_nowhere.py::test_x')


def _run_tree(
    repo: ScanRepo,
    commit: str,
    checks: Sequence[Check],
    *,
    budget_secs: float = 240.0,
    preprovision_command: str = '',
) -> tuple[TreeRun, GitOps]:
    config = make_config(repo.path, preprovision_command=preprovision_command)
    git_ops = GitOps(config.git, repo.path)
    run = asyncio.run(culprit_scan.run_tree(
        git_ops, config, module_configs(), commit, checks, budget_secs=budget_secs,
    ))
    return run, git_ops


@pytest.mark.large
class TestRunTree:
    """One tree, mapped on itself, run twice for what fails; it returns rather than raises."""

    def test_each_check_reads_what_the_tree_says_of_it(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({'bad_t.txt': 'breaks test_t\n'})

        run, git_ops = _run_tree(repo, commit, [T, FLAKY, OK, ABSENT_FILE, MISSING_TEST])

        assert run.tree == 'control'
        assert run.problem is None
        assert dict(run.statuses) == {
            T: FAIL, FLAKY: FAIL, OK: PASS, ABSENT_FILE: ABSENT, MISSING_TEST: ABSENT,
        }
        assert dict(run.confirm) == {T: FAIL, FLAKY: PASS}
        assert run.failure is not None
        assert run.failure.category
        assert 'test_t' in run.failure.report
        assert run.secs > 0
        assert scan_worktrees(git_ops) == ()

    def test_an_id_of_a_file_that_does_not_import_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.commit_root({
            'pkg/tests/test_broken.py': 'import not_a_module_anywhere\n\n\ndef test_x():\n    pass\n',
        })

        run, git_ops = _run_tree(repo, commit, [BROKEN, OK])

        assert dict(run.statuses) == {BROKEN: ERROR, OK: PASS}
        assert run.problem is None
        assert scan_worktrees(git_ops) == ()

    def test_an_id_that_maps_to_no_module_is_an_error(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = _run_tree(repo, commit, [NO_MODULE, OK])

        assert dict(run.statuses) == {NO_MODULE: ERROR, OK: PASS}
        assert scan_worktrees(git_ops) == ()

    def test_a_hanging_test_is_over_budget(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = _run_tree(repo, commit, [HANG], budget_secs=8.0)

        assert run.problem is TreeProblem.OVER_BUDGET
        assert run.secs > 0
        assert scan_worktrees(git_ops) == ()

    def test_a_commit_that_does_not_exist_cannot_be_provisioned(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')

        run, git_ops = _run_tree(repo, 'f' * 40, [T])

        assert run.problem is TreeProblem.PROVISION_FAILED
        assert dict(run.statuses) == {}
        assert scan_worktrees(git_ops) == ()

    def test_a_failing_provisioning_command_is_a_provisioning_failure(self, tmp_path: Path) -> None:
        repo = init_scan_repo(tmp_path / 'repo')
        commit = repo.git('rev-parse', 'HEAD')

        run, git_ops = _run_tree(repo, commit, [T], preprovision_command='false')

        assert run.problem is TreeProblem.PROVISION_FAILED
        assert run.secs > 0
        assert scan_worktrees(git_ops) == ()
