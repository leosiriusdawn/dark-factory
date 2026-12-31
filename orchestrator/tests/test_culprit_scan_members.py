"""The culprit scan's run-all member checks: each runs its member alone, on real git repos.

The repos of ``_culprit_scan_repo.py`` also hold the stub suite of
``_run_all_suite.py``. A member check names itself, so every scan here that
has no pytest check runs with no modules at all. Every test also checks that
no ``_culpritscan-*`` worktree, lock or registration is left behind (N3).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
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
    scan_stacked,
    scan_worktrees,
)
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _run_all_suite import MEMBER_COMMAND, failing_on, suite_files
from shared.merge_evidence import Check, CheckKind

from orchestrator.config import ModuleConfig
from orchestrator.merge_lane import culprit_scan
from orchestrator.merge_lane.culprit_scan import (
    CheckStatus,
    MemberVerdict,
    ScanInput,
    ScanOutcome,
    TreeRun,
)

pytestmark = [
    pytest.mark.xdist_group('culprit_scan_real_pytest'),
    pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT),
]

PASS, FAIL, ABSENT, ERROR = CheckStatus.PASS, CheckStatus.FAIL, CheckStatus.ABSENT, CheckStatus.ERROR
CULPRIT, CLEARED, RELEASED = MemberVerdict.CULPRIT, MemberVerdict.CLEARED, MemberVerdict.RELEASED

NO_MODULES: Mapping[str, ModuleConfig] = {}

BOOM = Check(CheckKind.RUN_ALL_MEMBER, None, 'test_boom.sh')
OTHER = Check(CheckKind.RUN_ALL_MEMBER, None, 'test_other.sh')
FLAKY = Check(CheckKind.RUN_ALL_MEMBER, None, 'test_flaky.sh')
NEW = Check(CheckKind.RUN_ALL_MEMBER, None, 'test_new.sh')
T = Check(CheckKind.TEST, None, probe_id('t'))

BREAKS_BOOM = {'bad_boom.txt': 'breaks test_boom.sh\n'}

_SUITE = suite_files({
    'test_boom.sh': failing_on('bad_boom.txt'),
    'test_other.sh': failing_on('bad_other.txt'),
    'test_flaky.sh': 'test -e .flaky-ran || { touch .flaky-ran; exit 1; }\n',
})


def _suite_repo(tmp_path: Path) -> ScanRepo:
    repo = init_scan_repo(tmp_path / 'repo')
    repo.commit_root(_SUITE)
    return repo


def _tree_of(
    repo: ScanRepo, brought: Mapping[str, str], checks: Sequence[Check],
    *, modules: Mapping[str, ModuleConfig] = NO_MODULES, member_command: str | None = MEMBER_COMMAND,
) -> TreeRun:
    """The run of *checks* on a root holding the suite and *brought*, with nothing left behind."""
    run, git_ops = run_repo_tree(
        repo, repo.commit_root(brought), checks, modules=modules, member_command=member_command,
    )
    assert scan_worktrees(git_ops) == ()
    return run


@pytest.mark.large
class TestRunTreeMembers:
    """A member check on one tree: its own finish record decides, and no module is consulted."""

    def test_a_failing_member_fails_twice_with_evidence_naming_it(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), BREAKS_BOOM, [BOOM])

        assert run.problem is None
        assert dict(run.statuses) == {BOOM: FAIL}
        assert dict(run.confirm) == {BOOM: FAIL}
        assert run.failure is not None
        assert 'bad_boom.txt is in this tree' in run.failure.report
        assert run.secs > 0

    def test_a_passing_member_is_run_once(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), {}, [BOOM])

        assert dict(run.statuses) == {BOOM: PASS}
        assert dict(run.confirm) == {}
        assert run.failure is None

    def test_a_member_the_tree_does_not_hold_is_absent(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), {}, [NEW])

        assert run.problem is None
        assert dict(run.statuses) == {NEW: ABSENT}

    def test_a_project_with_no_member_command_gives_an_error(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), BREAKS_BOOM, [BOOM], member_command=None)

        assert dict(run.statuses) == {BOOM: ERROR}
        assert dict(run.confirm) == {}

    def test_a_member_that_fails_once_is_not_confirmed(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), {}, [FLAKY])

        assert dict(run.statuses) == {FLAKY: FAIL}
        assert dict(run.confirm) == {FLAKY: PASS}
        assert run.failure is None

    def test_two_members_each_get_their_own_status(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), BREAKS_BOOM, [OTHER, BOOM])

        assert dict(run.statuses) == {OTHER: PASS, BOOM: FAIL}
        assert dict(run.confirm) == {BOOM: FAIL}

    def test_a_pytest_check_and_a_member_each_get_theirs(self, tmp_path: Path) -> None:
        run = _tree_of(_suite_repo(tmp_path), BREAKS_BOOM, [T, BOOM], modules=module_configs())

        assert dict(run.statuses) == {T: PASS, BOOM: FAIL}
        assert dict(run.confirm) == {BOOM: FAIL}


def _member_tips(repo: ScanRepo, root: str, brought: Mapping[int, Mapping[str, str]]) -> list[str]:
    """Members ``r1``..``r3`` off *root*, each bringing its ``m<i>.txt`` and what *brought* gives it."""
    return [repo.member_branch(f'm{i}', root, {f'm{i}.txt': f'{i}\n', **brought.get(i, {})}) for i in (1, 2, 3)]


def _three_on_main(repo: ScanRepo, brought: Mapping[int, Mapping[str, str]], check: Check) -> ScanInput:
    root = repo.git('rev-parse', 'HEAD')
    return scan_on_main(root, repo.build_batch(root, _member_tips(repo, root, brought)), [check])


def _scan(repo: ScanRepo, scan: ScanInput) -> dict[str, TreeRun]:
    """The scan's runs by tree, with no modules, each timed, and nothing left behind."""
    runs, _order, git_ops = run_repo_scan(repo, scan, modules=NO_MODULES, member_command=MEMBER_COMMAND)
    assert all(run.secs > 0 for run in runs.values())
    assert scan_worktrees(git_ops) == ()
    return runs


def _statuses(runs: Mapping[str, TreeRun], check: Check) -> dict[str, CheckStatus]:
    return {name: run.statuses[check] for name, run in runs.items()}


@pytest.mark.large
class TestRunScanMembers:
    """run_scan on a member check, then attribute: a failing member convicts like a failing test."""

    def test_the_request_whose_tree_fails_the_member_is_the_culprit(self, tmp_path: Path) -> None:
        repo = _suite_repo(tmp_path)
        scan = _three_on_main(repo, {2: BREAKS_BOOM}, BOOM)

        runs = _scan(repo, scan)

        assert _statuses(runs, BOOM) == {'root': PASS, 'tip': FAIL, 'r1': PASS, 'r2': FAIL, 'r3': PASS}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.ATTRIBUTED
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CULPRIT, 'r3': CLEARED}
        assert dict(verdict.culprit_checks) == {'r2': (BOOM,)}
        incomplete = culprit_scan.attribute(replace(scan, complete=False), tuple(runs.values()))
        assert dict(incomplete.members) == {'r1': RELEASED, 'r2': CULPRIT, 'r3': RELEASED}

    def test_a_request_that_adds_a_failing_member_is_the_culprit(self, tmp_path: Path) -> None:
        repo = _suite_repo(tmp_path)
        scan = _three_on_main(repo, {2: {'suite/test_new.sh': 'exit 1\n'}}, NEW)

        runs = _scan(repo, scan)

        assert _statuses(runs, NEW) == {'root': ABSENT, 'tip': FAIL, 'r1': ABSENT, 'r2': FAIL, 'r3': ABSENT}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert dict(verdict.members) == {'r1': CLEARED, 'r2': CULPRIT, 'r3': CLEARED}

    def test_a_member_the_root_fails_convicts_nobody(self, tmp_path: Path) -> None:
        repo = _suite_repo(tmp_path)
        repo.commit_root(BREAKS_BOOM)
        scan = _three_on_main(repo, {}, BOOM)

        runs = _scan(repo, scan)

        assert _statuses(runs, BOOM) == {'root': FAIL, 'tip': FAIL}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.CONTROL_FAILED
        assert verdict.main_failed == (BOOM,)
        assert dict(verdict.members) == {'r1': RELEASED, 'r2': RELEASED, 'r3': RELEASED}
        assert dict(verdict.culprit_checks) == {}

    def test_a_member_the_work_ahead_fails_convicts_nobody(self, tmp_path: Path) -> None:
        repo = _suite_repo(tmp_path)
        root = repo.git('rev-parse', 'HEAD')
        ahead = repo.member_branch('ahead', root, BREAKS_BOOM)
        scan = scan_stacked(root, repo.build_batch(ahead, _member_tips(repo, root, {})), [BOOM])

        runs = _scan(repo, scan)

        assert _statuses(runs, BOOM) == {'root': PASS, 'base': FAIL, 'tip': FAIL}
        verdict = culprit_scan.attribute(scan, tuple(runs.values()))
        assert verdict.outcome is ScanOutcome.CONTROL_FAILED
        assert verdict.ahead_failed == (BOOM,)
        assert dict(verdict.culprit_checks) == {}
