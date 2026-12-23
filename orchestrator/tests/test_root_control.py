"""The root control's check mapping and its control run (plans/rotating-merge-test-schedule-prd.md §6.6)."""
from __future__ import annotations

import asyncio
import dataclasses

import pytest
from _culprit_scan_repo import init_scan_repo, make_config, module_configs, scan_worktrees
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from shared.merge_evidence import Check, CheckKind

from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.culprit_scan import CheckStatus, TreeProblem, TreeRun
from orchestrator.merge_lane.root_control import (
    FileCheck,
    FileCheckViolation,
    control_run_data,
    failed_twice,
    file_checks_of,
    red_test_modules,
    run_control,
)
from orchestrator.verify_evidence import UnitOutcome, UnitTier, VerifyUnit, module_leg_name

#: Assigned through a name, so the frozen-field write type-checks and is still made at runtime.
_FILE_FIELD = 'file'


def _test(test_id: str) -> Check:
    return Check(CheckKind.TEST, None, test_id)


def _unit(module: str, leg: str, outcome: UnitOutcome) -> VerifyUnit:
    return VerifyUnit(unit=module_leg_name(module, leg), tier=UnitTier.MODULE, key=None, outcome=outcome)


class TestFileCheck:
    def test_a_module_file_names_its_module_and_its_root_qualified_run_check(self):
        check = FileCheck(_test('tests/test_x.py::T::t'), 'pkg/tests/test_x.py')

        assert check.module == 'pkg'
        assert check.run_check == _test('pkg/tests/test_x.py::T::t')

    def test_a_root_file_has_no_module_and_runs_its_own_id(self):
        check = FileCheck(_test('tests/test_x.py::t'), 'tests/test_x.py')

        assert check.module is None
        assert check.run_check == _test('tests/test_x.py::t')

    def test_a_lint_check_is_refused_naming_both_values(self):
        lint = Check(CheckKind.LINT, 'pkg', None)

        with pytest.raises(FileCheckViolation) as err:
            FileCheck(lint, 'pkg/tests/test_x.py')
        assert 'pkg/tests/test_x.py' in str(err.value)
        assert 'lint' in str(err.value)

    @pytest.mark.parametrize('file', ['pkg/tests/test_y.py', 'pkg/xtests/test_x.py', 'test_x.py'])
    def test_a_file_not_ending_in_the_ids_file_is_refused_naming_both(self, file):
        with pytest.raises(FileCheckViolation) as err:
            FileCheck(_test('tests/test_x.py::t'), file)
        assert file in str(err.value)
        assert 'tests/test_x.py::t' in str(err.value)

    def test_it_is_frozen_and_hashable(self):
        check = FileCheck(_test('tests/test_x.py::t'), 'pkg/tests/test_x.py')

        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(check, _FILE_FIELD, 'other')
        assert {check, FileCheck(_test('tests/test_x.py::t'), 'pkg/tests/test_x.py')} == {check}


class TestFileChecksOf:
    def test_a_module_relative_id_with_one_red_module_maps_under_it(self):
        assert file_checks_of([_test('tests/test_x.py::t')], frozenset({'pkg'})) == (
            FileCheck(_test('tests/test_x.py::t'), 'pkg/tests/test_x.py'),
        )

    def test_a_root_qualified_id_maps_to_its_deepest_red_module_and_strips_the_prefix(self):
        mapped = file_checks_of([_test('pkg/sub/tests/test_x.py::t')], frozenset({'pkg', 'pkg/sub', 'lib'}))

        assert mapped == (FileCheck(_test('tests/test_x.py::t'), 'pkg/sub/tests/test_x.py'),)
        assert mapped is not None
        assert mapped[0].module == 'pkg/sub'

    def test_a_module_relative_id_with_two_red_modules_is_unmappable(self):
        assert file_checks_of([_test('tests/test_x.py::t')], frozenset({'pkg', 'lib'})) is None

    def test_a_module_relative_id_with_no_red_module_is_unmappable(self):
        assert file_checks_of([_test('tests/test_x.py::t')], frozenset()) is None

    def test_one_unmappable_check_makes_the_whole_red_unmappable(self):
        checks = [_test('pkg/tests/test_a.py::t'), _test('tests/test_b.py::t')]

        assert file_checks_of(checks, frozenset({'pkg', 'lib'})) is None

    def test_a_lint_check_is_unmappable(self):
        assert file_checks_of([Check(CheckKind.LINT, 'pkg', None)], frozenset({'pkg'})) is None


class TestRedTestModules:
    def test_only_modules_whose_test_leg_ran_red(self):
        units = [
            _unit('pkg', 'test', UnitOutcome.RAN_RED),
            _unit('lib', 'test', UnitOutcome.RAN_GREEN),
            _unit('tools', 'lint', UnitOutcome.RAN_RED),
            _unit('more', 'test', UnitOutcome.CACHE_HIT),
            VerifyUnit(unit='test:pkg/tests/test_x.py::t', tier=UnitTier.TEST, key=None, outcome=UnitOutcome.RAN_RED),
        ]

        assert red_test_modules(units) == frozenset({'pkg'})

    def test_no_units_give_no_modules(self):
        assert red_test_modules(()) == frozenset()


# ---------------------------------------------------------------------------
# The control run on a real repo (orchestrator/tests/_culprit_scan_repo.py)
# ---------------------------------------------------------------------------

_PROBE_PATH = 'tests/test_probe.py'


def _probe(name: str, module: str = 'pkg') -> FileCheck:
    return FileCheck(_test(f'{_PROBE_PATH}::test_{name}'), f'{module}/{_PROBE_PATH}')


def _control(repo, sha: str, checks, *, budget_secs: float = 240.0, lib: bool = False):
    config = make_config(repo.path)
    git_ops = GitOps(config.git, repo.path)
    run = asyncio.run(run_control(git_ops, config, module_configs(lib=lib), sha, checks, budget_secs=budget_secs))
    return run, git_ops


@pytest.mark.large
@pytest.mark.xdist_group('culprit_scan_real_pytest')
@pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
class TestRunControl:
    def test_a_check_main_fails_fails_twice_and_a_passing_one_does_not(self, tmp_path):
        repo = init_scan_repo(tmp_path / 'repo')
        sha = repo.commit_root({'bad_t.txt': 'breaks test_t\n'})
        t, ok = _probe('t'), _probe('ok')

        run, git_ops = _control(repo, sha, [t, ok])

        assert run.problem is None
        assert run.tree == 'root'
        assert failed_twice(run, [t, ok]) == {t}
        assert scan_worktrees(git_ops) == ()

    def test_a_flaky_check_reads_fail_then_pass_and_did_not_fail_twice(self, tmp_path):
        repo = init_scan_repo(tmp_path / 'repo')
        flaky = _probe('flaky')

        run, git_ops = _control(repo, repo.git('rev-parse', 'HEAD'), [flaky])

        assert run.statuses[flaky.run_check] is CheckStatus.FAIL
        assert run.confirm[flaky.run_check] is CheckStatus.PASS
        assert failed_twice(run, [flaky]) == frozenset()
        assert scan_worktrees(git_ops) == ()

    @pytest.mark.timing(reason='tree budget expiry is the behaviour under test')
    def test_a_hanging_check_is_over_budget_without_raising(self, tmp_path):
        repo = init_scan_repo(tmp_path / 'repo')

        run, git_ops = _control(repo, repo.git('rev-parse', 'HEAD'), [_probe('hang')], budget_secs=8.0)

        assert run.problem is TreeProblem.OVER_BUDGET
        assert scan_worktrees(git_ops) == ()

    def test_an_unknown_sha_cannot_be_provisioned_without_raising(self, tmp_path):
        repo = init_scan_repo(tmp_path / 'repo')

        run, git_ops = _control(repo, 'f' * 40, [_probe('t')])

        assert run.problem is TreeProblem.PROVISION_FAILED
        assert scan_worktrees(git_ops) == ()

    def test_a_file_the_commit_lacks_reads_absent(self, tmp_path):
        repo = init_scan_repo(tmp_path / 'repo')
        gone = FileCheck(_test('tests/test_not_here.py::test_x'), 'pkg/tests/test_not_here.py')

        run, git_ops = _control(repo, repo.git('rev-parse', 'HEAD'), [gone])

        assert dict(run.statuses) == {gone.run_check: CheckStatus.ABSENT}
        assert scan_worktrees(git_ops) == ()

    def test_one_relative_id_in_two_modules_runs_in_each_own_module(self, tmp_path):
        repo = init_scan_repo(tmp_path / 'repo', lib=True)
        sha = repo.commit_root({
            f'lib/{_PROBE_PATH}': "def test_t():\n    raise AssertionError('only lib breaks')\n",
        })
        in_pkg, in_lib = _probe('t', 'pkg'), _probe('t', 'lib')

        run, git_ops = _control(repo, sha, [in_pkg, in_lib], lib=True)

        assert run.statuses[in_pkg.run_check] is CheckStatus.PASS
        assert run.statuses[in_lib.run_check] is CheckStatus.FAIL
        assert failed_twice(run, [in_pkg, in_lib]) == {in_lib}
        assert scan_worktrees(git_ops) == ()


_ROW_KEYS = {
    'mode', 'detached', 'sha', 'request_id', 'checks', 'checks_overflow', 'secs', 'budget_secs', 'over_budget',
    'problem', 'failed_twice', 'armed',
}


def _tree_run(statuses, confirm, *, problem=None, secs=3.5) -> TreeRun:
    return TreeRun(tree='root', statuses=statuses, confirm=confirm, failure=None, secs=secs, problem=problem)


class TestControlRunData:
    def test_the_row_has_exactly_the_fixed_keys(self):
        t, ok = _probe('t'), _probe('ok')
        run = _tree_run(
            {t.run_check: CheckStatus.FAIL, ok.run_check: CheckStatus.PASS}, {t.run_check: CheckStatus.FAIL},
        )

        data = control_run_data(
            run, [t, ok], mode='log', detached=True, sha='abc', request_id='r1', budget_secs=600.0, armed=0,
        )

        assert set(data) == _ROW_KEYS
        assert data['mode'] == 'log'
        assert data['detached'] is True
        assert (data['sha'], data['request_id']) == ('abc', 'r1')
        assert (data['secs'], data['budget_secs']) == (3.5, 600.0)
        assert (data['over_budget'], data['problem']) == (False, None)
        assert (data['failed_twice'], data['armed'], data['checks_overflow']) == (1, 0, 0)
        assert data['checks'] == [
            {'file': 'pkg/tests/test_probe.py', 'test_id': 'tests/test_probe.py::test_ok', 'module': 'pkg',
             'status': 'PASS', 'confirm': None},
            {'file': 'pkg/tests/test_probe.py', 'test_id': 'tests/test_probe.py::test_t', 'module': 'pkg',
             'status': 'FAIL', 'confirm': 'FAIL'},
        ]
        for entry in data['checks']:
            assert set(entry) == {'file', 'test_id', 'module', 'status', 'confirm'}

    def test_more_than_twenty_checks_are_capped_with_the_overflow_counted(self):
        checks = [FileCheck(_test(f'tests/test_{n:02d}.py::t'), f'pkg/tests/test_{n:02d}.py') for n in range(25)]
        run = _tree_run({check.run_check: CheckStatus.PASS for check in checks}, {})

        data = control_run_data(
            run, checks, mode='log', detached=True, sha='abc', request_id=None, budget_secs=600.0, armed=0,
        )

        assert len(data['checks']) == 20
        assert data['checks_overflow'] == 5
        assert data['request_id'] is None

    def test_a_run_with_a_problem_and_no_statuses_reads_error_per_check(self):
        t = _probe('t')
        run = _tree_run({}, {}, problem=TreeProblem.OVER_BUDGET)

        data = control_run_data(
            run, [t], mode='on', detached=True, sha='abc', request_id='r1', budget_secs=8.0, armed=0,
        )

        assert data['checks'] == [
            {'file': t.file, 'test_id': t.test_id, 'module': 'pkg', 'status': 'ERROR', 'confirm': None},
        ]
        assert data['problem'] == 'over_budget'
        assert data['over_budget'] is True
        assert data['failed_twice'] == 0
