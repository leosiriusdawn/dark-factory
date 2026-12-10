"""junit_executions: one leg's parsed junit results as verify outcome store executions.

Every case builds a real file tree under tmp_path as the worktree, because
the node id is resolved against the files that exist there.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest

from orchestrator.junit_executions import MESSAGE_MAX_CHARS, leg_executions
from orchestrator.verify_outcome_store import NodeExecution, Outcome


@dataclass(frozen=True)
class _Case:
    status: str
    detail: str = ''
    seconds: float = 0.0


def _tree(root: Path, *files: str) -> Path:
    for relpath in files:
        path = root / relpath
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('')
    return root


def _only(results: dict[str, _Case], worktree: Path, module_prefix: str | None) -> NodeExecution:
    (execution,) = leg_executions(results, worktree=worktree, module_prefix=module_prefix)
    return execution


def _node_ids(results: dict[str, _Case], worktree: Path, module_prefix: str | None) -> list[str]:
    return [e.node_id for e in leg_executions(results, worktree=worktree, module_prefix=module_prefix)]


class TestNodeIds:
    def test_a_package_rootdir_leg_resolves_under_the_package(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'orchestrator/tests/test_x.py')
        execution = _only({'tests.test_x.TestA::test_b[p-1]': _Case('pass')}, worktree, 'orchestrator')

        assert execution.node_id == 'orchestrator/tests/test_x.py::TestA::test_b[p-1]'
        assert execution.file == 'orchestrator/tests/test_x.py'
        assert execution.function == 'orchestrator/tests/test_x.py::TestA::test_b'

    def test_a_repo_rootdir_leg_resolves_under_the_worktree(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'tests/scripts/test_y.py', 'scripts/tests/test_z.py')
        results = {
            'tests.scripts.test_y::test_c': _Case('pass'),
            'scripts.tests.test_z::test_d': _Case('pass'),
        }
        assert _node_ids(results, worktree, 'scripts') == [
            'tests/scripts/test_y.py::test_c',
            'scripts/tests/test_z.py::test_d',
        ]

    def test_the_two_duplicate_legs_key_a_test_alike(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'tests/scripts/test_y.py', 'scripts/tests/test_z.py')
        results = {'tests.scripts.test_y::test_c': _Case('pass')}
        assert _node_ids(results, worktree, 'scripts') == _node_ids(results, worktree, 'tests/scripts')

    def test_a_global_leg_resolves_under_the_worktree(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'pkg/tests/test_x.py')
        assert _node_ids({'pkg.tests.test_x::test_plain': _Case('pass')}, worktree, None) == [
            'pkg/tests/test_x.py::test_plain'
        ]

    def test_a_nested_class_keeps_both_classes(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'orchestrator/tests/test_x.py')
        results = {'tests.test_x.TestA.TestInner::test_e': _Case('pass')}
        assert _node_ids(results, worktree, 'orchestrator') == [
            'orchestrator/tests/test_x.py::TestA::TestInner::test_e'
        ]

    def test_a_collection_error_names_the_module_file(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'orchestrator/tests/test_broken.py')
        execution = _only(
            {'tests.test_broken': _Case('error', 'collection failure')}, worktree, 'orchestrator'
        )
        assert execution.node_id == execution.file == 'orchestrator/tests/test_broken.py'

    def test_an_unresolvable_classname_splits_at_the_last_test_module_segment(
        self, tmp_path: Path
    ) -> None:
        worktree = _tree(tmp_path, 'orchestrator/tests/test_other.py')
        results = {'tests.test_gone.TestA::test_f': _Case('pass')}
        assert _node_ids(results, worktree, 'orchestrator') == [
            'orchestrator/tests/test_gone.py::TestA::test_f'
        ]

    def test_the_fallback_also_knows_the_suffix_spelling(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'orchestrator/tests/test_other.py')
        results = {'tests.gone_test.TestA::test_f': _Case('pass')}
        assert _node_ids(results, worktree, 'orchestrator') == [
            'orchestrator/tests/gone_test.py::TestA::test_f'
        ]

    def test_the_fallback_roots_at_the_worktree_without_a_module_dir(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'elsewhere/test_other.py')
        results = {'tests.test_gone::test_f': _Case('pass')}
        assert _node_ids(results, worktree, 'absent') == ['tests/test_gone.py::test_f']

    def test_with_no_test_module_segment_the_whole_classname_is_the_module(
        self, tmp_path: Path
    ) -> None:
        worktree = _tree(tmp_path, 'orchestrator/tests/test_other.py')
        results = {'checks.smoke::case_a': _Case('pass')}
        assert _node_ids(results, worktree, 'orchestrator') == ['orchestrator/checks/smoke.py::case_a']


class TestOutcomes:
    @pytest.mark.parametrize(
        ('status', 'outcome'),
        [('pass', Outcome.PASS), ('fail', Outcome.FAIL), ('error', Outcome.ERROR), ('skipped', Outcome.SKIP)],
    )
    def test_each_status_maps_to_its_outcome_with_its_seconds(
        self, tmp_path: Path, status: str, outcome: Outcome
    ) -> None:
        worktree = _tree(tmp_path, 'pkg/tests/test_x.py')
        execution = _only({'tests.test_x::test_a': _Case(status, seconds=1.25)}, worktree, 'pkg')
        assert (execution.outcome, execution.seconds) == (outcome, 1.25)

    @pytest.mark.parametrize('status', ['pass', 'skipped'])
    def test_a_pass_or_skip_carries_no_failure_summary(self, tmp_path: Path, status: str) -> None:
        worktree = _tree(tmp_path, 'pkg/tests/test_x.py')
        execution = _only({'tests.test_x::test_a': _Case(status, 'xfail reason')}, worktree, 'pkg')
        assert (execution.exc_type, execution.message) == (None, None)


class TestFailureSummary:
    @pytest.mark.parametrize(
        ('status', 'detail', 'exc_type', 'message'),
        [
            ('fail', 'assert 1 == 2\ndef test_a():\n>       assert 1 == 2\nE       assert 1 == 2',
             'AssertionError', 'assert 1 == 2'),
            ('fail', 'ValueError: boom', 'ValueError', 'ValueError: boom'),
            ('fail', 'mod.sub.CustomError: x', 'mod.sub.CustomError', 'mod.sub.CustomError: x'),
            ('fail', 'KeyboardInterrupt', 'KeyboardInterrupt', 'KeyboardInterrupt'),
            ('error', 'failed on setup with "RuntimeError: setup boom"',
             'RuntimeError', 'RuntimeError: setup boom'),
            ('error', 'failed on teardown with "OSError: t"', 'OSError', 'OSError: t'),
            ('error', 'failed on setup with "RuntimeError: two\nlines"', 'RuntimeError', 'RuntimeError: two'),
            ('error', 'collection failure\ntraceback head\nE   ImportError: cannot import name x',
             'ImportError', 'collection failure'),
            ('fail', 'something went wrong\nno exception line here', None, 'something went wrong'),
            ('fail', '', None, None),
        ],
    )
    def test_the_first_line_names_the_exception(
        self, tmp_path: Path, status: str, detail: str, exc_type: str | None, message: str | None
    ) -> None:
        worktree = _tree(tmp_path, 'pkg/tests/test_x.py')
        execution = _only({'tests.test_x::test_a': _Case(status, detail)}, worktree, 'pkg')
        assert (execution.exc_type, execution.message) == (exc_type, message)

    def test_the_message_is_capped(self, tmp_path: Path) -> None:
        worktree = _tree(tmp_path, 'pkg/tests/test_x.py')
        line = 'ValueError: ' + 'x' * (MESSAGE_MAX_CHARS * 2)
        execution = _only({'tests.test_x::test_a': _Case('fail', line)}, worktree, 'pkg')
        assert execution.message == line[:MESSAGE_MAX_CHARS]
        assert execution.exc_type == 'ValueError'
