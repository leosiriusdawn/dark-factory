"""Which new failures are re-run alone on main, and when main owns them
(orchestrator/src/orchestrator/new_failures_on_main.py, task 4585)."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from pathlib import Path

import pytest

from orchestrator.new_failures_on_main import (
    MAX_SUSPECTS,
    RUNS_ON_MAIN,
    Suspect,
    all_fail_alone,
    printed_new_failures,
    suspects_on_main,
)
from orchestrator.verify_cache.audit_nodes import PytestNode

A = Suspect('pkg', 'pkg/tests/test_x.py::test_a')
B = Suspect('pkg', 'pkg/tests/test_x.py::test_b')


class TestPrintedNewFailures:
    """A new junit id becomes the node id the test output printed for it, exactly as printed."""

    @pytest.mark.parametrize('printed', ['tests/test_x.py::test_a', 'pkg/tests/test_x.py::test_a'])
    @pytest.mark.parametrize('junit_id', ['tests.test_x::test_a', 'pkg.tests.test_x::test_a'])
    def test_either_rootdir_spelling_names_the_printed_id(self, printed: str, junit_id: str) -> None:
        assert printed_new_failures({junit_id}, {'pkg': [junit_id]}, [printed]) == (PytestNode('pkg', printed),)

    @pytest.mark.parametrize(
        ('printed', 'junit_id'),
        [
            pytest.param('tests/test_x.py::TestC::test_m', 'tests.test_x.TestC::test_m', id='class method'),
            pytest.param('tests/test_x.py::test_p[a/b]', 'tests.test_x::test_p[a/b]', id='slash in parameters'),
        ],
    )
    def test_a_qualified_id_maps(self, printed: str, junit_id: str) -> None:
        assert printed_new_failures({junit_id}, {'pkg': [junit_id]}, [printed]) == (PytestNode('pkg', printed),)

    def test_one_relative_id_red_in_two_modules_is_one_failure_in_each(self) -> None:
        junit_id, printed = 'tests.test_x::test_a', 'tests/test_x.py::test_a'

        failures = printed_new_failures({junit_id}, {'pkg': [junit_id], 'lib': [junit_id]}, [printed])

        assert failures == (PytestNode('lib', printed), PytestNode('pkg', printed))

    def test_an_id_main_already_failed_is_not_a_new_failure(self) -> None:
        failures = printed_new_failures(
            {'tests.test_x::test_a'},
            {'pkg': ['tests.test_x::test_a', 'tests.test_x::test_b']},
            ['tests/test_x.py::test_a', 'tests/test_x.py::test_b'],
        )

        assert failures == (PytestNode('pkg', 'tests/test_x.py::test_a'),)

    def test_one_new_id_without_a_printed_node_id_leaves_none(self) -> None:
        new_ids = ['tests.test_x::test_a', 'tests.test_x::test_b']

        assert printed_new_failures(new_ids, {'pkg': new_ids}, ['tests/test_x.py::test_a']) == ()

    @pytest.mark.parametrize(('count', 'kept'), [(MAX_SUSPECTS, MAX_SUSPECTS), (MAX_SUSPECTS + 1, 0)])
    def test_more_than_the_cap_leaves_none(self, count: int, kept: int) -> None:
        new_ids = [f'tests.test_x::test_{n}' for n in range(count)]
        printed = [f'tests/test_x.py::test_{n}' for n in range(count)]

        assert len(printed_new_failures(new_ids, {'pkg': new_ids}, printed)) == kept


@pytest.fixture
def main_tree(tmp_path: Path) -> Path:
    """Main's tree: ``pkg`` holds its own tests, and ``scripts`` runs tests outside its own directory."""
    for file in ('pkg/tests/test_x.py', 'scripts/tool.py', 'tests/scripts/test_x.py'):
        path = tmp_path / file
        path.parent.mkdir(parents=True)
        path.touch()
    return tmp_path


class TestSuspectsOnMain:
    """A printed id does not say what it is relative to; which file main holds does."""

    @pytest.mark.parametrize(
        ('printed', 'suspect'),
        [
            pytest.param(PytestNode('pkg', 'tests/test_x.py::test_a'), A, id='relative to its module'),
            pytest.param(PytestNode('pkg', 'pkg/tests/test_x.py::test_a'), A, id='relative to the repo'),
            pytest.param(
                PytestNode('scripts', 'tests/scripts/test_x.py::test_a'),
                Suspect('scripts', 'tests/scripts/test_x.py::test_a'),
                id='outside its module',
            ),
        ],
    )
    def test_a_printed_id_is_found_where_main_holds_its_file(
        self, main_tree: Path, printed: PytestNode, suspect: Suspect,
    ) -> None:
        assert suspects_on_main(main_tree, [printed]) == (suspect,)

    def test_one_file_main_does_not_hold_leaves_no_suspects(self, main_tree: Path) -> None:
        printed = [PytestNode('pkg', 'tests/test_x.py::test_a'), PytestNode('pkg', 'tests/test_new.py::test_a')]

        assert suspects_on_main(main_tree, printed) == ()


def _asked(suspects: Sequence[Suspect], failed: Sequence[bool]) -> tuple[bool, list[Suspect]]:
    """The answer when main's runs come out as *failed*, in order, and the suspects each run was asked about."""
    calls: list[Suspect] = []

    async def fails_alone(suspect: Suspect) -> bool:
        calls.append(suspect)
        return failed[len(calls) - 1]

    return asyncio.run(all_fail_alone(suspects, fails_alone)), calls


class TestAllFailAlone:
    """Main owns the new failures only when each one fails every time it runs by itself."""

    def test_every_suspect_failing_every_run_is_mains(self) -> None:
        answer, calls = _asked([A, B], [True] * (2 * RUNS_ON_MAIN))

        assert answer is True
        assert calls == [A] * RUNS_ON_MAIN + [B] * RUNS_ON_MAIN

    @pytest.mark.parametrize(
        ('failed', 'calls_made'),
        [
            pytest.param([False], [A], id='the first run passes'),
            pytest.param([True, False], [A, A], id='only the second run passes'),
            pytest.param([True, True, False], [A, A, B], id='a later suspect passes'),
        ],
    )
    def test_the_first_run_that_does_not_fail_settles_it(self, failed: list[bool], calls_made: list[Suspect]) -> None:
        assert _asked([A, B], failed) == (False, calls_made)

    def test_no_suspects_is_not_an_exoneration(self) -> None:
        assert _asked([], []) == (False, [])
