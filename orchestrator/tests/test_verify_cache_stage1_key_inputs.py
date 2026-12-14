"""The stage-1 figures' inputs: the sample of test files, an observation turned into the key's inputs, and
which of those inputs differ between two observations (task 13330, PRD A7 leaf R2)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path, PurePosixPath

import pytest
from _stage1_report_fixtures import (
    child_access,
    fixture_phase,
    header,
    observed_load,
    observed_test,
    path_access,
    write_observations,
)
from df_access_classes import PathAccess, PathAccessKind, Row
from df_observation_file import (
    FORMAT,
    ChildAccess,
    ChildObservation,
    ChildRoute,
    ChildTrace,
    FixtureWork,
    FunctionId,
    Header,
    ModuleOwner,
    PackageOwner,
    Phase,
    Record,
    read_observation_dir,
)
from df_pytest_child_env import workspace_child_env

from orchestrator.verify_cache.observation_store import PassRun, TestRef, observation_dir
from orchestrator.verify_cache.report_key import Access, AccessKind, KeyObservation, ObservedCode
from orchestrator.verify_cache.stage1.key_inputs import (
    NotKeyable,
    SampledTest,
    differing_fields,
    key_observations,
    sample_files,
)
from orchestrator.verify_cache.stage1.passes import ModuleObservations

TREE = PurePosixPath('/work/repo')
MODULE = 'alpha'
FILE_A = 'tests/test_a.py'
FILE_B = 'tests/test_b.py'
TEST_ONE = f'{FILE_A}::test_one'
TEST_TWO = f'{FILE_A}::test_two'
TEST_B = f'{FILE_B}::test_b'
KNOWN = frozenset({f'{MODULE}/{FILE_A}', f'{MODULE}/{FILE_B}', 'alpha/app/core.py'})


def _fn(path: str, qualname: str) -> FunctionId:
    return FunctionId(path, qualname, 1)


def _in_tree(rel: str) -> str:
    return str(TREE / rel) if rel else str(TREE)


class TestSampleFiles:
    FILES = {'alpha': [f'tests/test_{i}.py' for i in range(20)], 'beta': ['tests/test_x.py', 'tests/test_y.py']}

    def test_each_module_keeps_at_most_per_module_files_and_a_small_module_keeps_all(self) -> None:
        sample = sample_files(self.FILES, 8)
        assert len(sample['alpha']) == 8
        assert sample['alpha'] <= set(self.FILES['alpha'])
        assert sample['beta'] == {'tests/test_x.py', 'tests/test_y.py'}

    def test_the_choice_does_not_depend_on_input_order(self) -> None:
        reordered = {module: list(reversed(files)) for module, files in reversed(list(self.FILES.items()))}
        assert sample_files(reordered, 8) == sample_files(self.FILES, 8)

    @pytest.mark.medium
    def test_another_process_chooses_the_same_files(self) -> None:
        script = (
            'from orchestrator.verify_cache.stage1.key_inputs import sample_files\n'
            f'print(sorted(sample_files({self.FILES!r}, 8)["alpha"]))\n'
        )
        other = subprocess.run(
            [sys.executable, '-c', script], capture_output=True, text=True, check=True,
            env=workspace_child_env(),
        )
        assert other.stdout.strip() == str(sorted(sample_files(self.FILES, 8)['alpha']))

    def test_adding_a_file_moves_at_most_one_file_out(self) -> None:
        before = sample_files(self.FILES, 8)['alpha']
        for extra in range(20, 40):
            grown = {**self.FILES, 'alpha': [*self.FILES['alpha'], f'tests/test_{extra}.py']}
            assert len(before - sample_files(grown, 8)['alpha']) <= 1


def _module(tmp_path: Path, *per_worker: tuple[Header, list[Record]]) -> ModuleObservations:
    run_dir = tmp_path / 'pass'
    for worker_header, records in per_worker:
        write_observations(run_dir, MODULE, records, worker_header=worker_header)
    return ModuleObservations.of(MODULE, read_observation_dir(observation_dir(run_dir, PassRun.FIRST, MODULE)))


def _one(sampled: tuple[SampledTest, ...], nodeid: str) -> SampledTest:
    return next(test for test in sampled if test.ref == TestRef(MODULE, nodeid))


def _observation(sampled: tuple[SampledTest, ...], nodeid: str) -> KeyObservation:
    found = _one(sampled, nodeid).observation
    assert isinstance(found, KeyObservation), found
    return found


_SITE = _fn('alpha/app/core.py', 'f')
_WIDER = FixtureWork('tests', 'db', 'module', Phase.SETUP)


class TestKeyObservations:
    def test_one_sampled_test_per_test_of_a_sampled_file_with_its_seconds(self, tmp_path: Path) -> None:
        module = _module(tmp_path, (header(), [
            observed_test(TEST_ONE, seconds=1.5), observed_test(TEST_TWO, seconds=2.0), observed_test(TEST_B),
        ]))

        sampled = key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, KNOWN)

        assert sorted((test.ref.test, test.seconds) for test in sampled) == [(TEST_ONE, 1.5), (TEST_TWO, 2.0)]
        assert all(_observation(sampled, nodeid).test_file == f'{MODULE}/{FILE_A}' for nodeid in (TEST_ONE, TEST_TWO))

    def test_a_module_outside_the_sample_gives_nothing(self, tmp_path: Path) -> None:
        module = _module(tmp_path, (header(), [observed_test(TEST_ONE)]))
        assert key_observations(module, {'beta': frozenset({FILE_A})}, TREE, KNOWN) == ()

    def test_a_test_file_no_candidate_names_is_not_keyable_and_says_so(self, tmp_path: Path) -> None:
        module = _module(tmp_path, (header(), [observed_test(TEST_ONE)]))

        sampled = key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, frozenset())

        found = _one(sampled, TEST_ONE).observation
        assert isinstance(found, NotKeyable)
        assert f'{MODULE}/{FILE_A}' in found.reason and FILE_A in found.reason

    def test_a_test_file_rooted_at_the_tree_is_found_when_the_module_rooted_one_is_not(self, tmp_path: Path) -> None:
        module = _module(tmp_path, (header(), [observed_test(TEST_ONE)]))

        sampled = key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, frozenset({FILE_A}))

        assert _observation(sampled, TEST_ONE).test_file == FILE_A

    def test_executed_is_the_tests_functions_and_its_wider_fixtures(self, tmp_path: Path) -> None:
        test = observed_test(
            TEST_ONE,
            functions=[_fn('alpha/tests/test_a.py', 'test_one')],
            fixtures={_WIDER: fixture_phase(functions=[_fn('alpha/tests/conftest.py', 'db')])},
        )
        module = _module(tmp_path, (header(), [test]))

        found = _observation(key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, KNOWN), TEST_ONE)

        assert found.executed == {
            ObservedCode('alpha/tests/test_a.py', 'test_one'), ObservedCode('alpha/tests/conftest.py', 'db'),
        }

    def test_loads_are_read_per_worker_for_started_and_loaded_and_across_workers_for_ran_at_load(
        self, tmp_path: Path,
    ) -> None:
        gw0 = Header(FORMAT, 'gw0', frozenset({'alpha/app/__init__.py'}), None, None)
        gw1 = Header(FORMAT, 'gw1', frozenset({'alpha/app/other.py'}), None, None)
        module = _module(
            tmp_path,
            (gw0, [
                observed_test(TEST_ONE),
                observed_load(ModuleOwner('alpha/app/core.py', None), TEST_ONE, worker='gw0',
                              functions=[_fn('alpha/app/core.py', 'setup')]),
                observed_load(ModuleOwner('alpha/app/lazy.py', None), TEST_TWO, worker='gw0'),
                observed_load(PackageOwner('requests'), TEST_ONE, worker='gw0'),
            ]),
            (gw1, [
                observed_test(TEST_TWO),
                observed_load(ModuleOwner('alpha/app/core.py', None), worker='gw1',
                              functions=[_fn('alpha/app/core.py', 'setup_two')]),
            ]),
        )

        sampled = key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, KNOWN)
        one, two = _observation(sampled, TEST_ONE), _observation(sampled, TEST_TWO)

        assert one.loads_started == {'alpha/app/core.py'}
        assert two.loads_started == frozenset()
        assert one.worker_loaded == {'alpha/app/__init__.py', 'alpha/app/core.py', 'alpha/app/lazy.py'}
        assert two.worker_loaded == {'alpha/app/other.py', 'alpha/app/core.py'}
        expected_load = {ObservedCode('alpha/app/core.py', 'setup'), ObservedCode('alpha/app/core.py', 'setup_two')}
        assert one.ran_at_load == two.ran_at_load == expected_load

    def test_only_keyable_accesses_are_kept_made_relative_to_the_tree(self, tmp_path: Path) -> None:
        listing = path_access(_in_tree('alpha/data'), Row.TRACKED_DIRECTORY_LISTING, _SITE)
        child = ChildObservation(
            ChildRoute.SUBPROCESS, _SITE, ('cat',), ChildTrace.FINAL, None,
            (_child_read(_in_tree('alpha/child.txt'), Row.TRACKED_FILE),
             _child_read('/tmp/x', Row.SCRATCH)),
            (),
        )
        test = observed_test(
            TEST_ONE,
            accesses=[
                path_access(_in_tree('alpha/data/config.json'), Row.TRACKED_FILE, _SITE),
                listing,
                path_access(_in_tree(''), Row.TRACKED_DIRECTORY, _SITE),
                path_access(_in_tree('vendor/lib/x'), Row.SUBMODULE, _SITE),
                path_access(_in_tree('alpha/missing.json'), Row.ABSENT_IN_CHECKOUT, _SITE, found=False),
                path_access(_in_tree('alpha/untracked.txt'), Row.UNTRACKED_STATE, _SITE),
                path_access(_in_tree('.pytest_cache/x'), Row.TOOL_CACHE, _SITE),
                path_access('/tmp/scratch', Row.SCRATCH, _SITE),
                path_access(_in_tree('alpha/unclassified.txt'), None, _SITE),
            ],
            fixtures={_WIDER: fixture_phase(accesses=[path_access(_in_tree('alpha/fx.json'), Row.TRACKED_FILE, _SITE)])},
            children=[child],
        )
        module = _module(tmp_path, (header(), [test]))

        found = _observation(key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, KNOWN), TEST_ONE)

        assert found.accesses == {
            Access(AccessKind.READ, 'alpha/data/config.json'),
            Access(AccessKind.LISTING, 'alpha/data'),
            Access(AccessKind.READ, ''),
            Access(AccessKind.READ, 'vendor/lib/x'),
            Access(AccessKind.READ, 'alpha/missing.json'),
            Access(AccessKind.READ, 'alpha/fx.json'),
            Access(AccessKind.READ, 'alpha/child.txt'),
        }


    def test_a_load_triggered_in_the_test_adds_its_keyable_accesses(self, tmp_path: Path) -> None:
        load = observed_load(
            ModuleOwner('alpha/app/core.py', None), TEST_ONE,
            accesses=[path_access(_in_tree('alpha/app/table.csv'), Row.TRACKED_FILE, ModuleOwner('alpha/app/core.py', None))],
        )
        collected = observed_load(
            ModuleOwner('alpha/app/other.py', None),
            accesses=[path_access(_in_tree('alpha/app/other.csv'), Row.TRACKED_FILE, ModuleOwner('alpha/app/other.py', None))],
        )
        module = _module(tmp_path, (header(), [observed_test(TEST_ONE), load, collected]))

        found = _observation(key_observations(module, {MODULE: frozenset({FILE_A})}, TREE, KNOWN), TEST_ONE)

        assert found.accesses == {Access(AccessKind.READ, 'alpha/app/table.csv')}

def _child_read(path: str, row: Row) -> ChildAccess:
    return child_access(PathAccess(PurePosixPath(path), PathAccessKind.READ, True), row)


class TestDifferingFields:
    BASE = KeyObservation(test_file='t/test_x.py', loads_started=frozenset({'a.py'}))

    def test_identical_observations_differ_in_nothing(self) -> None:
        assert differing_fields(self.BASE, KeyObservation(test_file='t/test_x.py', loads_started=frozenset({'a.py'}))) == ()

    def test_differing_fields_are_named_in_the_key_inputs_order(self) -> None:
        other = KeyObservation(
            test_file='t/test_x.py',
            worker_loaded=frozenset({'b.py'}),
            executed=frozenset({ObservedCode('a.py', 'f')}),
            accesses=frozenset({Access(AccessKind.READ, 'd')}),
        )
        assert differing_fields(self.BASE, other) == ('executed', 'loads_started', 'accesses', 'worker_loaded')

    @pytest.mark.parametrize('name', ['test_file', 'ran_at_load'])
    def test_each_field_is_compared(self, name: str) -> None:
        values = {'test_file': 't/test_y.py', 'ran_at_load': frozenset({ObservedCode('a.py', 'g')})}
        other = KeyObservation(**{'test_file': 't/test_x.py', 'loads_started': frozenset({'a.py'}), name: values[name]})
        assert differing_fields(self.BASE, other) == (name,)
