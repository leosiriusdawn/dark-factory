"""The stage-1 report's reading of the observation store, and how observed work is charged to tests."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from _stage1_report_fixtures import (
    STARTED,
    Flags,
    PassSpec,
    audit_pass,
    fixture_phase,
    header,
    observed_load,
    observed_pass,
    observed_test,
    path_access,
    write_observations,
)
from df_access_classes import PathAccess, Row
from df_observation_file import (
    FixtureObservation,
    FixtureWork,
    FunctionId,
    ModuleOwner,
    PackageOwner,
    Phase,
    Record,
)

from orchestrator.verify_cache.observation_store import (
    ObservationStore,
    PassRun,
    StoreMissing,
    TestRef,
    observation_dir,
)
from orchestrator.verify_cache.stage1.passes import (
    ChargedWork,
    ModuleObservations,
    NoProducer,
    ReadFailure,
    ReadPasses,
    read_store,
)

HELPER = FunctionId('alpha/src/alpha/helper.py', 'read_it', 3)
TEST_A = FunctionId('alpha/tests/test_a.py', 'test_one', 1)
TEST_B = FunctionId('alpha/tests/test_b.py', 'test_two', 1)
NO_FLAGS = Flags()
HOME_READ = path_access('/home/u/.config/x', Row.UNLISTED_OUTSIDE_PATH, HELPER)


@pytest.fixture
def store(tmp_path: Path) -> ObservationStore:
    return ObservationStore(tmp_path / 'store')


def _read(store: ObservationStore) -> ReadPasses:
    read = read_store(store)
    assert isinstance(read, ReadPasses), read
    return read


def _one_test_pass(
    *,
    started_at: datetime = STARTED,
    incomplete: frozenset[str] = frozenset(),
    observations: Mapping[str, Sequence[Record]] | None = None,
    silent: frozenset[str] = frozenset(),
    flags: Flags = NO_FLAGS,
) -> PassSpec:
    if observations is None:
        observations = {'alpha': (observed_test('tests/test_a.py::test_one'),), 'beta': ()}
    return PassSpec(started_at=started_at, observations=observations, incomplete=incomplete, silent=silent, flags=flags)


def _alpha_file(run_dir: Path) -> Path:
    [path] = observation_dir(run_dir, PassRun.FIRST, 'alpha').iterdir()
    return path


class TestNoProducer:
    def test_a_store_whose_root_does_not_exist_has_no_producer(self, store: ObservationStore) -> None:
        assert read_store(store) == NoProducer()

    def test_a_store_holding_only_an_audit_pass_has_no_producer(self, store: ObservationStore) -> None:
        audit_pass(store)
        store.new_run_directory(STARTED)
        assert read_store(store) == NoProducer()


class TestReadFailure:
    def test_a_missing_store_is_a_read_failure_carrying_its_reason(self) -> None:
        failure = read_store(StoreMissing('no main checkout for /lane'))
        assert isinstance(failure, ReadFailure)
        assert any('no main checkout for /lane' in reason for reason in failure.reasons)

    def test_a_malformed_pass_record_names_its_file(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        (run_dir / 'pass.json').write_text('{"format": 2}')
        failure = read_store(store)
        assert isinstance(failure, ReadFailure)
        assert any(str(run_dir / 'pass.json') in reason for reason in failure.reasons)

    def test_an_observation_file_of_another_format_names_its_file(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        lines = path.read_text().splitlines(keepends=True)
        path.write_text(lines[0].replace('"format": 2', '"format": 1') + ''.join(lines[1:]))
        failure = read_store(store)
        assert isinstance(failure, ReadFailure)
        assert any(str(path) in reason and 'format 1' in reason for reason in failure.reasons)

    def test_an_observation_file_with_a_malformed_line_names_its_file(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        with path.open('a') as stream:
            stream.write('not json\n')
        failure = read_store(store)
        assert isinstance(failure, ReadFailure)
        assert any(str(path) in reason for reason in failure.reasons)

    def test_a_torn_last_line_is_not_a_failure(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        with path.open('a') as stream:
            stream.write('{"record": "te')
        [alpha] = [module for module in _read(store).modules if module.module == 'alpha']
        [observed_file] = alpha.files
        assert observed_file.torn_tail


class TestTablesPass:
    def test_the_newest_usable_pass_is_chosen_over_a_newer_unusable_one(self, store: ObservationStore) -> None:
        usable_dir = observed_pass(store, _one_test_pass())
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(days=1), incomplete=frozenset({'alpha'})))
        read = _read(store)
        assert read.tables_pass is not None
        assert read.tables_pass.directory == usable_dir
        assert any('alpha' in reason for reason in read.newest_unusable)

    def test_when_no_pass_is_usable_there_is_no_tables_pass_and_the_newest_one_s_reasons(
        self, store: ObservationStore,
    ) -> None:
        observed_pass(store, _one_test_pass(incomplete=frozenset({'alpha', 'beta'})))
        read = _read(store)
        assert read.tables_pass is None
        assert read.modules == ()
        assert read.tables_seconds == {}
        assert any('did not complete' in reason for reason in read.newest_unusable)

    def test_a_usable_newest_pass_names_no_unusable_reasons(self, store: ObservationStore) -> None:
        observed_pass(store, _one_test_pass())
        assert _read(store).newest_unusable == ()

    def test_the_tables_seconds_hold_each_test_s_seconds_in_every_module_of_the_tables_pass(
        self, store: ObservationStore,
    ) -> None:
        observations = {
            'alpha': (observed_test('tests/test_a.py::test_one', seconds=2.5),),
            'beta': (observed_test('tests/test_b.py::test_b', seconds=4.0),),
        }
        observed_pass(store, _one_test_pass(observations=observations))
        newer = {'alpha': (observed_test('tests/test_a.py::test_one', seconds=7.0),), 'beta': ()}
        observed_pass(store, _one_test_pass(
            started_at=STARTED + timedelta(days=1), observations=newer, incomplete=frozenset({'alpha'}),
        ))
        assert _read(store).tables_seconds == {
            TestRef('alpha', 'tests/test_a.py::test_one'): 2.5, TestRef('beta', 'tests/test_b.py::test_b'): 4.0,
        }

    def test_only_modules_that_left_observations_are_read(self, store: ObservationStore) -> None:
        spec = _one_test_pass(
            observations={'alpha': (observed_test('tests/test_a.py::test_one'),), 'beta': (), 'gamma': ()},
            silent=frozenset({'gamma'}),
        )
        run_dir = observed_pass(store, spec)
        write_observations(run_dir, 'gamma', (observed_test('tests/test_g.py::test_g'),))
        read = _read(store)
        assert sorted(module.module for module in read.modules) == ['alpha', 'beta']


class TestObservedPasses:
    def test_every_observed_pass_is_available_oldest_first_and_audit_passes_are_not(
        self, store: ObservationStore,
    ) -> None:
        later = observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(days=1)))
        earlier = observed_pass(store, _one_test_pass())
        audit_pass(store, STARTED + timedelta(hours=1))
        read = _read(store)
        assert [stored.directory for stored in read.observed] == [earlier, later]


def _module(store: ObservationStore, records: tuple, module: str = 'alpha') -> ModuleObservations:
    observed_pass(store, PassSpec(observations={module: records}))
    [found] = _read(store).modules
    return found


def _charged(work: tuple[ChargedWork, ...]) -> dict[str, frozenset[TestRef]]:
    """Each charged piece of work by the first access's path, to the tests it was charged to."""
    return {
        str(item.accesses[0].access.path): item.tests
        for item in work
        if item.accesses and isinstance(item.accesses[0].access, PathAccess)
    }


class TestCharging:
    def test_a_test_s_own_work_and_its_wider_fixtures_work_are_charged_to_it(self, store: ObservationStore) -> None:
        work = FixtureWork('tests', 'db', 'session', Phase.SETUP)
        fixture = {work: _fixture_reading('/home/u/fixture')}
        record = observed_test('tests/test_a.py::test_one', accesses=(HOME_READ,), fixtures=fixture)
        charged = _charged(_module(store, (record,)).works)
        one = frozenset({TestRef('alpha', 'tests/test_a.py::test_one')})
        assert charged == {'/home/u/.config/x': one, '/home/u/fixture': one}

    def test_a_load_triggered_in_a_test_is_charged_to_that_test(self, store: ObservationStore) -> None:
        load = observed_load(ModuleOwner('alpha/src/alpha/lazy.py', None), 'tests/test_a.py::test_one', accesses=(HOME_READ,))
        charged = _module(store, (observed_test('tests/test_a.py::test_one'), load)).works
        [loaded] = [item for item in charged if item.owner is not None]
        assert loaded.tests == frozenset({TestRef('alpha', 'tests/test_a.py::test_one')})

    def test_a_module_load_at_collection_is_charged_to_the_tests_that_ran_a_function_of_its_file(
        self, store: ObservationStore,
    ) -> None:
        owner = ModuleOwner('alpha/src/alpha/helper.py', None)
        records = (
            observed_test('tests/test_a.py::test_one', functions=(TEST_A, HELPER)),
            observed_test('tests/test_a.py::test_two', functions=(TEST_A,)),
            observed_test(
                'tests/test_b.py::test_two', functions=(TEST_B,),
                fixtures={FixtureWork('tests', 'h', 'module', Phase.SETUP): _fixture_running(HELPER)},
            ),
            observed_load(owner, accesses=(HOME_READ,)),
        )
        charged = _module(store, records).works
        [loaded] = [item for item in charged if item.owner == owner]
        assert loaded.tests == frozenset({
            TestRef('alpha', 'tests/test_a.py::test_one'), TestRef('alpha', 'tests/test_b.py::test_two'),
        })

    def test_a_package_load_at_collection_is_charged_to_no_test(self, store: ObservationStore) -> None:
        owner = PackageOwner('yaml')
        records = (observed_test('tests/test_a.py::test_one', functions=(TEST_A,)), observed_load(owner))
        [loaded] = [item for item in _module(store, records).works if item.owner == owner]
        assert loaded.tests == frozenset()

    def test_a_test_s_seconds_are_its_observation_s_seconds(self, store: ObservationStore) -> None:
        records = (observed_test('tests/test_a.py::test_one', seconds=2.5), observed_test('tests/test_a.py::test_two'))
        assert _module(store, records).seconds == {
            TestRef('alpha', 'tests/test_a.py::test_one'): 2.5, TestRef('alpha', 'tests/test_a.py::test_two'): 1.0,
        }

    def test_tests_of_another_worker_file_of_the_same_module_run_are_charged_a_collection_load(
        self, store: ObservationStore,
    ) -> None:
        owner = ModuleOwner('alpha/src/alpha/helper.py', None)
        run_dir = observed_pass(store, PassSpec(observations={'alpha': (observed_load(owner, accesses=(HOME_READ,)),)}))
        write_observations(
            run_dir, 'alpha', (observed_test('tests/test_a.py::test_one', functions=(HELPER,)),),
            worker_header=header('gw1'),
        )
        [module] = _read(store).modules
        [loaded] = [item for item in module.works if item.owner == owner]
        assert loaded.tests == frozenset({TestRef('alpha', 'tests/test_a.py::test_one')})


def _fixture_reading(path: str) -> FixtureObservation:
    return fixture_phase(accesses=(path_access(path, Row.UNLISTED_OUTSIDE_PATH, HELPER),))


def _fixture_running(function: FunctionId) -> FixtureObservation:
    return fixture_phase(functions=(function,))


@pytest.mark.medium
def test_the_report_imports_in_production_form_without_the_test_suite_s_path(tmp_path: Path) -> None:
    """Without conftest's sys.path entry for the checkout root, the report command still reaches df_* modules."""
    done = subprocess.run(
        [sys.executable, '-I', '-c', 'import orchestrator.verify_cache.stage1_report'],
        cwd=tmp_path, capture_output=True, text=True, check=False,
    )
    assert done.returncode == 0, done.stderr


class TestFlaggedSeconds:
    def test_a_flagged_test_s_seconds_come_from_the_newest_pass_that_flagged_and_observed_it(
        self, store: ObservationStore,
    ) -> None:
        flagged = Flags(failed_only_observed=frozenset({TestRef('alpha', 'tests/test_a.py::test_one')}))
        for hour, spent in ((0, 1.0), (1, 4.0)):
            observations = {'alpha': (observed_test('tests/test_a.py::test_one', seconds=spent),)}
            observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=hour), observations=observations, flags=flagged))
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=2)))
        assert _read(store).flagged_seconds == {TestRef('alpha', 'tests/test_a.py::test_one'): 4.0}

    def test_an_older_pass_is_not_read_once_every_flagged_test_has_its_seconds(self, store: ObservationStore) -> None:
        flagged = Flags(failed_only_observed=frozenset({TestRef('alpha', 'tests/test_a.py::test_one')}))
        older = observed_pass(store, _one_test_pass(flags=flagged))
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=1), flags=flagged))
        older_file = _alpha_file(older)
        older_file.write_text('not json\n')
        assert _read(store).flagged_seconds == {TestRef('alpha', 'tests/test_a.py::test_one'): 1.0}


def test_flags_are_not_needed_to_read_a_pass(store: ObservationStore) -> None:
    observed_pass(store, _one_test_pass(flags=Flags(failed_only_observed=frozenset({TestRef('alpha', 'x')}))))
    assert _read(store).tables_pass is not None
