"""The stage-1 report's reading of the observation store, and how observed work is charged to tests."""

from __future__ import annotations

import gc
import subprocess
import sys
import weakref
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from types import FrameType

import pytest
from _stage1_figures_fixtures import observed_pass_at
from _stage1_report_fixtures import (
    STARTED,
    Flags,
    PassSpec,
    audit_pass,
    budget_spent_once,
    fixture_phase,
    header,
    memo_beside,
    observed_load,
    observed_pass,
    observed_test,
    path_access,
    spent_budget,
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
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.stage1 import passes
from orchestrator.verify_cache.stage1.flagged_seconds import FlaggedSecondsMemo
from orchestrator.verify_cache.stage1.passes import (
    ChargedWork,
    ModuleObservations,
    NoProducer,
    ReadFailure,
    ReadPasses,
    read_run,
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


@pytest.fixture
def memo(store: ObservationStore) -> FlaggedSecondsMemo:
    return memo_beside(store)


def _read(store: ObservationStore) -> tuple[ReadPasses, list[ModuleObservations]]:
    """The store's read, and the tables pass's modules in the order read_store delivered them."""
    delivered: list[ModuleObservations] = []
    read = read_store(store, delivered.append, memo=memo_beside(store), budget=RunBudget.unbounded())
    assert isinstance(read, ReadPasses), read
    return read, delivered


def _drop(module: ModuleObservations) -> None:
    del module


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


def _as_format_1(path: Path) -> None:
    lines = path.read_text().splitlines(keepends=True)
    path.write_text(lines[0].replace('"format": 2', '"format": 1') + ''.join(lines[1:]))


class TestNoProducer:
    def test_a_store_whose_root_does_not_exist_has_no_producer(self, store: ObservationStore) -> None:
        assert read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded()) == NoProducer()

    def test_a_store_holding_only_an_audit_pass_has_no_producer(self, store: ObservationStore) -> None:
        audit_pass(store)
        store.new_run_directory(STARTED)
        assert read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded()) == NoProducer()


class TestReadFailure:
    def test_a_missing_store_is_a_read_failure_carrying_its_reason(self, tmp_path: Path) -> None:
        failure = read_store(
            StoreMissing('no main checkout for /lane'), _drop,
            memo=FlaggedSecondsMemo(tmp_path / 'memo'), budget=RunBudget.unbounded(),
        )
        assert isinstance(failure, ReadFailure)
        assert any('no main checkout for /lane' in reason for reason in failure.reasons)

    def test_a_malformed_pass_record_names_its_file(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        (run_dir / 'pass.json').write_text('{"format": 2}')
        failure = read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded())
        assert isinstance(failure, ReadFailure)
        assert any(str(run_dir / 'pass.json') in reason for reason in failure.reasons)

    def test_an_observation_file_of_another_format_names_its_file(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        _as_format_1(path)
        failure = read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded())
        assert isinstance(failure, ReadFailure)
        assert any(str(path) in reason and 'format 1' in reason for reason in failure.reasons)

    def test_an_observation_file_with_a_malformed_line_names_its_file(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        with path.open('a') as stream:
            stream.write('not json\n')
        failure = read_store(store, _drop, memo=memo_beside(store), budget=RunBudget.unbounded())
        assert isinstance(failure, ReadFailure)
        assert any(str(path) in reason for reason in failure.reasons)

    def test_a_torn_last_line_is_not_a_failure(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        with path.open('a') as stream:
            stream.write('{"record": "te')
        _, delivered = _read(store)
        [alpha] = [module for module in delivered if module.module == 'alpha']
        [observed_file] = alpha.files
        assert observed_file.torn_tail


class TestTablesPass:
    def test_the_newest_usable_pass_is_chosen_over_a_newer_unusable_one(self, store: ObservationStore) -> None:
        usable_dir = observed_pass(store, _one_test_pass())
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(days=1), incomplete=frozenset({'alpha'})))
        read, _ = _read(store)
        assert read.tables_pass is not None
        assert read.tables_pass.directory == usable_dir
        assert any('alpha' in reason for reason in read.newest_unusable)

    def test_when_no_pass_is_usable_there_is_no_tables_pass_and_the_newest_one_s_reasons(
        self, store: ObservationStore,
    ) -> None:
        observed_pass(store, _one_test_pass(incomplete=frozenset({'alpha', 'beta'})))
        read, delivered = _read(store)
        assert read.tables_pass is None
        assert delivered == []
        assert read.tables_seconds == {}
        assert any('did not complete' in reason for reason in read.newest_unusable)

    def test_a_usable_newest_pass_names_no_unusable_reasons(self, store: ObservationStore) -> None:
        observed_pass(store, _one_test_pass())
        read, _ = _read(store)
        assert read.newest_unusable == ()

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
        read, _ = _read(store)
        assert read.tables_seconds == {
            TestRef('alpha', 'tests/test_a.py::test_one'): 2.5, TestRef('beta', 'tests/test_b.py::test_b'): 4.0,
        }

    def test_only_modules_that_left_observations_are_read(self, store: ObservationStore) -> None:
        spec = _one_test_pass(
            observations={'alpha': (observed_test('tests/test_a.py::test_one'),), 'beta': (), 'gamma': ()},
            silent=frozenset({'gamma'}),
        )
        run_dir = observed_pass(store, spec)
        write_observations(run_dir, 'gamma', (observed_test('tests/test_g.py::test_g'),))
        _, delivered = _read(store)
        assert sorted(module.module for module in delivered) == ['alpha', 'beta']


@contextmanager
def _collector_paused() -> Iterator[None]:
    """No automatic collection runs a finalizer while the window's frames are live."""
    was_enabled = gc.isenabled()
    gc.disable()
    try:
        yield
    finally:
        if was_enabled:
            gc.enable()


class _FramePinningCycle:
    """Garbage as an earlier test leaves it, whose finalizer keeps the frame it ran in, as pytest keeps an unraisable exception's traceback."""

    def __init__(self, kept: list[FrameType]) -> None:
        self.kept = kept
        self.cycle: _FramePinningCycle | None = self

    def __del__(self) -> None:
        self.kept.append(sys._getframe())


@contextmanager
def _frame_pinning_garbage() -> Iterator[None]:
    """Cyclic garbage that pins the frame of any collection run inside the window, so such a collection fails the release check; freed by refcount on exit."""
    kept: list[FrameType] = []
    planted = weakref.ref(_FramePinningCycle(kept))
    try:
        yield
    finally:
        survivor = planted()
        if survivor is not None:
            survivor.cycle = None
        del survivor
        kept.clear()


class TestStreaming:
    def test_each_module_of_the_tables_pass_is_delivered_once_in_name_order(self, store: ObservationStore) -> None:
        observations = {
            name: (observed_test(f'tests/test_{name}.py::test_{name}'),) for name in ('gamma', 'alpha', 'beta')
        }
        observed_pass(store, _one_test_pass(observations=observations))
        _, delivered = _read(store)
        assert [module.module for module in delivered] == ['alpha', 'beta', 'gamma']

    def test_a_delivered_module_is_released_before_the_next_is_read(
        self, store: ObservationStore, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        observed_pass(store, _one_test_pass(observations={
            'alpha': (observed_test('tests/test_a.py::test_one'),),
            'beta': (observed_test('tests/test_b.py::test_b'),),
        }))
        earlier: list[weakref.ref[object]] = []
        released_when_read: list[bool] = []
        build = ModuleObservations.of

        def watched_of(module: str, files: tuple) -> ModuleObservations:
            released_when_read.append(all(ref() is None for ref in earlier))
            return build(module, files)

        def each_module(module: ModuleObservations) -> None:
            earlier.append(weakref.ref(module))
            earlier.extend(weakref.ref(observed) for observed in module.files)

        monkeypatch.setattr(ModuleObservations, 'of', staticmethod(watched_of))
        with _collector_paused(), _frame_pinning_garbage():
            read = read_store(store, each_module, memo=memo_beside(store), budget=RunBudget.unbounded())
        assert isinstance(read, ReadPasses), read
        assert released_when_read == [True, True]

    def test_an_error_the_consumer_raises_propagates_as_itself_not_as_a_read_failure(
        self, store: ObservationStore,
    ) -> None:
        observed_pass(store, _one_test_pass())

        def each_module(module: ModuleObservations) -> None:
            raise PermissionError(f'the consumer of {module.module} failed')

        with pytest.raises(PermissionError, match='the consumer of alpha failed'):
            read_store(store, each_module, memo=memo_beside(store), budget=RunBudget.unbounded())

    def test_a_flagged_test_of_the_tables_pass_takes_its_seconds_without_a_second_read(
        self, store: ObservationStore,
    ) -> None:
        ref = TestRef('alpha', 'tests/test_a.py::test_one')
        observations = {'alpha': (observed_test(ref.test, seconds=3.0),), 'beta': ()}
        run_dir = observed_pass(store, _one_test_pass(
            observations=observations, flags=Flags(failed_only_observed=frozenset({ref})),
        ))

        def each_module(module: ModuleObservations) -> None:
            if module.module == 'alpha':
                _alpha_file(run_dir).write_text('not json\n')

        read = read_store(store, each_module, memo=memo_beside(store), budget=RunBudget.unbounded())
        assert isinstance(read, ReadPasses), read
        assert read.flagged_seconds == {ref: 3.0}
        assert read.unknown_seconds == ()


class TestObservedPasses:
    def test_every_observed_pass_is_available_oldest_first_and_audit_passes_are_not(
        self, store: ObservationStore,
    ) -> None:
        later = observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(days=1)))
        earlier = observed_pass(store, _one_test_pass())
        audit_pass(store, STARTED + timedelta(hours=1))
        read, _ = _read(store)
        assert [stored.directory for stored in read.observed] == [earlier, later]


def _module(store: ObservationStore, records: tuple, module: str = 'alpha') -> ModuleObservations:
    observed_pass(store, PassSpec(observations={module: records}))
    _, [found] = _read(store)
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
        _, [module] = _read(store)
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
        [sys.executable, '-I', '-c',
         'import orchestrator.verify_cache.stage1_report, orchestrator.verify_cache.stage1_figures'],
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
        read, _ = _read(store)
        assert read.flagged_seconds == {TestRef('alpha', 'tests/test_a.py::test_one'): 4.0}

    def test_an_older_pass_is_not_read_once_every_flagged_test_has_its_seconds(self, store: ObservationStore) -> None:
        flagged = Flags(failed_only_observed=frozenset({TestRef('alpha', 'tests/test_a.py::test_one')}))
        older = observed_pass(store, _one_test_pass(flags=flagged))
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=1), flags=flagged))
        older_file = _alpha_file(older)
        older_file.write_text('not json\n')
        read, _ = _read(store)
        assert read.flagged_seconds == {TestRef('alpha', 'tests/test_a.py::test_one'): 1.0}
        assert read.unknown_seconds == ()


    def test_a_test_the_tables_pass_observed_but_did_not_flag_takes_its_seconds_from_the_pass_that_flagged_it(
        self, store: ObservationStore,
    ) -> None:
        ref = TestRef('alpha', 'tests/test_a.py::test_one')
        older = {'alpha': (observed_test(ref.test, seconds=4.0),), 'beta': ()}
        observed_pass(store, _one_test_pass(observations=older, flags=Flags(failed_only_observed=frozenset({ref}))))
        newer = {'alpha': (observed_test(ref.test, seconds=9.0),), 'beta': ()}
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=1), observations=newer))
        read, _ = _read(store)
        assert read.flagged_seconds == {ref: 4.0}


    def test_an_older_pass_s_unreadable_flagged_module_leaves_its_test_s_seconds_unknown_and_the_read_succeeds(
        self, store: ObservationStore,
    ) -> None:
        ref = TestRef('alpha', 'tests/test_a.py::test_one')
        older = observed_pass(store, _one_test_pass(flags=Flags(failed_only_observed=frozenset({ref}))))
        _as_format_1(_alpha_file(older))
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=1)))
        read, _ = _read(store)
        assert ref not in read.flagged_seconds
        [unknown] = read.unknown_seconds
        assert unknown.tests == frozenset({ref})
        assert str(_alpha_file(older)) in unknown.reason
        assert 'format 1' in unknown.reason

    def test_a_newer_unusable_pass_s_unreadable_flagged_module_leaves_its_test_s_seconds_unknown(
        self, store: ObservationStore,
    ) -> None:
        ref = TestRef('alpha', 'tests/test_a.py::test_one')
        observed_pass(store, _one_test_pass())
        newer = observed_pass(store, _one_test_pass(
            started_at=STARTED + timedelta(hours=1), incomplete=frozenset({'beta'}),
            flags=Flags(failed_only_observed=frozenset({ref})),
        ))
        with _alpha_file(newer).open('a') as stream:
            stream.write('not json\n')
        read, _ = _read(store)
        assert ref not in read.flagged_seconds
        [unknown] = read.unknown_seconds
        assert unknown.tests == frozenset({ref})
        assert str(_alpha_file(newer)) in unknown.reason

    def test_an_unreadable_newest_flagging_pass_leaves_seconds_unknown_rather_than_an_older_pass_s_figure(
        self, store: ObservationStore,
    ) -> None:
        ref = TestRef('alpha', 'tests/test_a.py::test_one')
        flagged = Flags(failed_only_observed=frozenset({ref}))

        def flagging_pass(hour: int, spent: float) -> Path:
            observations = {'alpha': (observed_test(ref.test, seconds=spent),), 'beta': ()}
            return observed_pass(store, _one_test_pass(
                started_at=STARTED + timedelta(hours=hour), observations=observations, flags=flagged,
            ))

        flagging_pass(0, 1.0)
        middle = flagging_pass(1, 4.0)
        _alpha_file(middle).write_text('not json\n')
        observed_pass(store, _one_test_pass(started_at=STARTED + timedelta(hours=2)))
        read, _ = _read(store)
        assert ref not in read.flagged_seconds
        [unknown] = read.unknown_seconds
        assert unknown.tests == frozenset({ref})
        assert str(_alpha_file(middle)) in unknown.reason


def _after_the_wording(reason: str, budget: RunBudget) -> str:
    """What *reason* says after the budget's ran_out wording, which it must open with."""
    wording = budget.ran_out('')
    assert reason.startswith(wording), reason
    return reason.removeprefix(wording)


class TestBudget:
    def test_a_budget_spent_before_the_first_module_is_a_read_failure_naming_that_module(
        self, store: ObservationStore,
    ) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        budget = spent_budget()
        delivered: list[ModuleObservations] = []
        failure = read_store(store, delivered.append, memo=memo_beside(store), budget=budget)
        assert isinstance(failure, ReadFailure), failure
        assert delivered == []
        [reason] = failure.reasons
        named = _after_the_wording(reason, budget)
        assert 'alpha' in named and 'beta' not in named
        assert str(run_dir) in named

    def test_a_budget_spent_after_one_module_delivers_it_and_fails_naming_the_next(
        self, store: ObservationStore,
    ) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        delivered: list[ModuleObservations] = []
        budget = budget_spent_once(lambda: bool(delivered))
        failure = read_store(store, delivered.append, memo=memo_beside(store), budget=budget)
        assert isinstance(failure, ReadFailure), failure
        assert [module.module for module in delivered] == ['alpha']
        [reason] = failure.reasons
        named = _after_the_wording(reason, budget)
        assert 'beta' in named and 'alpha' not in named
        assert str(run_dir) in named

    def test_an_older_pass_s_flagged_module_left_unread_by_a_spent_budget_leaves_its_test_s_seconds_unknown(
        self, store: ObservationStore,
    ) -> None:
        ref = TestRef('alpha', 'tests/test_a.py::test_one')
        older = observed_pass(store, _one_test_pass(flags=Flags(failed_only_observed=frozenset({ref}))))
        tables = _one_test_pass(started_at=STARTED + timedelta(hours=1))
        observed_pass(store, tables)
        tables_modules = len(tables.observations)
        delivered: list[ModuleObservations] = []
        budget = budget_spent_once(lambda: len(delivered) == tables_modules)
        read = read_store(store, delivered.append, memo=memo_beside(store), budget=budget)
        assert isinstance(read, ReadPasses), read
        assert len(delivered) == tables_modules
        assert ref not in read.flagged_seconds
        [unknown] = read.unknown_seconds
        assert unknown.tests == frozenset({ref})
        assert str(older) in _after_the_wording(unknown.reason, budget)


MEMOISED = TestRef('alpha', 'tests/test_a.py::test_one')


def _flagging_pass(store: ObservationStore, hour: int, seconds: float) -> Path:
    """An observed pass *hour* hours after STARTED that observed MEMOISED in *seconds* and flagged it."""
    observations = {'alpha': (observed_test(MEMOISED.test, seconds=seconds),), 'beta': ()}
    flags = Flags(failed_only_observed=frozenset({MEMOISED}))
    return observed_pass(store, _one_test_pass(
        started_at=STARTED + timedelta(hours=hour), observations=observations, flags=flags,
    ))


def _tables_pass(store: ObservationStore, hour: int) -> PassSpec:
    """A usable pass *hour* hours after STARTED that flags nothing; its spec."""
    spec = _one_test_pass(started_at=STARTED + timedelta(hours=hour))
    observed_pass(store, spec)
    return spec


class TestMemo:
    def test_an_older_pass_s_flagged_seconds_once_found_are_not_decoded_again(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        older = _flagging_pass(store, 0, 4.0)
        _tables_pass(store, 1)
        first, _ = _read(store)
        assert first.flagged_seconds == {MEMOISED: 4.0}
        _alpha_file(older).write_text('not json\n')
        second, _ = _read(store)
        assert second.flagged_seconds == {MEMOISED: 4.0}
        assert second.unknown_seconds == ()

    def test_an_unreadable_older_flagged_module_is_not_kept_and_is_read_once_restored(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        older = _flagging_pass(store, 0, 4.0)
        _tables_pass(store, 1)
        path = _alpha_file(older)
        readable = path.read_text()
        path.write_text('not json\n')
        first, _ = _read(store)
        [unknown] = first.unknown_seconds
        assert unknown.tests == frozenset({MEMOISED})
        assert memo.held(older.name, 'alpha') is None
        path.write_text(readable)
        second, _ = _read(store)
        assert second.flagged_seconds == {MEMOISED: 4.0}
        assert second.unknown_seconds == ()

    def test_seconds_the_memo_holds_are_used_after_the_budget_is_spent(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        _flagging_pass(store, 0, 4.0)
        tables = _tables_pass(store, 1)
        _read(store)
        delivered: list[ModuleObservations] = []
        budget = budget_spent_once(lambda: len(delivered) == len(tables.observations))
        read = read_store(store, delivered.append, memo=memo, budget=budget)
        assert isinstance(read, ReadPasses), read
        assert read.flagged_seconds == {MEMOISED: 4.0}
        assert read.unknown_seconds == ()

    def test_the_memo_of_a_pass_the_store_no_longer_holds_is_deleted(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        gone = '20261201T000000-gone00'
        memo.keep(gone, 'alpha', {MEMOISED: 9.0})
        older = _flagging_pass(store, 0, 4.0)
        _tables_pass(store, 1)
        _read(store)
        assert not (memo.directory / f'{gone}.json').exists()
        assert memo.held(gone, 'alpha') is None
        assert memo.held(older.name, 'alpha') == {MEMOISED: 4.0}

    def test_the_tables_pass_s_flagged_seconds_are_kept_so_none_is_decoded_once_a_newer_pass_takes_the_tables(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        former = _flagging_pass(store, 0, 4.0)
        first, _ = _read(store)
        assert first.tables_pass is not None and first.tables_pass.directory == former
        _alpha_file(former).write_text('not json\n')
        _tables_pass(store, 1)
        second, _ = _read(store)
        assert second.flagged_seconds == {MEMOISED: 4.0}
        assert second.unknown_seconds == ()

    def test_a_memo_that_cannot_be_kept_still_gives_the_figure_and_says_why_it_was_not_kept(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        _flagging_pass(store, 0, 4.0)
        _tables_pass(store, 1)
        memo.directory.parent.mkdir(parents=True, exist_ok=True)
        memo.directory.write_text('a regular file where the memo directory belongs\n')
        read, _ = _read(store)
        assert read.flagged_seconds == {MEMOISED: 4.0}
        [reason] = read.memo_unkept
        assert str(memo.directory) in reason

    def test_a_memo_kept_without_failure_reports_nothing_unkept(self, store: ObservationStore) -> None:
        _flagging_pass(store, 0, 4.0)
        _tables_pass(store, 1)
        read, _ = _read(store)
        assert read.memo_unkept == ()

    def test_a_newer_flagging_pass_added_after_an_older_figure_is_kept_gives_the_seconds(
        self, store: ObservationStore, memo: FlaggedSecondsMemo,
    ) -> None:
        older = _flagging_pass(store, 0, 1.0)
        _tables_pass(store, 2)
        first, _ = _read(store)
        assert first.flagged_seconds == {MEMOISED: 1.0}
        assert memo.held(older.name, 'alpha') == {MEMOISED: 1.0}
        _flagging_pass(store, 1, 4.0)
        second, _ = _read(store)
        assert second.flagged_seconds == {MEMOISED: 4.0}


def test_a_pass_flagging_a_test_it_did_not_observe_is_still_the_tables_pass(store: ObservationStore) -> None:
    observed_pass(store, _one_test_pass(flags=Flags(failed_only_observed=frozenset({TestRef('alpha', 'x')}))))
    read, _ = _read(store)
    assert read.tables_pass is not None


def _stored(store: ObservationStore, run_dir: Path) -> passes.StoredPass:
    return next(stored for stored in store.passes() if stored.directory == run_dir)


class TestReadRun:
    def test_the_first_run_gives_the_module_s_first_run_files(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())

        files = read_run(_stored(store, run_dir), PassRun.FIRST, 'alpha')

        assert not isinstance(files, str), files
        assert [test.nodeid for observed in files for test in observed.tests] == ['tests/test_a.py::test_one']

    def test_the_second_run_gives_the_files_the_second_run_left(self, store: ObservationStore) -> None:
        run_dir = observed_pass_at(
            store, _one_test_pass(), 'a' * 40, STARTED,
            second={'alpha': (observed_test('tests/test_a.py::test_again'),)},
        )

        files = read_run(_stored(store, run_dir), PassRun.SECOND, 'alpha')

        assert not isinstance(files, str), files
        assert [test.nodeid for observed in files for test in observed.tests] == ['tests/test_a.py::test_again']

    def test_a_file_of_another_format_gives_the_reason_naming_it(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        _as_format_1(path)

        reason = read_run(_stored(store, run_dir), PassRun.FIRST, 'alpha')

        assert isinstance(reason, str)
        assert str(path) in reason and 'format 1' in reason

    def test_an_unreadable_file_gives_the_reason_naming_it(self, store: ObservationStore) -> None:
        run_dir = observed_pass(store, _one_test_pass())
        path = _alpha_file(run_dir)
        with path.open('a') as stream:
            stream.write('not json\n')

        reason = read_run(_stored(store, run_dir), PassRun.FIRST, 'alpha')

        assert isinstance(reason, str)
        assert str(path) in reason
