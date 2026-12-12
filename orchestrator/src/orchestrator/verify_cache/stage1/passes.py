"""The observation store as the stage-1 report reads it, and the observed work charged to each test.

The report's tables read the newest usable observed pass, first run only, module by module; its
flags table reads every observed pass's record (plans/verify-result-cache-prd-a7-per-test.md A7.4).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from df_observation_file import (
    ChildObservation,
    LoadObservation,
    ModuleOwner,
    ObservationFile,
    ObservationFileError,
    ObservedAccess,
    PackageOwner,
    TestObservation,
    UnplacedAccess,
    read_observation_dir,
)

from orchestrator.verify_cache.observation_store import (
    MalformedPassRecord,
    ObservationStore,
    PassRun,
    StoredPass,
    StoreMissing,
    TestRef,
    Unusable,
    observation_dir,
    usability,
)

COLLECTION = 'collection'


@dataclass(frozen=True)
class ModuleObservations:
    """One module's first-run observation files in the tables' pass, one per worker."""

    module: str
    files: tuple[ObservationFile, ...]


@dataclass(frozen=True)
class ReadPasses:
    """What the store holds: every observed pass oldest first, the newest usable one the tables read
    (None when none is usable), the newest pass's reasons when it is unusable, the tables' modules, and
    each test flagged as failing only under observation with its seconds in the newest pass that flagged it."""

    observed: tuple[StoredPass, ...]
    tables_pass: StoredPass | None
    newest_unusable: tuple[str, ...]
    modules: tuple[ModuleObservations, ...]
    flagged_seconds: Mapping[TestRef, float]


@dataclass(frozen=True)
class NoProducer:
    """The store holds no observed pass: nothing has produced what the report reads."""


@dataclass(frozen=True)
class ReadFailure:
    """The report could not read what the passes wrote; each reason names its file."""

    reasons: tuple[str, ...]


StoreRead = ReadPasses | NoProducer | ReadFailure


def read_store(store: ObservationStore | StoreMissing) -> StoreRead:
    if isinstance(store, StoreMissing):
        return ReadFailure((f'no observation store: {store.reason}',))
    try:
        observed = tuple(stored for stored in store.passes() if stored.record.observation is not None)
        if not observed:
            return NoProducer()
        tables_pass = _newest_usable(observed)
        modules = () if tables_pass is None else _module_observations(tables_pass)
        flagged_seconds = _flagged_seconds(observed, tables_pass, modules)
    except (MalformedPassRecord, ObservationFileError) as exc:
        return ReadFailure((str(exc),))
    except OSError as exc:
        return ReadFailure((f'{type(exc).__name__}: {exc}',))
    newest = usability(observed[-1].record)
    unusable = newest.missing if isinstance(newest, Unusable) else ()
    return ReadPasses(observed, tables_pass, unusable, modules, flagged_seconds)


def _newest_usable(observed: tuple[StoredPass, ...]) -> StoredPass | None:
    return next((stored for stored in reversed(observed) if not isinstance(usability(stored.record), Unusable)), None)


def _module_observations(stored: StoredPass) -> tuple[ModuleObservations, ...]:
    observation = stored.record.observation
    assert observation is not None
    return tuple(_first_run(stored, module) for module in sorted(observation.left_observations))


def _flagged_seconds(
    observed: tuple[StoredPass, ...], tables_pass: StoredPass | None, tables_modules: tuple[ModuleObservations, ...],
) -> Mapping[TestRef, float]:
    """Each flagged test's seconds in the newest pass that flagged it and observed it.

    Passes are read newest first, only the modules of tests still without their seconds, the tables'
    pass's modules as already read, and reading stops once every flagged test has its seconds.
    """
    unfound = {ref for stored in observed for ref in _flagged_in(stored)}
    found: dict[TestRef, float] = {}
    already_read = {module.module: module for module in tables_modules}
    for stored in reversed(observed):
        if not unfound:
            break
        wanted = _flagged_in(stored) & unfound
        observation = stored.record.observation
        assert observation is not None
        for module in sorted({ref.module for ref in wanted} & observation.left_observations):
            reused = already_read.get(module) if stored is tables_pass else None
            seconds = seconds_by_test(reused or _first_run(stored, module))
            found.update({ref: seconds[ref] for ref in wanted if ref in seconds})
        unfound -= found.keys()
    return MappingProxyType(found)


def _flagged_in(stored: StoredPass) -> frozenset[TestRef]:
    observation = stored.record.observation
    assert observation is not None
    return observation.failed_only_observed


def _first_run(stored: StoredPass, module: str) -> ModuleObservations:
    return ModuleObservations(module, read_observation_dir(observation_dir(stored.directory, PassRun.FIRST, module)))


@dataclass(frozen=True)
class ChargedWork:
    """One test window, wider-fixture phase or load, and the tests its work is charged to; ``owner`` is a load's."""

    tests: frozenset[TestRef]
    accesses: tuple[ObservedAccess, ...]
    unplaced: tuple[UnplacedAccess, ...]
    children: tuple[ChildObservation, ...]
    owner: ModuleOwner | PackageOwner | None


def works(module: ModuleObservations) -> tuple[ChargedWork, ...]:
    """Every piece of observed work in *module*'s run, each charged to its tests.

    A test's own work and its wider fixtures' work during it are its own; a load triggered in a test
    is that test's; a module's load at collection is charged to the tests that ran a function of
    its file; a package's load at collection is charged to no test.
    """
    tests = [test for observed in module.files for test in observed.tests]
    runners = _runners_by_path(module.module, tests)
    charged = [work for test in tests for work in _test_works(module.module, test)]
    charged += [
        _load_work(module.module, load, runners) for observed in module.files for load in observed.loads
    ]
    return tuple(charged)


def seconds_by_test(module: ModuleObservations) -> Mapping[TestRef, float]:
    return MappingProxyType({
        TestRef(module.module, test.nodeid): test.seconds for observed in module.files for test in observed.tests
    })


def _runners_by_path(module: str, tests: list[TestObservation]) -> Mapping[str, frozenset[TestRef]]:
    runners: defaultdict[str, set[TestRef]] = defaultdict(set)
    for test in tests:
        functions = test.functions.union(*(fixture.functions for fixture in test.fixtures.values()))
        for function in functions:
            runners[function.path].add(TestRef(module, test.nodeid))
    return {path: frozenset(refs) for path, refs in runners.items()}


def _test_works(module: str, test: TestObservation) -> list[ChargedWork]:
    own = frozenset({TestRef(module, test.nodeid)})
    fixtures = [
        ChargedWork(own, fixture.accesses, fixture.unplaced, fixture.children, None)
        for fixture in test.fixtures.values()
    ]
    return [ChargedWork(own, test.accesses, test.unplaced, test.children, None), *fixtures]


def _load_work(module: str, load: LoadObservation, runners: Mapping[str, frozenset[TestRef]]) -> ChargedWork:
    return ChargedWork(_load_tests(module, load, runners), load.accesses, load.unplaced, load.children, load.owner)


def _load_tests(module: str, load: LoadObservation, runners: Mapping[str, frozenset[TestRef]]) -> frozenset[TestRef]:
    if load.triggered_in != COLLECTION:
        return frozenset({TestRef(module, load.triggered_in)})
    if isinstance(load.owner, ModuleOwner):
        return runners.get(load.owner.path, frozenset())
    return frozenset()
