"""The observation store as the stage-1 report reads it, and the observed work charged to each test.

The report's tables read the newest usable observed pass, first run only, one module at a time: each
module is handed to the report as it is read and kept by nothing here afterwards. Its flags table reads
every observed pass's record (plans/verify-result-cache-prd-a7-per-test.md A7.4).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from df_observation_file import (
    COLLECTION,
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


@dataclass(frozen=True)
class ChargedWork:
    """One test window, wider-fixture phase or load, and the tests its work is charged to; ``owner`` is a load's."""

    tests: frozenset[TestRef]
    accesses: tuple[ObservedAccess, ...]
    unplaced: tuple[UnplacedAccess, ...]
    children: tuple[ChildObservation, ...]
    owner: ModuleOwner | PackageOwner | None


@dataclass(frozen=True)
class ModuleObservations:
    """One module's first-run observation files in the tables' pass, one per worker, with the observed work
    charged to its tests and each test's seconds, both derived once by :meth:`of`."""

    module: str
    files: tuple[ObservationFile, ...]
    works: tuple[ChargedWork, ...]
    seconds: Mapping[TestRef, float]

    @classmethod
    def of(cls, module: str, files: tuple[ObservationFile, ...]) -> ModuleObservations:
        return cls(module, files, _works(module, files), _seconds(module, files))


@dataclass(frozen=True)
class UnknownSeconds:
    """Flagged tests whose seconds could not be read, because their module's observation file in the newest
    pass that flagged them, not the tables pass, was unreadable; *reason* names the file. They count 0: the
    report is red only when it could not read what the tables are measured from (A7.4)."""

    tests: frozenset[TestRef]
    reason: str


@dataclass(frozen=True)
class ReadPasses:
    """What the store holds: every observed pass oldest first, the newest usable one the tables read
    (None when none is usable), the newest pass's reasons when it is unusable, every test's seconds in the
    tables pass (empty when there is none), each test flagged as failing only under observation with its
    seconds in the newest pass that flagged it, and the flagged tests whose seconds could not be read there.
    The tables pass's modules themselves are not kept: :func:`read_store` delivers them one at a time."""

    observed: tuple[StoredPass, ...]
    tables_pass: StoredPass | None
    newest_unusable: tuple[str, ...]
    tables_seconds: Mapping[TestRef, float]
    flagged_seconds: Mapping[TestRef, float]
    unknown_seconds: tuple[UnknownSeconds, ...]


@dataclass(frozen=True)
class NoProducer:
    """The store holds no observed pass: nothing has produced what the report reads."""


@dataclass(frozen=True)
class ReadFailure:
    """The report could not read what the passes wrote; each reason names its file."""

    reasons: tuple[str, ...]


StoreRead = ReadPasses | NoProducer | ReadFailure


def read_store(
    store: ObservationStore | StoreMissing, each_module: Callable[[ModuleObservations], None],
) -> StoreRead:
    """Read *store*, calling *each_module* once per module of the tables pass, in name order, as it is read."""
    if isinstance(store, StoreMissing):
        return ReadFailure((f'no observation store: {store.reason}',))
    try:
        observed = tuple(stored for stored in store.passes() if stored.record.observation is not None)
        if not observed:
            return NoProducer()
        tables_pass = _newest_usable(observed)
        tables_seconds = MappingProxyType({} if tables_pass is None else _stream(tables_pass, each_module))
    except (MalformedPassRecord, ObservationFileError) as exc:
        return ReadFailure((str(exc),))
    except OSError as exc:
        return ReadFailure((_os_error_text(exc),))
    flagged_seconds, unknown_seconds = _flagged_seconds(observed, tables_pass, tables_seconds)
    newest = usability(observed[-1].record)
    unusable = newest.missing if isinstance(newest, Unusable) else ()
    return ReadPasses(observed, tables_pass, unusable, tables_seconds, flagged_seconds, unknown_seconds)


def _os_error_text(exc: OSError) -> str:
    return f'{type(exc).__name__}: {exc}'


def _newest_usable(observed: tuple[StoredPass, ...]) -> StoredPass | None:
    return next((stored for stored in reversed(observed) if not isinstance(usability(stored.record), Unusable)), None)


def _stream(stored: StoredPass, each_module: Callable[[ModuleObservations], None]) -> dict[TestRef, float]:
    """Deliver each module of *stored*'s first run to *each_module* in name order; keep only its tests' seconds."""
    seconds: dict[TestRef, float] = {}
    for module in sorted(_left_observations(stored)):
        seconds.update(_deliver(_first_run(stored, module), each_module))
    return seconds


def _deliver(module: ModuleObservations, each_module: Callable[[ModuleObservations], None]) -> Mapping[TestRef, float]:
    each_module(module)
    return module.seconds


def _flagged_seconds(
    observed: tuple[StoredPass, ...], tables_pass: StoredPass | None, tables_seconds: Mapping[TestRef, float],
) -> tuple[Mapping[TestRef, float], tuple[UnknownSeconds, ...]]:
    """Each flagged test's seconds in the newest pass that flagged it and observed it.

    Passes are taken newest first and each test is read at most once: the tables pass's figures come from
    *tables_seconds*, any other pass's from one read of the flagged module's first run. A module that pass
    cannot read leaves its flagged tests' seconds unknown, with no older pass consulted for them; a test the
    module did not observe is left for an older pass. Reading stops once no flagged test is left.
    """
    unresolved = {ref for stored in observed for ref in _flagged_in(stored)}
    found: dict[TestRef, float] = {}
    unknown: list[UnknownSeconds] = []
    for stored in reversed(observed):
        if not unresolved:
            break
        wanted = _flagged_in(stored) & unresolved
        for module in sorted({ref.module for ref in wanted} & _left_observations(stored)):
            tests = frozenset(ref for ref in wanted if ref.module == module)
            figures = tables_seconds if stored is tables_pass else _read_seconds(stored, module, tests)
            if isinstance(figures, UnknownSeconds):
                unknown.append(figures)
                unresolved -= figures.tests
            else:
                seen = {ref: figures[ref] for ref in tests if ref in figures}
                found.update(seen)
                unresolved -= seen.keys()
    return MappingProxyType(found), tuple(unknown)


def _read_seconds(stored: StoredPass, module: str, tests: frozenset[TestRef]) -> Mapping[TestRef, float] | UnknownSeconds:
    try:
        return _seconds(module, _first_run_files(stored, module))
    except ObservationFileError as exc:
        return UnknownSeconds(tests, str(exc))
    except OSError as exc:
        return UnknownSeconds(tests, _os_error_text(exc))


def _left_observations(stored: StoredPass) -> frozenset[str]:
    observation = stored.record.observation
    assert observation is not None
    return observation.left_observations


def _flagged_in(stored: StoredPass) -> frozenset[TestRef]:
    observation = stored.record.observation
    assert observation is not None
    return observation.failed_only_observed


def _first_run(stored: StoredPass, module: str) -> ModuleObservations:
    return ModuleObservations.of(module, _first_run_files(stored, module))


def _first_run_files(stored: StoredPass, module: str) -> tuple[ObservationFile, ...]:
    return read_observation_dir(observation_dir(stored.directory, PassRun.FIRST, module))


def _works(module: str, files: tuple[ObservationFile, ...]) -> tuple[ChargedWork, ...]:
    """Every piece of observed work in *module*'s run, each charged to its tests.

    A test's own work and its wider fixtures' work during it are its own; a load triggered in a test
    is that test's; a module's load at collection is charged to the tests that ran a function of
    its file; a package's load at collection is charged to no test.
    """
    tests = [test for observed in files for test in observed.tests]
    runners = _runners_by_path(module, tests)
    charged = [work for test in tests for work in _test_works(module, test)]
    charged += [_load_work(module, load, runners) for observed in files for load in observed.loads]
    return tuple(charged)


def _seconds(module: str, files: tuple[ObservationFile, ...]) -> Mapping[TestRef, float]:
    return MappingProxyType({TestRef(module, test.nodeid): test.seconds for observed in files for test in observed.tests})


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
