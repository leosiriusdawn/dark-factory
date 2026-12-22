"""The observation store as the stage-1 report reads it, and the observed work charged to each test.

The report's tables read the newest usable observed pass, first run only, one module at a time: each
module is handed to the report as it is read and kept by nothing here afterwards. Its flags table reads
every observed pass's record (plans/verify-result-cache-prd-a7-per-test.md A7.4). Every module read is
started only while the run's budget is not spent.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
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
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.stage1.flagged_seconds import FlaggedSecondsMemo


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
    pass that flagged them, not the tables pass, was unreadable, and *reason* names the file; or because the
    run's time budget ran out before that module was read, and *reason* says so. They count 0: A7.4 makes the
    report red only when it could not read, and a flagged test's seconds are only a size figure, so the rule
    applied here is that an unreadable file outside the tables pass does not end the run."""

    tests: frozenset[TestRef]
    reason: str


@dataclass(frozen=True)
class ReadPasses:
    """What the store holds: every observed pass oldest first, the newest usable one the tables read
    (None when none is usable), the newest pass's reasons when it is unusable, every test's seconds in the
    tables pass (empty when there is none), each test flagged as failing only under observation with its
    seconds in the newest pass that flagged it, the flagged tests whose seconds could not be read there, and why
    each write to the flagged-seconds memo that failed was not kept, each reason once. The tables pass's modules
    themselves are not kept: :func:`read_store` delivers them one at a time."""

    observed: tuple[StoredPass, ...]
    tables_pass: StoredPass | None
    newest_unusable: tuple[str, ...]
    tables_seconds: Mapping[TestRef, float]
    flagged_seconds: Mapping[TestRef, float]
    unknown_seconds: tuple[UnknownSeconds, ...]
    memo_unkept: tuple[str, ...] = ()


@dataclass(frozen=True)
class NoProducer:
    """The store holds no observed pass: nothing has produced what the report reads."""


@dataclass(frozen=True)
class ReadFailure:
    """The report could not read what the passes wrote; each reason names its file."""

    reasons: tuple[str, ...]


StoreRead = ReadPasses | NoProducer | ReadFailure


def read_store(
    store: ObservationStore | StoreMissing,
    each_module: Callable[[ModuleObservations], None],
    *,
    memo: FlaggedSecondsMemo,
    budget: RunBudget,
) -> StoreRead:
    """Read *store*, calling *each_module* once per module of the tables pass, in name order, as it is read.

    Only the store's own reads become a :class:`ReadFailure`; whatever *each_module* raises propagates as itself.
    A *budget* spent before a tables-pass module is a :class:`ReadFailure`, and before another pass's flagged
    module leaves its tests' seconds :class:`UnknownSeconds`. Every pass's flagged seconds are kept in *memo*
    once found, the tables pass's from its own stream at no further decode, and other passes' are taken from
    there; *memo* is pruned to the observed passes the store still holds. A memo write that fails is not a read
    failure, since it costs only a later re-read, never a wrong figure; its reason is in ``memo_unkept``.
    """
    if isinstance(store, StoreMissing):
        return ReadFailure((f'no observation store: {store.reason}',))
    try:
        observed = tuple(stored for stored in store.passes() if stored.record.observation is not None)
    except MalformedPassRecord as exc:
        return ReadFailure((str(exc),))
    except OSError as exc:
        return ReadFailure((_os_error_text(exc),))
    writes = _MemoWrites(memo)
    writes.prune({stored.directory.name for stored in observed})
    if not observed:
        return NoProducer()
    tables_pass = _newest_usable(observed)
    streamed = {} if tables_pass is None else _stream(tables_pass, each_module, budget)
    if isinstance(streamed, ReadFailure):
        return streamed
    tables_seconds = MappingProxyType(streamed)
    if tables_pass is not None:
        _keep_tables_flagged(tables_pass, tables_seconds, writes)
    flagged_seconds, unknown_seconds = _flagged_seconds(observed, tables_pass, tables_seconds, budget, writes)
    newest = usability(observed[-1].record)
    unusable = newest.missing if isinstance(newest, Unusable) else ()
    return ReadPasses(
        observed, tables_pass, unusable, tables_seconds, flagged_seconds, unknown_seconds, tuple(writes.unkept),
    )


def _os_error_text(exc: OSError) -> str:
    return f'{type(exc).__name__}: {exc}'


@dataclass
class _MemoWrites:
    """*memo* as one read uses it: each keep or prune that raised an OSError is noted in *unkept*, once per reason,
    and the read goes on."""

    memo: FlaggedSecondsMemo
    unkept: list[str] = field(default_factory=list)

    def held(self, pass_name: str, module: str) -> Mapping[TestRef, float] | None:
        return self.memo.held(pass_name, module)

    def keep(self, pass_name: str, module: str, seconds: Mapping[TestRef, float]) -> None:
        try:
            self.memo.keep(pass_name, module, seconds)
        except OSError as exc:
            self._note(exc)

    def prune(self, pass_names: Collection[str]) -> None:
        try:
            self.memo.prune(pass_names)
        except OSError as exc:
            self._note(exc)

    def _note(self, exc: OSError) -> None:
        reason = _os_error_text(exc)
        if reason not in self.unkept:
            self.unkept.append(reason)


def _newest_usable(observed: tuple[StoredPass, ...]) -> StoredPass | None:
    return next((stored for stored in reversed(observed) if not isinstance(usability(stored.record), Unusable)), None)


def _stream(
    stored: StoredPass, each_module: Callable[[ModuleObservations], None], budget: RunBudget,
) -> dict[TestRef, float] | ReadFailure:
    """Deliver each module of *stored*'s first run to *each_module* in name order; keep only its tests' seconds.

    Each module is read and delivered inside :func:`_deliver`, so no local here holds it while the next one is
    read: at most one module is resident at a time.
    """
    seconds: dict[TestRef, float] = {}
    for module in sorted(_left_observations(stored)):
        if budget.spent():
            return ReadFailure((_out_of_time(budget, stored, module),))
        delivered = _deliver(stored, module, each_module)
        if isinstance(delivered, ReadFailure):
            return delivered
        seconds.update(delivered)
    return seconds


def _deliver(
    stored: StoredPass, module: str, each_module: Callable[[ModuleObservations], None],
) -> Mapping[TestRef, float] | ReadFailure:
    files = read_run(stored, PassRun.FIRST, module)
    if isinstance(files, str):
        return ReadFailure((files,))
    observations = ModuleObservations.of(module, files)
    each_module(observations)
    return observations.seconds


def _flagged_seconds(
    observed: tuple[StoredPass, ...],
    tables_pass: StoredPass | None,
    tables_seconds: Mapping[TestRef, float],
    budget: RunBudget,
    memo: _MemoWrites,
) -> tuple[Mapping[TestRef, float], tuple[UnknownSeconds, ...]]:
    """Each flagged test's seconds in the newest pass that flagged it and observed it.

    Passes are taken newest first and each test is read at most once: the tables pass's figures come from
    *tables_seconds*, any other pass's from one read of the flagged module's first run. A module that pass
    cannot read leaves its flagged tests' seconds unknown, with no older pass consulted for them; a test the
    module did not observe is left for an older pass. Reading stops once no flagged test is left. Another pass's
    module figures held in *memo* are taken without reading the module.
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
            figures = tables_seconds if stored is tables_pass else _other_pass_seconds(stored, module, tests, budget, memo)
            if isinstance(figures, UnknownSeconds):
                unknown.append(figures)
                unresolved -= figures.tests
            else:
                seen = {ref: figures[ref] for ref in tests if ref in figures}
                found.update(seen)
                unresolved -= seen.keys()
    return MappingProxyType(found), tuple(unknown)


def _keep_tables_flagged(tables_pass: StoredPass, tables_seconds: Mapping[TestRef, float], memo: _MemoWrites) -> None:
    """Keep in *memo* each module's seconds of the tests *tables_pass* flagged, from *tables_seconds*, unless held:
    once a newer usable pass takes the tables, this pass's flagged modules are then never decoded again."""
    name = tables_pass.directory.name
    for module in sorted({ref.module for ref in _flagged_in(tables_pass)} & _left_observations(tables_pass)):
        if memo.held(name, module) is None:
            memo.keep(name, module, _flagged_figures(tables_pass, module, tables_seconds))


def _other_pass_seconds(
    stored: StoredPass, module: str, tests: frozenset[TestRef], budget: RunBudget, memo: _MemoWrites,
) -> Mapping[TestRef, float] | UnknownSeconds:
    """The seconds of every test *stored* flagged in *module* and observed there: held in *memo*, or else read while
    *budget* lasts and kept in *memo*; *tests*' seconds unknown when neither."""
    held = memo.held(stored.directory.name, module)
    if held is not None:
        return held
    if budget.spent():
        return UnknownSeconds(tests, _out_of_time(budget, stored, module))
    files = read_run(stored, PassRun.FIRST, module)
    if isinstance(files, str):
        return UnknownSeconds(tests, files)
    flagged = _flagged_figures(stored, module, _seconds(module, files))
    memo.keep(stored.directory.name, module, flagged)
    return MappingProxyType(flagged)


def _flagged_figures(stored: StoredPass, module: str, seconds: Mapping[TestRef, float]) -> dict[TestRef, float]:
    """The *seconds* of each test *stored* flagged in *module*, of those *seconds* holds."""
    return {ref: seconds[ref] for ref in _flagged_in(stored) if ref.module == module and ref in seconds}


def _out_of_time(budget: RunBudget, stored: StoredPass, module: str) -> str:
    return budget.ran_out(f'{module} of {stored.directory} was read')


def read_run(stored: StoredPass, run: PassRun, module: str) -> tuple[ObservationFile, ...] | str:
    """*module*'s observation files of *run* in *stored*, or the reason, naming the file, that they could not be read."""
    try:
        return read_observation_dir(observation_dir(stored.directory, run, module))
    except ObservationFileError as exc:
        return str(exc)
    except OSError as exc:
        return _os_error_text(exc)


def _left_observations(stored: StoredPass) -> frozenset[str]:
    observation = stored.record.observation
    assert observation is not None
    return observation.left_observations


def _flagged_in(stored: StoredPass) -> frozenset[TestRef]:
    observation = stored.record.observation
    assert observation is not None
    return observation.failed_only_observed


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
