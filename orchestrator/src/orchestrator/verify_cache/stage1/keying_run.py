"""The stage-1 figures' bounded incremental keying run (plans/verify-result-cache-prd-a7-per-test.md, leaf R2).

One run keys at most a budget of units, the newest usable observed pass's head first, each started only while the
run's time budget lasts: a unit is a (pass, commit) pair, comparing a pass with the next when that pair was keyed
before the next pass existed, or comparing a pass's second run with its first. Each pass's sampled tests are read once per run, one
module resident at a time, and the pass's record is written after every unit, so a killed run keeps what it
finished. The run then computes the landings due since the oldest usable observed pass's head, within their own
budget, and deletes the records of passes the store no longer holds. Synchronous: only the lane's report process
runs it, off any event loop (INV-8).
"""

from __future__ import annotations

import dataclasses
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath
from types import MappingProxyType
from typing import Protocol

from orchestrator.verify_cache.definition_graph import DefinitionGraph, GraphBuildError, TreeReader
from orchestrator.verify_cache.graph_parts import MemoizedParts, PartStore, graph_parts_db_path
from orchestrator.verify_cache.keyed_pairs import (
    GraphSource,
    KeyedPass,
    KeyedTree,
    LoadOwner,
    LoadRecordSummary,
    Pair,
    PassWindow,
    Population,
    RecordAbsentKind,
    Sample,
    SampleSpec,
    TreeRole,
    key_tree,
    keyed_directory,
    read_record,
    remaining,
    windows,
    write_record,
)
from orchestrator.verify_cache.landing_places import (
    LandingGit,
    Landings,
    NotOnLine,
    advance_landings,
)
from orchestrator.verify_cache.merge_verified_trees import (
    MergeVerifies,
    MergeVerifyRead,
    read_merge_verifies,
)
from orchestrator.verify_cache.observation_store import (
    PassRun,
    StoredPass,
    TestRef,
    Usable,
    observed_usability,
)
from orchestrator.verify_cache.report_key import KeyObservation
from orchestrator.verify_cache.run_budget import RunBudget
from orchestrator.verify_cache.stage1.key_inputs import (
    NotKeyable,
    SampledTest,
    differing_fields,
    key_observations,
    sample_files,
    test_file_of,
)
from orchestrator.verify_cache.stage1.load_records import LoadRecordsBuilder, blocked_at_load
from orchestrator.verify_cache.stage1.passes import ModuleObservations, read_run
from orchestrator.verify_cache.tree_objects import SyncTreeReader, TreeReadError


class KeyingGit(TreeReader, LandingGit, Protocol):
    """git's reads over the main checkout: the trees the graphs are built from and the first-parent line."""


@dataclass(frozen=True)
class KeyingLimits:
    """One run's budgets: units keyed, landings computed, and test files sampled per module."""

    units_per_run: int
    landings_per_run: int
    files_per_module: int


@dataclass(frozen=True)
class NothingToKey:
    """The store holds no usable observed pass: nothing has produced what the figures key."""


@dataclass(frozen=True)
class KeyingProgress:
    """One run: the units keyed and still due, the landings computed and still due, what the merge verifies read
    gave, the first-parent line the landings were read from (or why it could not be walked), the usable observed
    passes' windows and their records as the run left them (by pass directory name, so the figures decode no
    record again), each record found malformed and rebuilt, each observation file that could not be read, and,
    when the run's time budget left units or landings due, the reason it stopped."""

    units_keyed: int
    units_remaining: int
    landings_computed: int
    landings_remaining: int
    events: MergeVerifyRead
    landings_line: Landings | NotOnLine
    windows: tuple[PassWindow, ...]
    records: Mapping[str, KeyedPass]
    rebuilt: tuple[str, ...] = ()
    unreadable_observations: tuple[str, ...] = ()
    stopped: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, 'records', MappingProxyType(dict(self.records)))


KeyingRun = KeyingProgress | NothingToKey


@dataclass(frozen=True)
class _SecondRun:
    """The unit comparing a pass's second run with its first, at the pass's head."""

    window: PassWindow


@dataclass(frozen=True)
class _NextPass:
    """The unit comparing a pass's observations with the next pass's, when the next pass's head was already keyed
    in this pass's window (as a merge verify) before the next pass existed."""

    window: PassWindow
    following: PassWindow


_Unit = Pair | _SecondRun | _NextPass


class _OutOfTime(Exception):
    """The run's budget ran out before a module read of a unit: the unit stores nothing and keying ends."""


def advance(
    store_passes: Sequence[StoredPass],
    runs_db: Path,
    tree: Path,
    main_checkout: Path,
    git: KeyingGit,
    limits: KeyingLimits,
    *,
    now: datetime,
    main_ref: str,
    budget: RunBudget,
) -> KeyingRun:
    """Key at most ``limits.units_per_run`` due units of *store_passes*' usable observed passes, observed in *tree*,
    and compute at most ``limits.landings_per_run`` landings up to *main_ref*, starting each unit, module read and
    landing only while *budget* lasts; records live under *main_checkout*."""
    _delete_records_of_passes_gone(main_checkout, store_passes)
    usable = sorted(
        (stored for stored in store_passes if isinstance(observed_usability(stored.record), Usable)),
        key=lambda stored: stored.record.started_at,
    )
    if not usable:
        return NothingToKey()
    events = read_merge_verifies(runs_db, usable[0].record.started_at)
    found = windows(usable, events.verifies if isinstance(events, MergeVerifies) else ())
    spec = SampleSpec(limits.files_per_module)
    records, rebuilt = _records(main_checkout, found, spec)
    parts = MemoizedParts(PartStore(graph_parts_db_path(main_checkout)))
    run = _Run(
        main_checkout=main_checkout,
        tree=PurePosixPath(tree),
        git=git,
        spec=spec,
        passes={stored.directory.name: stored for stored in usable},
        windows=found,
        records=records,
        graphs=GraphSource(git, parts, now),
        reader=SyncTreeReader(main_checkout),
        budget=budget,
    )
    due = _due(found, records, run.passes)
    keyed = _key_units(run, due[:limits.units_per_run])
    landings = advance_landings(
        git, parts, main_checkout, usable[0].record.head, main_ref, limit=limits.landings_per_run, now=now,
        budget=budget,
    )
    landings_cut = landings.remaining > 0 and landings.computed < limits.landings_per_run
    cut = keyed < min(limits.units_per_run, len(due)) or landings_cut
    return KeyingProgress(
        units_keyed=keyed,
        units_remaining=len(due) - keyed,
        landings_computed=landings.computed,
        landings_remaining=landings.remaining,
        events=events,
        landings_line=landings.line,
        windows=found,
        records=run.records,
        rebuilt=rebuilt,
        unreadable_observations=tuple(run.unreadable),
        stopped=budget.ran_out('every due unit and landing was done') if cut else None,
    )


def _key_units(run: _Run, units: Sequence[_Unit]) -> int:
    """Key *units* in order while the run's budget lasts; how many were keyed and stored."""
    for keyed, unit in enumerate(units):
        if run.budget.spent():
            return keyed
        try:
            run.key(unit)
        except _OutOfTime:
            return keyed
    return len(units)


def _delete_records_of_passes_gone(main_checkout: Path, store_passes: Sequence[StoredPass]) -> None:
    held = {stored.directory.name for stored in store_passes}
    directory = keyed_directory(main_checkout)
    if not directory.is_dir():
        return
    for path in directory.glob('*.json'):
        if path.stem not in held:
            path.unlink(missing_ok=True)


def _records(
    main_checkout: Path, found: Sequence[PassWindow], spec: SampleSpec,
) -> tuple[dict[str, KeyedPass], tuple[str, ...]]:
    """Each window's record kept under this rule version and *spec*, and the reason of each one found malformed."""
    records: dict[str, KeyedPass] = {}
    rebuilt: list[str] = []
    for window in found:
        record = read_record(main_checkout, window.pass_directory, spec)
        if isinstance(record, KeyedPass):
            records[window.pass_directory.name] = record
        elif record.kind is RecordAbsentKind.MALFORMED:
            rebuilt.append(record.reason)
    return records, tuple(rebuilt)


def _due(found: Sequence[PassWindow], records: Mapping[str, KeyedPass], passes: Mapping[str, StoredPass]) -> list[_Unit]:
    """The pairs still to key in remaining()'s order, then each pass's next-pass comparison its pairs will not make,
    then each pass's second-run comparison not yet made."""
    second_runs = [
        _SecondRun(window) for window in found
        if second_run_modules(passes[window.pass_directory.name])
        and _second_run_missing(records.get(window.pass_directory.name))
    ]
    next_passes = [
        _NextPass(window, following) for window, following in zip(found, found[1:], strict=False)
        if _next_pass_missing(records.get(window.pass_directory.name), following.head)
    ]
    return [*remaining(found, records), *next_passes, *second_runs]


def _second_run_missing(record: KeyedPass | None) -> bool:
    return record is None or record.second_run_differs is None


def _next_pass_missing(record: KeyedPass | None, following_head: str) -> bool:
    """True when the next pass's head is keyed in *record* but the comparison was not made: keying that pair again
    is never due, so the comparison is its own unit. A head not yet keyed is compared when its pair is keyed."""
    return record is not None and following_head in record.trees and record.next_pass_differs is None


def second_run_modules(stored: StoredPass) -> frozenset[str]:
    """The modules whose second run of *stored* left observations; empty when the pass has no second run."""
    observation = stored.record.observation
    if observation is None or observation.second is None:
        return frozenset()
    return observation.second.left_observations


@dataclass
class _PassSample:
    """One pass's sampled tests as read this run, and, when its head is due, its load summaries."""

    sample: Sample
    observations: Mapping[TestRef, KeyObservation]
    not_keyable: Mapping[TestRef, str]
    blocked: Mapping[TestRef, frozenset[LoadOwner]] | None = None
    load_records: LoadRecordSummary | None = None


@dataclass
class _ModuleRead:
    """What one module of a pass contributes; nothing here refers to the module's observation files."""

    sampled: tuple[SampledTest, ...]
    population: Population
    blocked: Mapping[TestRef, frozenset[LoadOwner]]


@dataclass
class _Run:
    """One keying run's shared reads and the records it updates."""

    main_checkout: Path
    tree: PurePosixPath
    git: KeyingGit
    spec: SampleSpec
    passes: Mapping[str, StoredPass]
    windows: Sequence[PassWindow]
    records: dict[str, KeyedPass]
    graphs: GraphSource
    reader: SyncTreeReader
    budget: RunBudget
    unreadable: list[str] = field(default_factory=list)
    _samples: dict[str, _PassSample] = field(default_factory=dict)

    def key(self, unit: _Unit) -> None:
        if isinstance(unit, _SecondRun):
            self._compare_second_run(unit.window)
        elif isinstance(unit, _NextPass):
            self._compare_next_pass(unit.window, unit.following)
        else:
            self._key_pair(unit.window, unit.tree.commit)

    def _key_pair(self, window: PassWindow, commit: str | None) -> None:
        taken = self._sample(window)
        keyed = key_tree(taken.observations, commit, self.graphs, self.reader)
        if isinstance(keyed, KeyedTree):
            keyed = dataclasses.replace(keyed, unkeyed={**taken.not_keyable, **keyed.unkeyed})
        record = self._record(window, taken)
        assert commit is not None
        changes: dict[str, object] = {'trees': {**record.trees, commit: keyed}}
        if commit == window.head:
            changes.update(blocked_at_load=taken.blocked, load_records=taken.load_records)
        following = self._following(window)
        if following is not None and commit == following.head and record.next_pass_differs is None:
            changes['next_pass_differs'] = _differs(taken.observations, self._sample(following).observations)
        self._store(window, dataclasses.replace(record, **changes))

    def _compare_next_pass(self, window: PassWindow, following: PassWindow) -> None:
        taken = self._sample(window)
        record = self._record(window, taken)
        differs = _differs(taken.observations, self._sample(following).observations)
        self._store(window, dataclasses.replace(record, next_pass_differs=differs))

    def _compare_second_run(self, window: PassWindow) -> None:
        taken = self._sample(window)
        stored = self.passes[window.pass_directory.name]
        known = self._known_files(window.head)
        second: dict[TestRef, KeyObservation] = {}
        for module in sorted(second_run_modules(stored)):
            second.update(self._second_module(stored, module, known))
        record = self._record(window, taken)
        self._store(window, dataclasses.replace(record, second_run_differs=_differs(taken.observations, second)))

    def _second_module(self, stored: StoredPass, module: str, known: Collection[str]) -> dict[TestRef, KeyObservation]:
        self._check_time()
        files = read_run(stored, PassRun.SECOND, module)
        if isinstance(files, str):
            self.unreadable.append(files)
            return {}
        observations = ModuleObservations.of(module, files)
        sample = sample_files({module: _test_files(observations)}, self.spec.files_per_module)
        return {
            test.ref: test.observation
            for test in key_observations(observations, sample, self.tree, known)
            if isinstance(test.observation, KeyObservation)
        }

    def _following(self, window: PassWindow) -> PassWindow | None:
        if window.trees[-1].role is not TreeRole.NEXT_HEAD:
            return None
        index = self.windows.index(window)
        return self.windows[index + 1]

    def _record(self, window: PassWindow, taken: _PassSample) -> KeyedPass:
        return self.records.get(window.pass_directory.name) or KeyedPass(taken.sample, {})

    def _store(self, window: PassWindow, record: KeyedPass) -> None:
        write_record(self.main_checkout, window.pass_directory, record)
        self.records[window.pass_directory.name] = record

    def _sample(self, window: PassWindow) -> _PassSample:
        name = window.pass_directory.name
        if name not in self._samples:
            self._samples[name] = self._read_sample(window)
        return self._samples[name]

    def _read_sample(self, window: PassWindow) -> _PassSample:
        """Read the pass's first run one module at a time; with its head due, also its load summaries."""
        stored = self.passes[window.pass_directory.name]
        record = self.records.get(window.pass_directory.name)
        known = self._known_files(window.head)
        head_graph = self._head_graph(window.head) if record is None or window.head not in record.trees else None
        loads = LoadRecordsBuilder() if head_graph is not None else None
        sampled: list[SampledTest] = []
        population: dict[str, Population] = {}
        blocked: dict[TestRef, frozenset[LoadOwner]] = {}
        for module in sorted(_left_observations(stored)):
            self._check_time()
            read = self._first_module(stored, module, known, head_graph, loads)
            if read is None:
                continue
            sampled.extend(read.sampled)
            population[module] = read.population
            blocked.update(read.blocked)
        if record is not None:
            sampled = [test for test in sampled if test.ref in record.sample.tests]
        sample = record.sample if record is not None else Sample(
            self.spec, population, {test.ref: test.seconds for test in sampled},
        )
        return _PassSample(
            sample=sample,
            observations={test.ref: test.observation for test in sampled if isinstance(test.observation, KeyObservation)},
            not_keyable={test.ref: test.observation.reason for test in sampled if isinstance(test.observation, NotKeyable)},
            blocked=blocked if head_graph is not None else None,
            load_records=loads.summary() if loads is not None else None,
        )

    def _first_module(
        self,
        stored: StoredPass,
        module: str,
        known: Collection[str],
        head_graph: DefinitionGraph | None,
        loads: LoadRecordsBuilder | None,
    ) -> _ModuleRead | None:
        files = read_run(stored, PassRun.FIRST, module)
        if isinstance(files, str):
            self.unreadable.append(files)
            return None
        observations = ModuleObservations.of(module, files)
        sample = sample_files({module: _test_files(observations)}, self.spec.files_per_module)
        sampled = key_observations(observations, sample, self.tree, known)
        blocked = {} if head_graph is None else blocked_at_load([observations], head_graph, sampled).blocked
        if loads is not None:
            loads.add(observations)
        population = Population(len(observations.seconds), sum(observations.seconds.values()))
        return _ModuleRead(sampled, population, blocked)

    def _check_time(self) -> None:
        """Raise :class:`_OutOfTime` once the budget is spent, before a module is read."""
        if self.budget.spent():
            raise _OutOfTime

    def _known_files(self, commit: str) -> frozenset[str]:
        entries = self.git.tree_entries(commit)
        return frozenset() if entries is None else frozenset(entries)

    def _head_graph(self, head: str) -> DefinitionGraph | None:
        try:
            return self.graphs.graph(head)
        except (GraphBuildError, TreeReadError):
            return None


def _test_files(observations: ModuleObservations) -> frozenset[str]:
    return frozenset(test_file_of(test.nodeid) for observed in observations.files for test in observed.tests)


def _left_observations(stored: StoredPass) -> frozenset[str]:
    observation = stored.record.observation
    return frozenset() if observation is None else observation.left_observations


def _differs(
    first: Mapping[TestRef, KeyObservation], second: Mapping[TestRef, KeyObservation],
) -> dict[TestRef, tuple[str, ...]]:
    """For each test keyable in both, the key inputs that differ between its two observations."""
    return {ref: differing_fields(observation, second[ref]) for ref, observation in first.items() if ref in second}

