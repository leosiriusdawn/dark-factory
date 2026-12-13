"""Builders for the stage-1 report's fixture stores, written through the real writers.

A pass record goes in through ObservationStore.start_observed_pass and write_record, and each
module's first-run observation files through df_observation_file.ObservationWriter, so a test
reads back exactly what an observed pass would have left. Imports no test module.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from types import MappingProxyType

from df_access_classes import Access, Connection, PathAccess, PathAccessKind, Row
from df_observation_file import (
    COLLECTION,
    FORMAT,
    ChildAccess,
    ChildObservation,
    ChildRoute,
    ChildTrace,
    FixtureObservation,
    FixtureWork,
    FunctionId,
    Header,
    LoadObservation,
    ModuleOwner,
    ObservationWriter,
    ObservedAccess,
    Outcome,
    PackageOwner,
    Record,
    Site,
    TestObservation,
    UnplacedAccess,
)

from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ModuleNotRun,
    ModulePass,
    ObservationStore,
    Observed,
    PassObservation,
    PassRecord,
    PassRun,
    ShimBuilt,
    TestRef,
    Writer,
    observation_dir,
)

STARTED = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)
HEAD = 'a' * 40
WORKER = 'gw0'


def header(
    worker: str = WORKER, *, layout_failure: str | None = None, tracer_failure: str | None = None,
) -> Header:
    return Header(FORMAT, worker, frozenset(), layout_failure, tracer_failure)


def path_access(path: str, row: Row | None, site: Site | None, *, found: bool = True) -> ObservedAccess:
    """An observed read of the absolute *path*, classified under *row*, made at *site*."""
    return ObservedAccess(PathAccess(PurePosixPath(path), PathAccessKind.READ, found), site, row)


def connection(host: str, port: int, row: Row | None, site: Site | None) -> ObservedAccess:
    return ObservedAccess(Connection(host, port), site, row)


def child_access(access: Access, row: Row | None, program: str | None = '/usr/bin/cat') -> ChildAccess:
    return ChildAccess(access, program, row)


def child_read(path: str, row: Row | None, program: str | None = '/usr/bin/cat') -> ChildAccess:
    return child_access(PathAccess(PurePosixPath(path), PathAccessKind.READ, True), row, program)


def child(
    site: Site | None,
    *,
    route: ChildRoute = ChildRoute.SUBPROCESS,
    trace: ChildTrace = ChildTrace.FINAL,
    reason: str | None = None,
    accesses: Sequence[ChildAccess] = (),
    unparsed: Sequence[str] = (),
    command: Sequence[str] = ('cat', 'x'),
) -> ChildObservation:
    if trace is ChildTrace.UNTRACED and reason is None:
        reason = 'no tracer for this route'
    return ChildObservation(route, site, tuple(command), trace, reason, tuple(accesses), tuple(unparsed))


def fixture_phase(
    *,
    functions: Iterable[FunctionId] = (),
    accesses: Sequence[ObservedAccess] = (),
    unplaced: Sequence[UnplacedAccess] = (),
    children: Sequence[ChildObservation] = (),
) -> FixtureObservation:
    return FixtureObservation(frozenset(functions), tuple(accesses), tuple(unplaced), tuple(children))


def observed_test(
    nodeid: str,
    *,
    seconds: float = 1.0,
    outcome: Outcome = Outcome.PASSED,
    functions: Iterable[FunctionId] = (),
    fixtures: Mapping[FixtureWork, FixtureObservation] | None = None,
    accesses: Sequence[ObservedAccess] = (),
    unplaced: Sequence[UnplacedAccess] = (),
    children: Sequence[ChildObservation] = (),
) -> TestObservation:
    return TestObservation(
        nodeid, outcome, seconds, frozenset(functions), frozenset(), MappingProxyType(dict(fixtures or {})),
        tuple(accesses), tuple(unplaced), (), (), tuple(children),
    )



def observed_load(
    owner: ModuleOwner | PackageOwner,
    triggered_in: str = COLLECTION,
    *,
    worker: str = WORKER,
    functions: Iterable[FunctionId] = (),
    accesses: Sequence[ObservedAccess] = (),
    unplaced: Sequence[UnplacedAccess] = (),
    children: Sequence[ChildObservation] = (),
) -> LoadObservation:
    return LoadObservation(
        owner, triggered_in, worker, frozenset(functions), tuple(accesses), tuple(unplaced), tuple(children),
    )


def write_observations(
    run_dir: Path, module: str, records: Sequence[Record], *, worker_header: Header | None = None,
) -> Path:
    """*records* as one worker's first-run observation file of *module* in the pass at *run_dir*; its path."""
    directory = observation_dir(run_dir, PassRun.FIRST, module)
    directory.mkdir(parents=True, exist_ok=True)
    writer = ObservationWriter(directory, worker_header or header())
    writer.append(records)
    return writer.path


@dataclass(frozen=True)
class Flags:
    """The re-run's flags an observed pass carries."""

    failed_only_observed: frozenset[TestRef] = frozenset()
    failed_unobserved_too: frozenset[TestRef] = frozenset()
    rerun_without_verdict: frozenset[TestRef] = frozenset()
    no_longer_observed: frozenset[TestRef] = frozenset()


@dataclass(frozen=True)
class PassSpec:
    """One observed pass: its start and head, its first run's modules and which left observations."""

    started_at: datetime = STARTED
    head: str = HEAD
    observations: Mapping[str, Sequence[Record]] = field(default_factory=dict)
    incomplete: frozenset[str] = frozenset()
    not_run: tuple[ModuleNotRun, ...] = ()
    silent: frozenset[str] = frozenset()
    flags: Flags = Flags()


def observed_pass(store: ObservationStore, spec: PassSpec) -> Path:
    """Write *spec* into *store* as an observed pass would; its run directory.

    Each module of ``spec.observations`` ran and completed unless named in ``spec.incomplete``,
    and left observations unless named in ``spec.silent``; its records are written as one worker's file.
    """
    run_dir = store.start_observed_pass(spec.started_at)
    modules = tuple(
        ModulePass(
            module,
            CpuTimes(1.0, 0.0),
            EndedBy.EXIT if module not in spec.incomplete else EndedBy.TIMEOUT,
            module not in spec.incomplete,
        )
        for module in spec.observations
    )
    left = frozenset(module for module in spec.observations if module not in spec.silent)
    for module in sorted(left):
        write_observations(run_dir, module, spec.observations[module])
    observation = PassObservation(
        shim=ShimBuilt(run_dir / 'shim' / 'df_child_trace_shim.so'),
        left_observations=left,
        failed_only_observed=spec.flags.failed_only_observed,
        failed_unobserved_too=spec.flags.failed_unobserved_too,
        rerun_without_verdict=spec.flags.rerun_without_verdict,
        no_longer_observed=spec.flags.no_longer_observed,
        second=None,
    )
    record = PassRecord(spec.head, Observed.YES, spec.started_at, modules, observation, not_run=spec.not_run)
    store.write_record(run_dir, record)
    return run_dir


def audit_pass(store: ObservationStore, started_at: datetime = STARTED) -> Path:
    """An unobserved audit pass's record in *store*; its run directory."""
    run_dir = store.new_run_directory(started_at)
    modules = (ModulePass('alpha', CpuTimes(1.0, 0.0), EndedBy.EXIT, True),)
    store.write_record(run_dir, PassRecord(HEAD, Observed.NO, started_at, modules, writer=Writer.AUDIT))
    return run_dir
