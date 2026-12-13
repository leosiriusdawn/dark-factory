"""Table 2 of the stage-1 report: where the observer could not see what tests did (A7.4).

Its rows are tool gaps, not defects of the code under test, so nothing here files (contract §6).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from enum import StrEnum

from df_access_classes import Access, AccessClass, PathAccess
from df_observation_file import (
    ChildObservation,
    ChildRoute,
    ChildTrace,
    FunctionId,
    ModuleOwner,
    ObservationFile,
    PackageOwner,
    Site,
)

from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.stage1.passes import (
    ChargedWork,
    ModuleObservations,
    ReadPasses,
    seconds_by_test,
    works,
)


class ToolGap(StrEnum):
    CHILD_NOT_FINAL = 'child trace not final'
    CHILD_TRACE_MISSING = 'child trace missing'
    CHILD_NOT_TRACED = 'child not traced'
    UNWRAPPED_ROUTE = 'child started by a route the tracer cannot wrap'
    UNPLACED_ACCESS = 'access the observer could not place'
    UNCLASSIFIED_ACCESS = 'access the observer could not classify'
    UNPARSED_TRACE = 'trace lines the observer could not read'
    OBSERVER_FAILURE = 'observer failure'


@dataclass(frozen=True)
class WorkerSession:
    """One module's pytest worker session, the site of a failure of the observer itself."""

    module: str
    worker: str


GapSite = Site | WorkerSession | None


@dataclass(frozen=True)
class GapsTableRow:
    gap: ToolGap
    site: GapSite
    tests: frozenset[TestRef]
    seconds: float
    details: tuple[str, ...]

    @property
    def site_text(self) -> str:
        match self.site:
            case None:
                return 'no site'
            case WorkerSession(module=module, worker=worker):
                return f'{module} worker {worker}'
            case FunctionId(path=path, qualname=qualname):
                return f'{path}::{qualname}'
            case ModuleOwner(path=path):
                return path
            case PackageOwner(name=name):
                return f'library package {name}'


@dataclass(frozen=True)
class _Gap:
    gap: ToolGap
    site: GapSite
    detail: str


def gaps_table(read: ReadPasses) -> tuple[GapsTableRow, ...]:
    """Table 2 of *read*'s tables pass: one row per gap and site, largest summed seconds first."""
    tests: defaultdict[tuple[ToolGap, GapSite], set[TestRef]] = defaultdict(set)
    details: defaultdict[tuple[ToolGap, GapSite], dict[str, None]] = defaultdict(dict)
    seconds: dict[TestRef, float] = {}
    for module in read.modules:
        seconds.update(seconds_by_test(module))
        found = [(work.tests, gap) for work in works(module) for gap in _work_gaps(work)]
        found += [(_file_tests(module.module, observed), gap) for observed in module.files for gap in _file_gaps(module, observed)]
        for charged, gap in found:
            tests[gap.gap, gap.site].update(charged)
            details[gap.gap, gap.site][gap.detail] = None
    rows = (
        GapsTableRow(gap, site, frozenset(tests[gap, site]), _summed(tests[gap, site], seconds), tuple(found))
        for (gap, site), found in details.items()
    )
    return tuple(sorted(rows, key=lambda row: (-row.seconds, row.gap.value, repr(row.site))))


def _summed(tests: set[TestRef], seconds: Mapping[TestRef, float]) -> float:
    return sum(seconds.get(test, 0.0) for test in tests)


def _file_tests(module: str, observed: ObservationFile) -> frozenset[TestRef]:
    return frozenset(TestRef(module, test.nodeid) for test in observed.tests)


def _file_gaps(module: ModuleObservations, observed: ObservationFile) -> Iterator[_Gap]:
    site = WorkerSession(module.module, observed.header.worker)
    if observed.header.layout_failure is not None:
        yield _Gap(ToolGap.OBSERVER_FAILURE, site, f'layout not read: {observed.header.layout_failure}')
    if observed.header.tracer_failure is not None:
        yield _Gap(ToolGap.OBSERVER_FAILURE, site, f'children not traced: {observed.header.tracer_failure}')
    if observed.torn_tail:
        yield _Gap(ToolGap.OBSERVER_FAILURE, site, 'the observation file ends in a torn line')


def _work_gaps(work: ChargedWork) -> Iterator[_Gap]:
    for unplaced in work.unplaced:
        yield _Gap(ToolGap.UNPLACED_ACCESS, unplaced.site, f'{unplaced.described}: {unplaced.reason}')
    for observed in work.accesses:
        if observed.row is None:
            yield _Gap(ToolGap.UNCLASSIFIED_ACCESS, observed.site, repr(observed.access))
        elif observed.row.access_class is AccessClass.DEFECT and observed.site is None:
            yield _Gap(ToolGap.UNPLACED_ACCESS, None, f'{observed.access} ({observed.row.name}) at no site')
    for child in work.children:
        yield from _child_gaps(child)


def _child_gaps(child: ChildObservation) -> Iterator[_Gap]:
    command = ' '.join(child.command)
    trace_gap = _trace_gap(child)
    if trace_gap is not None:
        yield _Gap(trace_gap, child.site, f'{command}: {child.reason}' if child.reason else command)
    for access in child.accesses:
        if access.row is None:
            yield _Gap(ToolGap.UNCLASSIFIED_ACCESS, child.site, f'{command}: {access.access!r}')
        elif _is_unplaced_defect(access.access, access.row.access_class, child):
            yield _Gap(ToolGap.UNPLACED_ACCESS, None, f'{command}: {access.access} ({access.row.name}) at no site')
    if child.unparsed:
        yield _Gap(ToolGap.UNPARSED_TRACE, child.site, f'{command}: {len(child.unparsed)} unparsed trace lines')


def _is_unplaced_defect(access: Access, access_class: AccessClass, child: ChildObservation) -> bool:
    """A child's defect access Table 1 cannot place: not a path read (sited by its program and path) and the
    child started at no site."""
    return access_class is AccessClass.DEFECT and not isinstance(access, PathAccess) and child.site is None


def _trace_gap(child: ChildObservation) -> ToolGap | None:
    match child.trace:
        case ChildTrace.FINAL:
            return None
        case ChildTrace.NOT_FINAL:
            return ToolGap.CHILD_NOT_FINAL
        case ChildTrace.MISSING:
            return ToolGap.CHILD_TRACE_MISSING
        case ChildTrace.UNTRACED:
            return ToolGap.CHILD_NOT_TRACED if child.route is ChildRoute.SUBPROCESS else ToolGap.UNWRAPPED_ROUTE
