"""What the stage-1 figures read off a pass's load records: the sampled tests a DEFECT access made while a module
loaded blocks, and the module contents whose load records differ between the times they were recorded
(plans/verify-result-cache-prd-a7-per-test.md, leaf R2, row 29).

A load's DEFECT access is charged to the tests whose IMPORTS widest file set (report_key.import_files on the head
graph) reaches the loaded module, so blocked-at-load and the widest key read one reach.
"""

from __future__ import annotations

import dataclasses
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from df_access_classes import AccessClass
from df_observation_file import (
    ChildAccess,
    LoadObservation,
    ModuleOwner,
    ObservedAccess,
    PackageOwner,
)

from orchestrator.verify_cache.definition_graph import DefinitionGraph, runtime_imports
from orchestrator.verify_cache.keyed_pairs import LoadOwner, LoadRecordSummary, OwnerKind
from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.report_key import KeyObservation, import_files
from orchestrator.verify_cache.stage1.key_inputs import SampledTest
from orchestrator.verify_cache.stage1.passes import ModuleObservations

_IDENTITY_FIELDS = frozenset({'owner', 'triggered_in', 'worker'})
COMPARED_FIELDS = tuple(f.name for f in dataclasses.fields(LoadObservation) if f.name not in _IDENTITY_FIELDS)


@dataclass(frozen=True)
class BlockedAtLoad:
    """Each owner whose load made a DEFECT access, with those accesses, and each sampled test it blocks."""

    owners: Mapping[LoadOwner, tuple[ObservedAccess | ChildAccess, ...]]
    blocked: Mapping[TestRef, frozenset[LoadOwner]]

    def __post_init__(self) -> None:
        object.__setattr__(self, 'owners', MappingProxyType(dict(self.owners)))
        object.__setattr__(self, 'blocked', MappingProxyType(dict(self.blocked)))


def blocked_at_load(
    modules: Iterable[ModuleObservations], head_graph: DefinitionGraph, sample: Sequence[SampledTest],
) -> BlockedAtLoad:
    """The owners of *modules*' loads that made a DEFECT access, and the sampled tests of the same module whose
    import reach at *head_graph* holds the loaded module, or a file importing the loaded package at runtime."""
    owners: dict[LoadOwner, list[ObservedAccess | ChildAccess]] = {}
    blocked: dict[TestRef, set[LoadOwner]] = {}
    for module in modules:
        defective: dict[LoadOwner, list[ObservedAccess | ChildAccess]] = {}
        for observed in module.files:
            for load in observed.loads:
                found = list(_defect_accesses(load))
                if found:
                    defective.setdefault(_owner(load.owner), []).extend(found)
        for owner, accesses in defective.items():
            owners.setdefault(owner, []).extend(accesses)
        if not defective:
            continue
        for test in sample:
            if test.ref.module != module.module or not isinstance(test.observation, KeyObservation):
                continue
            reach = import_files(test.observation.test_file, head_graph)
            hits = {owner for owner in defective if _reaches(owner, reach, head_graph)}
            if hits:
                blocked.setdefault(test.ref, set()).update(hits)
    return BlockedAtLoad(
        {owner: tuple(accesses) for owner, accesses in owners.items()},
        {ref: frozenset(found) for ref, found in blocked.items()},
    )


def _defect_accesses(load: LoadObservation) -> Iterator[ObservedAccess | ChildAccess]:
    """The load's own accesses and its children's whose row of A7.3 is of class DEFECT."""
    for access in (*load.accesses, *(found for observed in load.children for found in observed.accesses)):
        if access.row is not None and access.row.access_class is AccessClass.DEFECT:
            yield access


def _owner(owner: ModuleOwner | PackageOwner) -> LoadOwner:
    if isinstance(owner, ModuleOwner):
        return LoadOwner(OwnerKind.MODULE, owner.path)
    return LoadOwner(OwnerKind.PACKAGE, owner.name)


def _reaches(owner: LoadOwner, reach: frozenset[str], graph: DefinitionGraph) -> bool:
    if owner.kind is OwnerKind.MODULE:
        return owner.name in reach
    return any(_imports_package(path, owner.name, graph) for path in reach)


def _imports_package(path: str, package: str, graph: DefinitionGraph) -> bool:
    return any(
        found.level == 0 and found.module.split('.')[0] == package
        for found in runtime_imports(graph.files[path].model)
    )


def differing_load_records(modules: Iterable[ModuleObservations]) -> LoadRecordSummary:
    """Module loads grouped by (path, object_id) across workers and modules: how many contents were recorded more
    than once, how many of those differ, and how often each compared field differs. Fields are compared as
    multisets, so the order a load recorded them in is no difference. Loads without an object id and package
    loads are counted apart."""
    builder = LoadRecordsBuilder()
    for module in modules:
        builder.add(module)
    return builder.summary()


class LoadRecordsBuilder:
    """differing_load_records fed one module at a time, keeping each load's compared fields and not its module's files."""

    def __init__(self) -> None:
        self._groups: dict[tuple[str, str], list[tuple[frozenset[tuple[object, int]], ...]]] = {}
        self._without_object_id = 0
        self._package_loads = 0

    def add(self, module: ModuleObservations) -> None:
        for observed in module.files:
            for load in observed.loads:
                if isinstance(load.owner, PackageOwner):
                    self._package_loads += 1
                elif load.owner.object_id is None:
                    self._without_object_id += 1
                else:
                    compared = tuple(_comparable(load, name) for name in COMPARED_FIELDS)
                    self._groups.setdefault((load.owner.path, load.owner.object_id), []).append(compared)

    def summary(self) -> LoadRecordSummary:
        compared = 0
        differing = 0
        by_field: Counter[str] = Counter()
        for loads in self._groups.values():
            if len(loads) < 2:
                continue
            compared += 1
            fields = [name for index, name in enumerate(COMPARED_FIELDS) if len({load[index] for load in loads}) > 1]
            if fields:
                differing += 1
                by_field.update(fields)
        return LoadRecordSummary(
            compared, differing, dict(sorted(by_field.items())), self._without_object_id, self._package_loads,
        )


def _comparable(load: LoadObservation, name: str) -> frozenset[tuple[object, int]]:
    return frozenset(Counter(getattr(load, name)).items())
