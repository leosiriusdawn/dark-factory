"""What the stage-1 figures key: a stable sample of test files, each sampled test's observation as the reporting
key's inputs, and which of those inputs differ between two observations (plans/verify-result-cache-prd-a7-per-test.md, leaf R2).
"""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath

from df_access_classes import AccessClass, PathAccess, Row
from df_observation_file import (
    ChildAccess,
    FixtureObservation,
    LoadObservation,
    ModuleOwner,
    ObservationFile,
    ObservedAccess,
    TestObservation,
)

from orchestrator.verify_cache.audit_nodes import NODE_SEPARATOR, PytestNode
from orchestrator.verify_cache.observation_store import TestRef
from orchestrator.verify_cache.report_key import Access, AccessKind, KeyObservation, ObservedCode
from orchestrator.verify_cache.stage1.passes import ModuleObservations

_KEYABLE = frozenset({
    AccessClass.KEYABLE_BY_CONTENT,
    AccessClass.KEYABLE_BY_PRESENCE,
    AccessClass.KEYABLE_BY_NAMES,
    AccessClass.KEYABLE_BY_GITLINK,
})


@dataclass(frozen=True)
class NotKeyable:
    """Why a sampled test's observation gives no key inputs."""

    reason: str


@dataclass(frozen=True)
class SampledTest:
    """One test of a sampled file: its ref, its seconds, and its key inputs or why it has none."""

    ref: TestRef
    seconds: float
    observation: KeyObservation | NotKeyable


def sample_files(test_files_by_module: Mapping[str, Iterable[str]], per_module: int) -> Mapping[str, frozenset[str]]:
    """Per module, the *per_module* test files with the smallest sha256 of (module, file); all of a smaller module's."""
    return {
        module: frozenset(sorted(set(files), key=lambda file: _rank(module, file))[:per_module])
        for module, files in sorted(test_files_by_module.items())
    }


def _rank(module: str, file: str) -> str:
    return hashlib.sha256(f'{module}\0{file}'.encode()).hexdigest()


def test_file_of(nodeid: str) -> str:
    """The file part of a module-relative pytest node id, as the sample names test files."""
    return nodeid.split(NODE_SEPARATOR, 1)[0]


def key_observations(
    module: ModuleObservations,
    sample: Mapping[str, frozenset[str]],
    tree: PurePosixPath,
    known_files: Collection[str],
) -> tuple[SampledTest, ...]:
    """One SampledTest per test of *module*'s sampled files, its accesses made relative to the checkout at *tree*."""
    sampled = sample.get(module.module, frozenset())
    if not sampled:
        return ()
    ran_at_load = frozenset(
        ObservedCode(function.path, function.qualname)
        for observed in module.files
        for load in observed.loads
        if isinstance(load.owner, ModuleOwner)
        for function in load.functions
    )
    return tuple(
        SampledTest(
            TestRef(module.module, test.nodeid),
            test.seconds,
            _key_inputs(module.module, test, observed, ran_at_load, tree, known_files),
        )
        for observed in module.files
        for test in observed.tests
        if test_file_of(test.nodeid) in sampled
    )


def _key_inputs(
    module: str,
    test: TestObservation,
    observed: ObservationFile,
    ran_at_load: frozenset[ObservedCode],
    tree: PurePosixPath,
    known_files: Collection[str],
) -> KeyObservation | NotKeyable:
    candidates = [test_file_of(nodeid) for nodeid in PytestNode(module, test.nodeid).repo_nodeids]
    test_file = next((candidate for candidate in candidates if candidate in known_files), None)
    if test_file is None:
        return NotKeyable(f'no file of the tree is the test file: neither {" nor ".join(candidates)}')
    loads = [load for load in observed.loads if load.triggered_in == test.nodeid]
    worker_loads = {load.owner.path for load in observed.loads if isinstance(load.owner, ModuleOwner)}
    phases: list[TestObservation | FixtureObservation] = [test, *test.fixtures.values()]
    try:
        return KeyObservation(
            test_file=test_file,
            executed=frozenset(
                ObservedCode(function.path, function.qualname) for phase in phases for function in phase.functions
            ),
            ran_at_load=ran_at_load,
            loads_started=frozenset(load.owner.path for load in loads if isinstance(load.owner, ModuleOwner)),
            accesses=frozenset(_keyable(_rows([*phases, *loads]), tree)),
            worker_loaded=observed.header.loaded_before | worker_loads,
        )
    except ValueError as exc:
        return NotKeyable(str(exc))


_Work = TestObservation | FixtureObservation | LoadObservation


def _rows(works: Iterable[_Work]) -> Iterator[ObservedAccess | ChildAccess]:
    """Every access of *works*, their children's included."""
    for work in works:
        yield from work.accesses
        for child in work.children:
            yield from child.accesses


def _keyable(rows: Iterable[ObservedAccess | ChildAccess], tree: PurePosixPath) -> Iterator[Access]:
    """The key's Access of each row of a keyable class: a listing of a tracked directory is a listing, any other a read."""
    for observed in rows:
        access, row = observed.access, observed.row
        if row is None or row.access_class not in _KEYABLE or not isinstance(access, PathAccess):
            continue
        if not access.path.is_relative_to(tree):
            continue
        relative = access.path.relative_to(tree).as_posix()
        kind = AccessKind.LISTING if row is Row.TRACKED_DIRECTORY_LISTING else AccessKind.READ
        yield Access(kind, '' if relative == '.' else relative)


def differing_fields(a: KeyObservation, b: KeyObservation) -> tuple[str, ...]:
    """The names of the key inputs whose values differ between *a* and *b*, in KeyObservation's field order."""
    return tuple(field.name for field in dataclasses.fields(KeyObservation) if getattr(a, field.name) != getattr(b, field.name))
