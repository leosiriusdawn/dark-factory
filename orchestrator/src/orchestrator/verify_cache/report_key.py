"""The reporting key of PRD A7.5, computed for the report only and read by no verify (I11).

The key is part of the versioned rule, so it carries the rule version it was computed under (I17). A tree's key
is computed on that tree's own graph and data, never carried from another (I18): `reporting_key` takes no tree,
reads every access at `graph.tree`, and never hashes a tree id.
"""

from __future__ import annotations

import posixpath
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import Literal, Protocol

from orchestrator.verify_cache.definition_graph import (
    Closure,
    DefinitionGraph,
    StartSet,
    closure,
    import_reach,
)
from orchestrator.verify_cache.source_model import ScopeKind, digest_of_values
from orchestrator.verify_cache.tree_objects import DirectoryEntry, Gitlink

_CONFTEST = 'conftest.py'
_TEST_FILE_SUFFIX = '.py'


class AccessKind(StrEnum):
    READ = 'read'
    LISTING = 'listing'


@dataclass(frozen=True, order=True)
class Access:
    kind: AccessKind
    path: str


@dataclass(frozen=True, order=True)
class ObservedCode:
    """A code object a test ran: its file and its `co_qualname`."""

    path: str
    qualname: str


class WidestKey(StrEnum):
    """The file set whose import surfaces a test with a fall-back place is keyed by (PRD A7.6)."""

    WORKER = 'worker'
    IMPORTS = 'imports'


@dataclass(frozen=True)
class KeyObservation:
    """What the reporting key reads of one test's observation; every path is repo-relative, '' the top directory."""

    test_file: str
    executed: frozenset[ObservedCode] = frozenset()
    ran_at_load: frozenset[ObservedCode] = frozenset()
    loads_started: frozenset[str] = frozenset()
    accesses: frozenset[Access] = frozenset()
    worker_loaded: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        for name in ('executed', 'ran_at_load', 'loads_started', 'accesses', 'worker_loaded'):
            object.__setattr__(self, name, frozenset(getattr(self, name)))
        _check_path('test_file', self.test_file, suffix=_TEST_FILE_SUFFIX)
        for name, codes in (('executed', self.executed), ('ran_at_load', self.ran_at_load)):
            for code in codes:
                _check_path(name, code.path)
        for name, paths in (('loads_started', self.loads_started), ('worker_loaded', self.worker_loaded)):
            for path in paths:
                _check_path(name, path)
        for access in self.accesses:
            _check_path('accesses', access.path, top_allowed=True)


def _check_path(field_name: str, path: str, *, top_allowed: bool = False, suffix: str = '') -> None:
    """A repo-relative path: no leading or trailing '/', no '', '.' or '..' component, no newline."""
    if path == '' and top_allowed:
        return
    if '\n' in path or any(part in ('', '.', '..') for part in path.split('/')):
        rule = "a repo-relative path: no leading or trailing '/', no '', '.' or '..' component, no newline"
    elif not path.endswith(suffix):
        rule = f'a path ending in {suffix!r}'
    else:
        return
    raise ValueError(f'KeyObservation.{field_name} holds {path!r}, which is not {rule}')


class AccessReader(Protocol):
    """Synchronous reads of the tree a key is computed at, keyed by path as asked; TreeReadError when unanswerable."""

    def keyed_ids(self, tree: str, paths: Iterable[str]) -> Mapping[str, str | None]: ...

    def directory_entries(self, tree: str, paths: Iterable[str]) -> Mapping[str, tuple[DirectoryEntry, ...] | None]: ...

    def gitlinks(self, tree: str, paths: Iterable[str]) -> Mapping[str, Gitlink | None]: ...


def reporting_key(
    observation: KeyObservation,
    graph: DefinitionGraph,
    tree_reader: AccessReader,
    widest: WidestKey | Literal['worker', 'imports'] | None,
) -> str:
    """The reporting key of *observation* at `graph.tree`; *widest* None is the narrow key, and a test whose
    closure has no fall-back place keys the same under every *widest*."""
    widest = None if widest is None else WidestKey(widest)
    found = closure(graph, _start_set(observation, graph))
    narrow = ('reporting-key', found.rule_version, _closure_values(found), _data(observation.accesses, graph.tree, tree_reader))
    if widest is None or not found.places:
        return digest_of_values(*narrow)
    return digest_of_values(*narrow, _fallback_values(observation, graph, found, widest))


def _fallback_values(
    observation: KeyObservation, graph: DefinitionGraph, found: Closure, widest: WidestKey,
) -> tuple[object, ...]:
    """The closure's places and the import surface of each file of the widest file set (None when absent)."""
    places = tuple(sorted((place.path, place.qualname, place.reason.value) for place in found.places))
    surfaces = tuple(
        ('surface', path, graph.files[path].import_surface if path in graph.files else None)
        for path in sorted(_widest_files(observation, graph, widest))
    )
    return places, surfaces


def _widest_files(observation: KeyObservation, graph: DefinitionGraph, widest: WidestKey) -> frozenset[str]:
    match widest:
        case WidestKey.WORKER:
            return observation.worker_loaded
        case WidestKey.IMPORTS:
            return import_reach(graph, [observation.test_file, *_conftest_slots(observation.test_file)])


def _start_set(observation: KeyObservation, graph: DefinitionGraph) -> StartSet:
    """The test file and every ancestor conftest slot keyed whole; observed code mapped to function qualnames."""
    executed = [(code.path, _function_qualname(graph, code)) for code in observation.executed]
    ran_at_load = [(code.path, _function_qualname(graph, code)) for code in observation.ran_at_load]
    unscoped = {path for path, qualname in executed if qualname is None}
    return StartSet(
        executed=_by_path(executed),
        whole=frozenset({observation.test_file, *_conftest_slots(observation.test_file), *unscoped}),
        loads_started=observation.loads_started,
        ran_at_load=_by_path(ran_at_load),
    )


def _by_path(codes: Iterable[tuple[str, str | None]]) -> dict[str, frozenset[str]]:
    """The function qualnames of *codes* grouped by file; a code that ran in no function scope is left out."""
    grouped: dict[str, set[str]] = {}
    for path, qualname in codes:
        if qualname is not None:
            grouped.setdefault(path, set()).add(qualname)
    return {path: frozenset(qualnames) for path, qualnames in grouped.items()}


def _conftest_slots(test_file: str) -> list[str]:
    """The conftest.py of every directory enclosing *test_file*, up to and including the repository root."""
    slots = []
    directory = posixpath.dirname(test_file)
    while directory:
        slots.append(f'{directory}/{_CONFTEST}')
        directory = posixpath.dirname(directory)
    return [*slots, _CONFTEST]


def _function_qualname(graph: DefinitionGraph, code: ObservedCode) -> str | None:
    """The function qualname closure keys *code* by; as observed when the file does not define it (keyed whole);
    None when it ran in a class body or at module level."""
    graph_file = graph.files.get(code.path)
    scope = None if graph_file is None else graph_file.model.scope_of(code.qualname)
    if scope is None:
        return code.qualname
    return scope.qualname if scope.kind is ScopeKind.FUNCTION else None


def _closure_values(found: Closure) -> tuple[tuple[str, str, str, str], ...]:
    return tuple(sorted((item.kind.value, item.path, item.name, item.digest) for item in found.items))


def _data(accesses: frozenset[Access], tree: str, reader: AccessReader) -> tuple[tuple[object, ...], ...]:
    """Each access keyed by what *tree* holds at its path: the gitlink at or above it, a listed directory's
    (name, entry type) pairs, else the keyed id of what is there (None when absent)."""
    if not accesses:
        return ()
    links = reader.gitlinks(tree, sorted({access.path for access in accesses}))
    unlinked = [access for access in accesses if links[access.path] is None]
    listed = sorted({access.path for access in unlinked if access.kind is AccessKind.LISTING})
    listings = reader.directory_entries(tree, listed) if listed else {}
    content = sorted({
        access.path for access in unlinked if access.kind is AccessKind.READ or listings.get(access.path) is None
    })
    ids = reader.keyed_ids(tree, content) if content else {}
    data: set[tuple[object, ...]] = {('submodule', link.path, link.commit) for link in links.values() if link}
    data.update(
        ('directory', path, tuple((entry.name, entry.type.value) for entry in entries))
        for path, entries in listings.items() if entries is not None
    )
    data.update(('content', path, ids[path]) for path in content)
    return tuple(sorted(data, key=repr))
