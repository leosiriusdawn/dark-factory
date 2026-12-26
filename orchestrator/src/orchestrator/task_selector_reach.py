"""The task-role selector's reachability dimension: the test files a diff reaches through imports.

A reverse-import index is built at one commit and stored as compact JSON under
:func:`index_dir`; a verify only reads the newest one. An edge is a runtime
top-level import or a function-local import, either outside a TYPE_CHECKING
guard. A reached ``conftest.py`` reaches every collectable test beneath its
directory. Building and reading are synchronous and refuse an event-loop thread.
"""
from __future__ import annotations

import asyncio
import json
import logging
import posixpath
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

from shared.project_layout import orchestrator_data_dir
from shared.pytest_collection import is_collectable_test_file, is_conftest_file
from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.definition_graph import (
    TreeReader,
    build_graph,
    files_loaded_by,
    runtime_imports,
)
from orchestrator.verify_cache.graph_parts import PartCache
from orchestrator.verify_cache.source_model import ImportBinding, SourceModel, StarImport

logger = logging.getLogger(__name__)

INDEX_FORMAT = 1
_INDEX_DIR_NAME = 'task_selector_index'
_INDEX_SUFFIX = '.json'


class ReachIndexError(RuntimeError):
    """The index was asked for on an event-loop thread, or holds edges outside its own files."""


@dataclass(frozen=True)
class ReachIndex:
    """Every python file of one commit, its collectable tests, and, per file, the files importing it."""

    commit: str
    built_at: datetime
    tests: frozenset[str]
    files: frozenset[str]
    importers: Mapping[str, frozenset[str]] = field(hash=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'importers', MappingProxyType(dict(self.importers)))
        edges = set(self.importers).union(*self.importers.values())
        strays = sorted((self.tests | edges) - self.files)
        if strays:
            raise ReachIndexError(f'an index names only its own files: commit={self.commit!r}, strays={strays[:10]!r}')

    def reachable_tests(self, touched: Iterable[str]) -> frozenset[str]:
        """The collectable tests importing any of *touched*, transitively, or beneath a conftest that does."""
        reached = _reverse_closure(self.importers, [path for path in touched if path in self.files])
        conftest_dirs = {posixpath.dirname(path) for path in reached if is_conftest_file(path)}
        return frozenset(test for test in self.tests if test in reached or _beneath_any(test, conftest_dirs))


def build_reach_index(repo: TreeReader, commit: str, parts: PartCache, now: datetime) -> ReachIndex:
    """The reverse-import index of *commit*, its graph built over *parts*."""
    graph = build_graph(commit, repo, parts, now=now)
    importers: dict[str, set[str]] = {}
    for path, graph_file in graph.files.items():
        for loaded in set(files_loaded_by(graph, path, _reach_imports(graph_file.model))) - {path}:
            importers.setdefault(loaded, set()).add(path)
    return ReachIndex(
        commit=commit,
        built_at=now,
        tests=frozenset(path for path in graph.files if is_collectable_test_file(path)),
        files=frozenset(graph.files),
        importers={path: frozenset(sources) for path, sources in importers.items()},
    )


def index_dir(project_root: Path) -> Path:
    return orchestrator_data_dir(project_root) / _INDEX_DIR_NAME


def write_index(project_root: Path, index: ReachIndex) -> Path:
    """Store *index* atomically, named so that name order is build order; returns its file."""
    _refuse_on_loop_thread('write_index')
    stamp = index.built_at.astimezone(UTC).strftime('%Y%m%dT%H%M%S%fZ')
    path = index_dir(project_root) / f'{stamp}-{index.commit}{_INDEX_SUFFIX}'
    atomic_write_text(path, json.dumps(_encoded(index), separators=(',', ':')), mkdir=True)
    return path


def latest_index(project_root: Path) -> ReachIndex | None:
    """The most recently built stored index; None when there is none or it cannot be read."""
    _refuse_on_loop_thread('latest_index')
    newest = max(_index_files(project_root), default=None)
    return None if newest is None else read_index(newest)


def read_index(path: Path) -> ReachIndex | None:
    """The index stored at *path*; None, with a warning naming the file, when it cannot be read."""
    _refuse_on_loop_thread('read_index')
    try:
        return _decoded(json.loads(path.read_text()))
    except (OSError, ValueError, KeyError, TypeError, IndexError, ReachIndexError) as exc:
        logger.warning('task_selector_reach: cannot read the index at %s: %s: %s', path, type(exc).__name__, exc)
        return None


def prune(project_root: Path, *, keep: int) -> int:
    """Delete all but the *keep* most recently built indexes; returns how many were deleted."""
    _refuse_on_loop_thread('prune')
    stored = sorted(_index_files(project_root))
    stale = stored[: max(0, len(stored) - keep)]
    for path in stale:
        path.unlink(missing_ok=True)
    return len(stale)


def _reach_imports(source: SourceModel) -> Iterator[ImportBinding | StarImport]:
    yield from runtime_imports(source)
    for function in source.functions.values():
        for binding, _rest in function.local_imports:
            if not binding.type_checking:
                yield binding


def _reverse_closure(importers: Mapping[str, frozenset[str]], start: Iterable[str]) -> set[str]:
    reached = set(start)
    pending = sorted(reached)
    while pending:
        for importer in importers.get(pending.pop(), frozenset()):
            if importer not in reached:
                reached.add(importer)
                pending.append(importer)
    return reached


def _beneath_any(path: str, directories: Iterable[str]) -> bool:
    return any(directory == '' or path.startswith(f'{directory}/') for directory in directories)


def _index_files(project_root: Path) -> list[Path]:
    directory = index_dir(project_root)
    if not directory.is_dir():
        return []
    return [path for path in directory.iterdir() if path.suffix == _INDEX_SUFFIX and path.is_file()]


def _encoded(index: ReachIndex) -> dict[str, Any]:
    files = sorted(index.files)
    position = {path: number for number, path in enumerate(files)}
    return {
        'format': INDEX_FORMAT,
        'commit': index.commit,
        'built_at': index.built_at.astimezone(UTC).isoformat(),
        'files': files,
        'tests': sorted(position[path] for path in index.tests),
        'importers': [
            [position[path], sorted(position[source] for source in sources)]
            for path, sources in sorted(index.importers.items())
        ],
    }


def _decoded(document: Mapping[str, Any]) -> ReachIndex:
    if document['format'] != INDEX_FORMAT:
        raise ValueError(f'index format {document["format"]!r} is not {INDEX_FORMAT}')
    files = document['files']
    return ReachIndex(
        commit=document['commit'],
        built_at=datetime.fromisoformat(document['built_at']),
        tests=frozenset(files[number] for number in document['tests']),
        files=frozenset(files),
        importers={files[path]: frozenset(files[source] for source in sources) for path, sources in document['importers']},
    )


def _refuse_on_loop_thread(what: str) -> None:
    """INV-8: the index is built and read off the event loop."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return
    raise ReachIndexError(f'{what} called on an event-loop thread (INV-8): run it in a worker thread')
