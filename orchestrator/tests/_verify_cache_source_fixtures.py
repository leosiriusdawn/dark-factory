"""In-memory source trees for the verify cache's source-model and definition-graph tests (task 13307)."""

from __future__ import annotations

import hashlib
import posixpath
import textwrap
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TypeVar

from orchestrator.verify_cache.tree_objects import DirectoryEntry, EntryType, Gitlink, TreeReadError

_V = TypeVar('_V')


def git_blob_id(data: bytes) -> str:
    """The object id `git hash-object` gives *data*."""
    return hashlib.sha1(b'blob %d\0' % len(data) + data).hexdigest()


def dedent_source(text: str) -> bytes:
    return textwrap.dedent(text).encode()


@dataclass(frozen=True)
class MemoryTree:
    """A tree reader over an in-memory listing and its gitlink commits (path -> commit); every blob id asked for is kept
    in `requested`. It answers both definition_graph.TreeReader and report_key.AccessReader."""

    files: Mapping[str, bytes]
    gitlink_commits: Mapping[str, str] = field(default_factory=dict)
    requested: list[str] = field(default_factory=list, compare=False, hash=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'files', MappingProxyType(dict(sorted(self.files.items()))))
        object.__setattr__(self, 'gitlink_commits', MappingProxyType(dict(sorted(self.gitlink_commits.items()))))

    @property
    def tree(self) -> str:
        listing = ''.join(f'{path}\0{git_blob_id(data)}\n' for path, data in self.files.items())
        if self.gitlink_commits:
            listing += ''.join(f'{path}\0gitlink {commit}\n' for path, commit in self.gitlink_commits.items())
        return hashlib.sha1(listing.encode()).hexdigest()

    def tree_entries(self, commit: str) -> Mapping[str, str] | None:
        if commit != self.tree:
            return None
        return {path: git_blob_id(data) for path, data in self.files.items()}

    def blobs(self, ids: Iterable[str]) -> Mapping[str, bytes] | None:
        by_oid = {git_blob_id(data): data for data in self.files.values()}
        wanted = list(ids)
        self.requested.extend(wanted)
        return {oid: by_oid[oid] for oid in wanted if oid in by_oid}

    def keyed_ids(self, tree: str, paths: Iterable[str]) -> Mapping[str, str | None]:
        self._require(tree)
        return {path: self._keyed_id(path) for path in paths}

    def directory_entries(self, tree: str, paths: Iterable[str]) -> Mapping[str, tuple[DirectoryEntry, ...] | None]:
        self._require(tree)
        return {path: self._entries(path) for path in paths}

    def gitlinks(self, tree: str, paths: Iterable[str]) -> Mapping[str, Gitlink | None]:
        self._require(tree)
        return {path: self._gitlink_at(path) for path in paths}

    def edited(self, changes: Mapping[str, bytes | None]) -> MemoryTree:
        """A new tree with each path in *changes* replaced or added, or removed when its value is None."""
        return MemoryTree(_changed(self.files, changes), self.gitlink_commits)

    def with_gitlinks(self, changes: Mapping[str, str | None]) -> MemoryTree:
        """A new tree with each gitlink in *changes* pointed at its commit, or removed when its value is None."""
        return MemoryTree(self.files, _changed(self.gitlink_commits, changes))

    def _require(self, tree: str) -> None:
        if tree != self.tree:
            raise TreeReadError(f'MemoryTree {self.tree} cannot read tree {tree}')

    def _gitlink_at(self, path: str) -> Gitlink | None:
        for prefix in _self_and_ancestors(path):
            if prefix in self.gitlink_commits:
                return Gitlink(prefix, self.gitlink_commits[prefix])
        return None

    def _directories(self) -> set[str]:
        return {directory for path in (*self.files, *self.gitlink_commits) for directory in _ancestors(path)}

    def _keyed_id(self, path: str) -> str | None:
        if self._gitlink_at(path) is not None:
            return None
        if path in self.files:
            return git_blob_id(self.files[path])
        if path not in self._directories():
            return None
        below = sorted((name, oid) for name, oid in self._below(path))
        return hashlib.sha1(repr(('directory', below)).encode()).hexdigest()

    def _below(self, directory: str) -> Iterable[tuple[str, str]]:
        prefix = f'{directory}/' if directory else ''
        for path, data in self.files.items():
            if path.startswith(prefix):
                yield path[len(prefix):], git_blob_id(data)
        for path, commit in self.gitlink_commits.items():
            if path.startswith(prefix):
                yield path[len(prefix):], f'gitlink {commit}'

    def _entries(self, path: str) -> tuple[DirectoryEntry, ...] | None:
        if self._gitlink_at(path) is not None or path not in self._directories():
            return None
        entries = set()
        for relative, _oid in self._below(path):
            name, slash, _rest = relative.partition('/')
            child = f'{path}/{name}' if path else name
            if slash:
                entries.add(DirectoryEntry(name, EntryType.DIRECTORY))
            elif child in self.gitlink_commits:
                entries.add(DirectoryEntry(name, EntryType.SUBMODULE))
            else:
                entries.add(DirectoryEntry(name, EntryType.FILE))
        return tuple(sorted(entries))


def _changed(mapping: Mapping[str, _V], changes: Mapping[str, _V | None]) -> dict[str, _V]:
    changed = dict(mapping)
    for key, value in changes.items():
        if value is None:
            changed.pop(key, None)
        else:
            changed[key] = value
    return changed


def _ancestors(path: str) -> list[str]:
    """The directories enclosing *path*, nearest first, ending with the top directory ''."""
    found = []
    directory = posixpath.dirname(path)
    while directory:
        found.append(directory)
        directory = posixpath.dirname(directory)
    return [*found, '']


def _self_and_ancestors(path: str) -> list[str]:
    return [path, *_ancestors(path)] if path else []
