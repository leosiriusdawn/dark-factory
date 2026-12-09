"""How one access made by a test, a module's loading or a traced child is classified.

This is the table of A7.3 in plans/verify-result-cache-prd-a7-per-test.md, kept in its own root module
so every observer reads the same one. Stage 1 only records the class; "keyable" names what stage 2
could key the access by. Classification is pure and lexical: it reads no file and resolves no symlink.
"""
from __future__ import annotations

import enum
from dataclasses import dataclass
from functools import cached_property
from pathlib import PurePosixPath
from typing import TypeAlias

_PORT_RANGE = range(0, 65536)


class AccessClass(enum.StrEnum):
    KEYABLE_BY_CONTENT = 'keyable-by-content'
    KEYABLE_BY_PRESENCE = 'keyable-by-presence'
    KEYABLE_BY_NAMES = 'keyable-by-names'
    KEYABLE_BY_GITLINK = 'keyable-by-gitlink'
    IGNORED = 'ignored'
    NOT_AN_INPUT = 'not-an-input'
    DEFECT = 'defect'


class PathAccessKind(enum.StrEnum):
    READ = 'read'
    """Opened for reading, or executed."""
    LISTING = 'listing'
    """Its entries listed."""
    PROBE = 'probe'
    """Its existence or metadata asked, without its content."""


def _require_plain_path(field: str, path: PurePosixPath, *, absolute: bool = True) -> None:
    if path.is_absolute() != absolute or '..' in path.parts:
        shape = 'an absolute' if absolute else 'a repo-relative'
        raise ValueError(f"{field} must be {shape} path without '..', got {str(path)!r}")


def _require_port(field: str, port: int) -> None:
    if port not in _PORT_RANGE:
        raise ValueError(f'{field} must lie in 0..65535, got {port}')


@dataclass(frozen=True)
class PathAccess:
    path: PurePosixPath
    kind: PathAccessKind
    found: bool

    def __post_init__(self) -> None:
        _require_plain_path('path', self.path)


@dataclass(frozen=True)
class Connection:
    host: str
    port: int

    def __post_init__(self) -> None:
        if not self.host:
            raise ValueError('host must not be empty')
        _require_port('port', self.port)


@dataclass(frozen=True)
class UnixSocket:
    path: PurePosixPath | None
    """``None`` for an abstract or unnamed address."""

    def __post_init__(self) -> None:
        if self.path is not None:
            _require_plain_path('path', self.path)


Access: TypeAlias = PathAccess | Connection | UnixSocket


class TreeEntry(enum.Enum):
    FILE = enum.auto()
    DIRECTORY = enum.auto()
    SUBMODULE = enum.auto()
    UNTRACKED = enum.auto()


@dataclass(frozen=True)
class TrackedTree:
    """What the checkout tracks, as repo-relative paths: its files and its submodules' gitlinks."""

    files: frozenset[PurePosixPath]
    gitlinks: frozenset[PurePosixPath]

    def __post_init__(self) -> None:
        for field, paths in (('files', self.files), ('gitlinks', self.gitlinks)):
            for path in sorted(paths):
                _require_plain_path(field, path, absolute=False)
        both = sorted(self.files & self.gitlinks)
        if both:
            raise ValueError(f'gitlinks must not also be files, got {[str(path) for path in both]}')

    @cached_property
    def _directories(self) -> frozenset[PurePosixPath]:
        tracked = self.files | self.gitlinks
        return frozenset({PurePosixPath('.')}.union(*(path.parents for path in tracked)))

    def entry(self, repo_path: PurePosixPath) -> TreeEntry:
        """A directory is tracked when something tracked lies beneath it; the top directory always is."""
        _require_plain_path('repo_path', repo_path, absolute=False)
        if not self.gitlinks.isdisjoint((repo_path, *repo_path.parents)):
            return TreeEntry.SUBMODULE
        if repo_path in self.files:
            return TreeEntry.FILE
        if repo_path in self._directories:
            return TreeEntry.DIRECTORY
        return TreeEntry.UNTRACKED


@dataclass(frozen=True)
class Layout:
    """Where things are, constant for a whole session."""

    root: PurePosixPath
    tree: TrackedTree
    toolchain_roots: tuple[PurePosixPath, ...]
    test_temp: PurePosixPath
    system_temp: PurePosixPath

    def __post_init__(self) -> None:
        _require_plain_path('root', self.root)
        for toolchain_root in self.toolchain_roots:
            _require_plain_path('toolchain_roots', toolchain_root)
        _require_plain_path('test_temp', self.test_temp)
        _require_plain_path('system_temp', self.system_temp)


@dataclass(frozen=True)
class ProcessTree:
    """What one test's process tree, or one traced child, was given or did itself."""

    bound_ports: frozenset[int]
    oldpwd: PurePosixPath | None

    def __post_init__(self) -> None:
        for port in sorted(self.bound_ports):
            _require_port('bound_ports', port)
        if self.oldpwd is not None:
            _require_plain_path('oldpwd', self.oldpwd)
