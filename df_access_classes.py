"""How one access made by a test, a module's loading or a traced child is classified.

This is the table of A7.3 in plans/verify-result-cache-prd-a7-per-test.md, kept in its own root module
so every observer reads the same one. Stage 1 only records the class; "keyable" names what stage 2
could key the access by. Classification is pure and lexical: it reads no file and resolves no symlink.
"""
from __future__ import annotations

import enum
import ipaddress
import re
from collections.abc import Iterable
from dataclasses import dataclass
from functools import cached_property
from pathlib import PurePosixPath
from typing import NoReturn, TypeAlias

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


def _refuse(field: str, requirement: str, value: object) -> NoReturn:
    raise ValueError(f'{field} must {requirement}, got {value!r}')


def _require_plain_path(field: str, path: PurePosixPath, *, absolute: bool = True) -> None:
    if path.is_absolute() != absolute or '..' in path.parts:
        shape = 'an absolute' if absolute else 'a repo-relative'
        _refuse(field, f"be {shape} path without '..'", str(path))


def _require_covering_none(field: str, path: PurePosixPath, places: Iterable[PurePosixPath]) -> None:
    covered = sorted(str(place) for place in places if place.is_relative_to(path))
    if covered:
        _refuse(field, f'not lie at or above {covered}', str(path))


def _require_port(field: str, port: int) -> None:
    if port not in _PORT_RANGE:
        _refuse(field, 'lie in 0..65535', port)


def enclosing_names(path: str) -> set[str]:
    """The names of *path*, a plain path's text, and of every directory above it: *path* lies at or
    beneath each of them, and beneath no other place."""
    top = '//' if path.startswith('//') else '/' if path.startswith('/') else '.'
    names = {top, path}
    slash = path.find('/', len(top))
    while slash != -1:
        names.add(path[:slash])
        slash = path.find('/', slash + 1)
    return names


def _names(places: Iterable[PurePosixPath]) -> frozenset[str]:
    return frozenset(str(place) for place in places)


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
            _refuse('host', 'not be empty', self.host)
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
            _refuse('gitlinks', 'not also be files', [str(path) for path in both])

    @cached_property
    def _file_names(self) -> frozenset[str]:
        return _names(self.files)

    @cached_property
    def _gitlink_names(self) -> frozenset[str]:
        return _names(self.gitlinks)

    @cached_property
    def _directory_names(self) -> frozenset[str]:
        return frozenset({'.'}.union(*(_names(path.parents) for path in self.files | self.gitlinks)))

    def entry(self, repo_path: PurePosixPath) -> TreeEntry:
        """A directory is tracked when something tracked lies beneath it; the top directory always is."""
        _require_plain_path('repo_path', repo_path, absolute=False)
        return self._entry(str(repo_path), enclosing_names(str(repo_path)))

    def _entry(self, repo_path: str, enclosing: set[str]) -> TreeEntry:
        """entry for a plain path's text, *enclosing* being its enclosing_names."""
        if not enclosing.isdisjoint(self._gitlink_names):
            return TreeEntry.SUBMODULE
        if repo_path in self._file_names:
            return TreeEntry.FILE
        if repo_path in self._directory_names:
            return TreeEntry.DIRECTORY
        return TreeEntry.UNTRACKED


#: The mode git gives a submodule's gitlink, and the stage field of one ``git ls-files -s`` entry.
GITLINK_MODE = '160000'
_INDEX_STAGE = re.compile(r'([0-7]{6}) [0-9a-f]+ [0-3]')


def tracked_tree_from_ls_files(listing: str) -> TrackedTree:
    """The tree that ``git ls-files -s -z`` output lists: each NUL-ended ``<mode> <object>
    <stage>\\t<path>`` entry is a gitlink when its mode is GITLINK_MODE and a file otherwise. An
    entry this does not read whole raises ValueError naming it."""
    files: set[PurePosixPath] = set()
    gitlinks: set[PurePosixPath] = set()
    for entry in listing.split('\0'):
        if not entry:
            continue
        stage, tab, path = entry.partition('\t')
        matched = _INDEX_STAGE.fullmatch(stage)
        if not tab or matched is None:
            _refuse('an ls-files entry', 'read <mode> <object> <stage>\\t<path>', entry)
        (gitlinks if matched.group(1) == GITLINK_MODE else files).add(PurePosixPath(path))
    return TrackedTree(frozenset(files), frozenset(gitlinks))

TOOL_CACHE_NAMES = frozenset({'__pycache__', '.pytest_cache', '.ruff_cache', '.hypothesis'})
NAME_SERVICE_CACHE_SOCKETS = frozenset({PurePosixPath('/run/nscd/socket'), PurePosixPath('/var/run/nscd/socket')})
PLATFORM_PATHS = tuple(
    PurePosixPath(entry)
    for entry in (
        '/bin',
        '/dev',
        '/etc/gai.conf',
        '/etc/gnutls',
        '/etc/group',
        '/etc/host.conf',
        '/etc/hosts',
        '/etc/ld.so.cache',
        '/etc/ld.so.preload',
        '/etc/localtime',
        '/etc/mime.types',
        '/etc/nsswitch.conf',
        '/etc/os-release',
        '/etc/passwd',
        '/etc/resolv.conf',
        '/etc/selinux',
        '/etc/ssl',
        '/etc/terminfo',
        '/lib',
        '/lib64',
        '/proc',
        '/sbin',
        '/sys',
        '/usr/bin',
        '/usr/lib',
        '/usr/sbin',
        '/usr/share',
    )
)
"""The platform's own files, each entry covering itself and everything beneath it; the toolchain covers them."""
OFF_PLATFORM_PATHS = tuple(PurePosixPath(entry) for entry in ('/etc/gitattributes', '/etc/gitconfig', '/usr/local'))
"""Ruled off the platform list: tools installed by hand, and git's system configuration, which is masked rather
than ignored. One that exists is on no list."""
_PLATFORM_NAMES = _names(PLATFORM_PATHS)


@dataclass(frozen=True)
class Layout:
    """Where things are, constant for a whole session.

    No two rows claim one place: no toolchain root lies at or above the checkout root, the git store, a
    platform entry or a path ruled off the platform list; the git store lies neither at nor above the checkout
    root; and the test temp lies outside the checkout. The checkout may lie under either temp, as a fixture
    repository does.
    """

    root: PurePosixPath
    git_common_dir: PurePosixPath
    """``git rev-parse --git-common-dir``, absolute: ``<root>/.git``, or the main checkout's for a linked worktree."""
    tree: TrackedTree
    toolchain_roots: tuple[PurePosixPath, ...]
    test_temp: PurePosixPath
    system_temp: PurePosixPath

    def __post_init__(self) -> None:
        _require_plain_path('root', self.root)
        _require_plain_path('git_common_dir', self.git_common_dir)
        _require_covering_none('git_common_dir', self.git_common_dir, (self.root,))
        for toolchain_root in self.toolchain_roots:
            _require_plain_path('toolchain_roots', toolchain_root)
            hidden = (self.root, self.git_common_dir, *PLATFORM_PATHS, *OFF_PLATFORM_PATHS)
            _require_covering_none('toolchain_roots', toolchain_root, hidden)
        _require_plain_path('test_temp', self.test_temp)
        if self.test_temp.is_relative_to(self.root):
            _refuse('test_temp', f'lie outside the checkout root {str(self.root)!r}', str(self.test_temp))
        _require_plain_path('system_temp', self.system_temp)

    @cached_property
    def _toolchain_names(self) -> frozenset[str]:
        return _names(self.toolchain_roots)

    @cached_property
    def _temp_names(self) -> frozenset[str]:
        return _names((self.test_temp, self.system_temp))

    @cached_property
    def passed_through(self) -> frozenset[PurePosixPath]:
        """Every directory on the way to a known place: a proper ancestor of the root, a toolchain root, a temp
        or a platform entry."""
        places = (self.root, *self.toolchain_roots, self.test_temp, self.system_temp, *PLATFORM_PATHS)
        return frozenset[PurePosixPath]().union(*(place.parents for place in places))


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


class Row(enum.Enum):
    """The table: each row is one kind of access and the class it is given."""

    access_class: AccessClass
    covers: str

    def __init__(self, access_class: AccessClass, covers: str) -> None:
        self.access_class = access_class
        self.covers = covers

    TRACKED_DIRECTORY_LISTING = (
        AccessClass.KEYABLE_BY_NAMES,
        'a listing of a tracked directory, the top directory included',
    )
    SUBMODULE = (AccessClass.KEYABLE_BY_GITLINK, 'a listing, read or probe at or below a submodule')
    TRACKED_FILE = (AccessClass.KEYABLE_BY_CONTENT, 'a read or probe of a tracked file')
    TRACKED_DIRECTORY = (AccessClass.KEYABLE_BY_PRESENCE, 'a read or probe of a tracked directory')
    ABSENT_IN_CHECKOUT = (AccessClass.KEYABLE_BY_PRESENCE, 'an access that found nothing at an untracked repo path')
    TOOL_CACHE = (AccessClass.IGNORED, 'an access in a tool cache inside the checkout')
    GIT_ENTRY_PROBE = (AccessClass.IGNORED, "a probe of the checkout's .git entry")
    UNTRACKED_STATE = (AccessClass.DEFECT, 'untracked state in the checkout')
    GIT_STORE = (
        AccessClass.DEFECT,
        "git's object store, refs or HEAD: the checkout's .git, or the git directory a linked worktree shares",
    )
    TOOLCHAIN = (AccessClass.IGNORED, 'an access at or below a toolchain root, inside the checkout or not')
    SCRATCH = (AccessClass.NOT_AN_INPUT, "an access under the test's temp or the system temp")
    PLATFORM = (AccessClass.IGNORED, 'a platform file from the closed list')
    NAME_SERVICE_CACHE = (AccessClass.IGNORED, "the name-service cache's socket")
    NOTHING_FOUND_OUTSIDE = (AccessClass.IGNORED, 'an access that found nothing outside the checkout')
    OLDPWD_PROBE = (AccessClass.IGNORED, 'a probe of the directory OLDPWD names')
    PASSED_THROUGH = (AccessClass.IGNORED, 'a probe of a directory only passed through on the way to a known place')
    UNLISTED_OUTSIDE_PATH = (
        AccessClass.DEFECT,
        "an existing path outside the checkout on no list: a file of the user or of another checkout, the systemd "
        "runtime directory, the host's package database",
    )
    OWN_LOOPBACK_PORT = (AccessClass.NOT_AN_INPUT, "a connection to a loopback port the test's own process tree bound")
    OWN_UNIX_SOCKET = (AccessClass.NOT_AN_INPUT, "a connection to a unix socket under the test's temp")
    OTHER_CONNECTION = (AccessClass.DEFECT, 'any other connection')


_GIT_ENTRY = '.git'


def classify(access: Access, layout: Layout, process_tree: ProcessTree) -> Row:
    match access:
        case PathAccess():
            return _classify_path(access, layout, process_tree)
        case Connection():
            return _classify_connection(access, process_tree)
        case UnixSocket():
            return _classify_unix_socket(access, layout)
        case _:
            raise TypeError(f'classify takes a PathAccess, Connection or UnixSocket, got {access!r}')


def _classify_path(access: PathAccess, layout: Layout, process_tree: ProcessTree) -> Row:
    path, root = str(access.path), str(layout.root)
    enclosing = enclosing_names(path)
    if not enclosing.isdisjoint(layout._toolchain_names):
        return Row.TOOLCHAIN
    if root in enclosing:
        return _classify_in_checkout(access, path.removeprefix(root).lstrip('/') or '.', layout.tree)
    return _classify_outside(access, enclosing, layout, process_tree)


def _classify_in_checkout(access: PathAccess, repo_path: str, tree: TrackedTree) -> Row:
    enclosing = enclosing_names(repo_path)
    if _GIT_ENTRY in enclosing:
        is_entry_probe = repo_path == _GIT_ENTRY and access.kind is PathAccessKind.PROBE
        return Row.GIT_ENTRY_PROBE if is_entry_probe else Row.GIT_STORE
    if not TOOL_CACHE_NAMES.isdisjoint(repo_path.split('/')):
        return Row.TOOL_CACHE
    match tree._entry(repo_path, enclosing):
        case TreeEntry.SUBMODULE:
            return Row.SUBMODULE
        case TreeEntry.FILE:
            return Row.TRACKED_FILE
        case TreeEntry.DIRECTORY:
            return Row.TRACKED_DIRECTORY_LISTING if access.kind is PathAccessKind.LISTING else Row.TRACKED_DIRECTORY
        case TreeEntry.UNTRACKED:
            return Row.UNTRACKED_STATE if access.found else Row.ABSENT_IN_CHECKOUT


def _classify_outside(
    access: PathAccess, enclosing: set[str], layout: Layout, process_tree: ProcessTree,
) -> Row:
    if str(layout.git_common_dir) in enclosing:
        return Row.GIT_STORE
    if not enclosing.isdisjoint(layout._temp_names):
        return Row.SCRATCH
    if access.path in NAME_SERVICE_CACHE_SOCKETS:
        return Row.NAME_SERVICE_CACHE
    if not enclosing.isdisjoint(_PLATFORM_NAMES):
        return Row.PLATFORM
    if not access.found:
        return Row.NOTHING_FOUND_OUTSIDE
    if access.kind is PathAccessKind.PROBE:
        return _classify_found_probe_outside(access.path, layout, process_tree)
    return Row.UNLISTED_OUTSIDE_PATH


def _classify_found_probe_outside(path: PurePosixPath, layout: Layout, process_tree: ProcessTree) -> Row:
    if path == process_tree.oldpwd:
        return Row.OLDPWD_PROBE
    if path in layout.passed_through:
        return Row.PASSED_THROUGH
    return Row.UNLISTED_OUTSIDE_PATH


def _classify_connection(connection: Connection, process_tree: ProcessTree) -> Row:
    if _is_loopback(connection.host) and connection.port in process_tree.bound_ports:
        return Row.OWN_LOOPBACK_PORT
    return Row.OTHER_CONNECTION


def _is_loopback(host: str) -> bool:
    if host == 'localhost':
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        return address.ipv4_mapped.is_loopback
    return address.is_loopback


def _classify_unix_socket(socket: UnixSocket, layout: Layout) -> Row:
    if socket.path in NAME_SERVICE_CACHE_SOCKETS:
        return Row.NAME_SERVICE_CACHE
    if socket.path is not None and socket.path.is_relative_to(layout.test_temp):
        return Row.OWN_UNIX_SOCKET
    return Row.OTHER_CONNECTION
