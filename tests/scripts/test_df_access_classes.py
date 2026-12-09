"""The access classification table (``df_access_classes``): A7.3 of plans/verify-result-cache-prd-a7-per-test.md.

Pure values throughout: the layout below is a fake checkout that exists on no
filesystem, and the classifier never looks at one.
"""
from __future__ import annotations

from pathlib import PurePosixPath

import pytest

import df_access_classes as access_classes
from df_access_classes import (
    Access,
    AccessClass,
    Connection,
    Layout,
    PathAccess,
    PathAccessKind,
    ProcessTree,
    Row,
    TrackedTree,
    TreeEntry,
    UnixSocket,
)

P = PurePosixPath

ROOT = P('/home/u/src/repo')
TREE = TrackedTree(
    files=frozenset({P('README.md'), P('pkg/a.py'), P('pkg/sub/b.py')}),
    gitlinks=frozenset({P('graphiti')}),
)
LAYOUT_FIELDS = {
    'root': ROOT,
    'tree': TREE,
    'toolchain_roots': (ROOT / '.venv', P('/home/u/.local/share/uv/python')),
    'test_temp': P('/tmp/pytest-of-u/basetemp'),
    'system_temp': P('/tmp'),
}


def _refusal_names(excinfo: pytest.ExceptionInfo[ValueError], field: str, value: object) -> None:
    message = str(excinfo.value)
    assert field in message, message
    assert str(value) in message, message


BAD_PATHS = [
    pytest.param(P('relative/x'), id='relative'),
    pytest.param(P('/a/../b'), id='dot-dot'),
]


@pytest.mark.parametrize('bad', BAD_PATHS)
def test_a_path_access_refuses_a_path_that_is_not_absolute_and_plain(bad: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        PathAccess(path=bad, kind=PathAccessKind.READ, found=True)
    _refusal_names(excinfo, 'path', bad)


@pytest.mark.parametrize('bad', BAD_PATHS)
@pytest.mark.parametrize('field', ['root', 'test_temp', 'system_temp'])
def test_a_layout_refuses_a_place_that_is_not_absolute_and_plain(field: str, bad: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        Layout(**{**LAYOUT_FIELDS, field: bad})
    _refusal_names(excinfo, field, bad)


@pytest.mark.parametrize('bad', BAD_PATHS)
def test_a_layout_refuses_a_toolchain_root_that_is_not_absolute_and_plain(bad: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        Layout(**{**LAYOUT_FIELDS, 'toolchain_roots': (ROOT / '.venv', bad)})
    _refusal_names(excinfo, 'toolchain_roots', bad)


def test_a_layout_of_absolute_plain_places_is_built() -> None:
    layout = Layout(**LAYOUT_FIELDS)

    assert layout.root == ROOT
    assert layout.tree is TREE


@pytest.mark.parametrize('bad', BAD_PATHS)
def test_a_unix_socket_refuses_a_path_that_is_not_absolute_and_plain(bad: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        UnixSocket(path=bad)
    _refusal_names(excinfo, 'path', bad)


def test_a_unix_socket_without_a_path_is_an_abstract_or_unnamed_address() -> None:
    assert UnixSocket(path=None).path is None


@pytest.mark.parametrize('bad', BAD_PATHS)
def test_a_process_tree_refuses_an_oldpwd_that_is_not_absolute_and_plain(bad: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        ProcessTree(bound_ports=frozenset(), oldpwd=bad)
    _refusal_names(excinfo, 'oldpwd', bad)


@pytest.mark.parametrize('port', [-1, 65536])
def test_a_connection_refuses_a_port_outside_the_port_range(port: int) -> None:
    with pytest.raises(ValueError) as excinfo:
        Connection(host='127.0.0.1', port=port)
    _refusal_names(excinfo, 'port', port)


def test_a_connection_refuses_an_empty_host() -> None:
    with pytest.raises(ValueError, match='host'):
        Connection(host='', port=80)


@pytest.mark.parametrize('port', [0, 65535])
def test_a_connection_accepts_both_ends_of_the_port_range(port: int) -> None:
    assert Connection(host='::1', port=port).port == port


@pytest.mark.parametrize('field', ['files', 'gitlinks'])
@pytest.mark.parametrize('bad', [P('/abs/x'), P('pkg/../x')], ids=['absolute', 'dot-dot'])
def test_a_tracked_tree_refuses_a_path_that_is_not_repo_relative_and_plain(field: str, bad: PurePosixPath) -> None:
    fields = {'files': frozenset({P('README.md')}), 'gitlinks': frozenset({P('graphiti')})}
    fields[field] = fields[field] | {bad}

    with pytest.raises(ValueError) as excinfo:
        TrackedTree(**fields)
    _refusal_names(excinfo, field, bad)


def test_a_tracked_tree_refuses_a_path_that_is_both_a_file_and_a_gitlink() -> None:
    with pytest.raises(ValueError) as excinfo:
        TrackedTree(files=frozenset({P('graphiti')}), gitlinks=frozenset({P('graphiti')}))
    _refusal_names(excinfo, 'gitlinks', 'graphiti')


ENTRY_TREE = TrackedTree(
    files=frozenset({P('README.md'), P('pkg/a.py'), P('pkg/sub/b.py')}),
    gitlinks=frozenset({P('graphiti'), P('vendor/mem0')}),
)


@pytest.mark.parametrize(
    ('repo_path', 'expected'),
    [
        pytest.param('.', TreeEntry.DIRECTORY, id='the-top-directory-is-tracked'),
        pytest.param('pkg', TreeEntry.DIRECTORY, id='a-directory-holding-files'),
        pytest.param('pkg/sub', TreeEntry.DIRECTORY, id='a-nested-directory'),
        pytest.param('vendor', TreeEntry.DIRECTORY, id='a-directory-holding-only-a-gitlink'),
        pytest.param('README.md', TreeEntry.FILE, id='a-top-level-file'),
        pytest.param('pkg/a.py', TreeEntry.FILE, id='a-nested-file'),
        pytest.param('graphiti', TreeEntry.SUBMODULE, id='the-gitlink-itself'),
        pytest.param('graphiti/x/y.py', TreeEntry.SUBMODULE, id='beneath-a-gitlink'),
        pytest.param('vendor/mem0/z', TreeEntry.SUBMODULE, id='beneath-a-nested-gitlink'),
        pytest.param('data', TreeEntry.UNTRACKED, id='an-untracked-directory'),
        pytest.param('data/x.json', TreeEntry.UNTRACKED, id='beneath-an-untracked-directory'),
        pytest.param('pkg/c.py', TreeEntry.UNTRACKED, id='an-untracked-file-in-a-tracked-directory'),
    ],
)
def test_a_tracked_tree_names_the_entry_at_a_repo_path(repo_path: str, expected: TreeEntry) -> None:
    assert ENTRY_TREE.entry(P(repo_path)) is expected


def test_the_top_directory_is_tracked_even_in_an_empty_tree() -> None:
    empty = TrackedTree(files=frozenset(), gitlinks=frozenset())

    assert empty.entry(P('.')) is TreeEntry.DIRECTORY


LAYOUT = Layout(**LAYOUT_FIELDS)
PROCESS_TREE = ProcessTree(bound_ports=frozenset({8123}), oldpwd=P('/home/u/src/main'))
REPO = str(ROOT)


def _read(path: str, *, found: bool = True) -> PathAccess:
    return PathAccess(path=P(path), kind=PathAccessKind.READ, found=found)


def _listing(path: str, *, found: bool = True) -> PathAccess:
    return PathAccess(path=P(path), kind=PathAccessKind.LISTING, found=found)


def _probe(path: str, *, found: bool = True) -> PathAccess:
    return PathAccess(path=P(path), kind=PathAccessKind.PROBE, found=found)


CHECKOUT_CASES: list[tuple[str, Access, Row, AccessClass]] = [
    ('listing-of-a-tracked-directory', _listing(f'{REPO}/pkg'), Row.TRACKED_DIRECTORY_LISTING, AccessClass.KEYABLE_BY_NAMES),
    ('listing-of-the-top-directory', _listing(REPO), Row.TRACKED_DIRECTORY_LISTING, AccessClass.KEYABLE_BY_NAMES),
    ('listing-of-a-submodule', _listing(f'{REPO}/graphiti'), Row.SUBMODULE, AccessClass.KEYABLE_BY_GITLINK),
    ('read-of-a-submodule', _read(f'{REPO}/graphiti'), Row.SUBMODULE, AccessClass.KEYABLE_BY_GITLINK),
    ('probe-of-a-submodule', _probe(f'{REPO}/graphiti'), Row.SUBMODULE, AccessClass.KEYABLE_BY_GITLINK),
    ('read-beneath-a-submodule', _read(f'{REPO}/graphiti/x/y.py'), Row.SUBMODULE, AccessClass.KEYABLE_BY_GITLINK),
    (
        'read-beneath-a-submodule-found-nothing',
        _read(f'{REPO}/graphiti/x/y.py', found=False),
        Row.SUBMODULE,
        AccessClass.KEYABLE_BY_GITLINK,
    ),
    ('read-of-a-tracked-file', _read(f'{REPO}/pkg/a.py'), Row.TRACKED_FILE, AccessClass.KEYABLE_BY_CONTENT),
    ('probe-of-a-tracked-file', _probe(f'{REPO}/pkg/a.py'), Row.TRACKED_FILE, AccessClass.KEYABLE_BY_CONTENT),
    ('probe-of-a-tracked-directory', _probe(f'{REPO}/pkg/sub'), Row.TRACKED_DIRECTORY, AccessClass.KEYABLE_BY_PRESENCE),
    (
        'probe-of-an-absent-repo-path',
        _probe(f'{REPO}/pkg/c.py', found=False),
        Row.ABSENT_IN_CHECKOUT,
        AccessClass.KEYABLE_BY_PRESENCE,
    ),
    ('listing-of-a-pycache', _listing(f'{REPO}/pkg/__pycache__'), Row.TOOL_CACHE, AccessClass.IGNORED),
    (
        'read-beneath-a-nested-pycache',
        _read(f'{REPO}/pkg/sub/__pycache__/b.cpython-313.pyc'),
        Row.TOOL_CACHE,
        AccessClass.IGNORED,
    ),
    ('read-beneath-the-pytest-cache', _read(f'{REPO}/.pytest_cache/v/cache/nodeids'), Row.TOOL_CACHE, AccessClass.IGNORED),
    ('listing-of-the-ruff-cache', _listing(f'{REPO}/.ruff_cache'), Row.TOOL_CACHE, AccessClass.IGNORED),
    ('probe-beneath-the-hypothesis-store', _probe(f'{REPO}/.hypothesis/examples'), Row.TOOL_CACHE, AccessClass.IGNORED),
    ('probe-of-the-git-entry', _probe(f'{REPO}/.git'), Row.GIT_ENTRY_PROBE, AccessClass.IGNORED),
    ('read-of-git-head', _read(f'{REPO}/.git/HEAD'), Row.GIT_STORE, AccessClass.DEFECT),
    ('read-of-a-git-ref', _read(f'{REPO}/.git/refs/heads/main'), Row.GIT_STORE, AccessClass.DEFECT),
    ('read-of-a-git-object', _read(f'{REPO}/.git/objects/ab/cd'), Row.GIT_STORE, AccessClass.DEFECT),
    ('listing-of-the-git-entry', _listing(f'{REPO}/.git'), Row.GIT_STORE, AccessClass.DEFECT),
    ('read-of-untracked-state', _read(f'{REPO}/data/x.json'), Row.UNTRACKED_STATE, AccessClass.DEFECT),
    ('listing-of-an-untracked-directory', _listing(f'{REPO}/data'), Row.UNTRACKED_STATE, AccessClass.DEFECT),
    (
        'read-in-the-checkout-venv',
        _read(f'{REPO}/.venv/lib/python3.13/site-packages/x.py'),
        Row.TOOLCHAIN,
        AccessClass.IGNORED,
    ),
    (
        'read-in-uv-managed-interpreters',
        _read('/home/u/.local/share/uv/python/cpython-3.13.9-linux-x86_64-gnu/lib/python3.13/os.py'),
        Row.TOOLCHAIN,
        AccessClass.IGNORED,
    ),
]
OUTSIDE_CASES: list[tuple[str, Access, Row, AccessClass]] = [
    ('read-under-the-test-temp', _read('/tmp/pytest-of-u/basetemp/test_x0/f'), Row.SCRATCH, AccessClass.NOT_AN_INPUT),
    ('read-under-the-system-temp', _read('/tmp/other/f'), Row.SCRATCH, AccessClass.NOT_AN_INPUT),
    ('read-of-a-platform-entry', _read('/etc/ld.so.cache'), Row.PLATFORM, AccessClass.IGNORED),
    ('read-beneath-a-platform-entry', _read('/usr/lib/x86_64-linux-gnu/libc.so.6'), Row.PLATFORM, AccessClass.IGNORED),
    ('read-of-a-kernel-pseudo-file', _read('/proc/self/status'), Row.PLATFORM, AccessClass.IGNORED),
    (
        'probe-of-the-name-service-cache-socket-found-nothing',
        _probe('/run/nscd/socket', found=False),
        Row.NAME_SERVICE_CACHE,
        AccessClass.IGNORED,
    ),
    (
        'probe-of-the-name-service-cache-socket-by-its-old-path',
        _probe('/var/run/nscd/socket'),
        Row.NAME_SERVICE_CACHE,
        AccessClass.IGNORED,
    ),
    (
        'probe-on-a-path-search-found-nothing',
        _probe('/home/u/bin/sleep', found=False),
        Row.NOTHING_FOUND_OUTSIDE,
        AccessClass.IGNORED,
    ),
    (
        'read-of-a-user-file-found-nothing',
        _read('/home/u/.gitconfig', found=False),
        Row.NOTHING_FOUND_OUTSIDE,
        AccessClass.IGNORED,
    ),
    ('probe-of-oldpwd', _probe('/home/u/src/main'), Row.OLDPWD_PROBE, AccessClass.IGNORED),
    ('listing-of-oldpwd', _listing('/home/u/src/main'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('probe-of-the-filesystem-root', _probe('/'), Row.PASSED_THROUGH, AccessClass.IGNORED),
    ('probe-of-home', _probe('/home'), Row.PASSED_THROUGH, AccessClass.IGNORED),
    ('probe-of-an-ancestor-of-the-checkout', _probe('/home/u/src'), Row.PASSED_THROUGH, AccessClass.IGNORED),
    ('probe-of-an-ancestor-of-a-toolchain-root', _probe('/home/u/.local/share'), Row.PASSED_THROUGH, AccessClass.IGNORED),
    ('probe-of-etc', _probe('/etc'), Row.PASSED_THROUGH, AccessClass.IGNORED),
    ('probe-of-usr', _probe('/usr'), Row.PASSED_THROUGH, AccessClass.IGNORED),
    ('listing-of-an-ancestor-of-the-checkout', _listing('/home/u'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('probe-of-an-ancestor-of-no-anchor', _probe('/home/u/.cache'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-of-a-user-file', _read('/home/u/.gitconfig'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-in-another-checkout', _read('/home/u/src/other/README.md'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-of-the-systemd-runtime-directory', _read('/run/systemd/system'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-of-the-package-database', _read('/var/lib/dpkg/status'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
]
CONNECTION_CASES: list[tuple[str, Access, Row, AccessClass]] = [
    ('ipv4-loopback-to-a-bound-port', Connection('127.0.0.1', 8123), Row.OWN_LOOPBACK_PORT, AccessClass.NOT_AN_INPUT),
    ('ipv6-loopback-to-a-bound-port', Connection('::1', 8123), Row.OWN_LOOPBACK_PORT, AccessClass.NOT_AN_INPUT),
    ('localhost-to-a-bound-port', Connection('localhost', 8123), Row.OWN_LOOPBACK_PORT, AccessClass.NOT_AN_INPUT),
    (
        'ipv4-mapped-loopback-to-a-bound-port',
        Connection('::ffff:127.0.0.1', 8123),
        Row.OWN_LOOPBACK_PORT,
        AccessClass.NOT_AN_INPUT,
    ),
    ('another-loopback-address-to-a-bound-port', Connection('127.0.0.2', 8123), Row.OWN_LOOPBACK_PORT, AccessClass.NOT_AN_INPUT),
    ('loopback-to-an-unbound-port', Connection('127.0.0.1', 9999), Row.OTHER_CONNECTION, AccessClass.DEFECT),
    ('the-stub-resolver', Connection('127.0.0.53', 53), Row.OTHER_CONNECTION, AccessClass.DEFECT),
    ('a-remote-host', Connection('104.16.212.131', 443), Row.OTHER_CONNECTION, AccessClass.DEFECT),
    ('the-name-service-cache-socket', UnixSocket(P('/run/nscd/socket')), Row.NAME_SERVICE_CACHE, AccessClass.IGNORED),
    (
        'the-name-service-cache-socket-by-its-old-path',
        UnixSocket(P('/var/run/nscd/socket')),
        Row.NAME_SERVICE_CACHE,
        AccessClass.IGNORED,
    ),
    (
        'a-unix-socket-under-the-test-temp',
        UnixSocket(P('/tmp/pytest-of-u/basetemp/test_x0/s.sock')),
        Row.OWN_UNIX_SOCKET,
        AccessClass.NOT_AN_INPUT,
    ),
    ('the-x11-display-socket', UnixSocket(P('/tmp/.X11-unix/X0')), Row.OTHER_CONNECTION, AccessClass.DEFECT),
    ('the-system-bus', UnixSocket(P('/run/dbus/system_bus_socket')), Row.OTHER_CONNECTION, AccessClass.DEFECT),
    ('an-abstract-unix-socket', UnixSocket(None), Row.OTHER_CONNECTION, AccessClass.DEFECT),
]
CASES = CHECKOUT_CASES + OUTSIDE_CASES + CONNECTION_CASES


@pytest.mark.parametrize(
    ('access', 'row', 'access_class'),
    [pytest.param(access, row, access_class, id=case_id) for case_id, access, row, access_class in CASES],
)
def test_an_access_is_classified_by_its_row(access: Access, row: Row, access_class: AccessClass) -> None:
    assert access_classes.classify(access, LAYOUT, PROCESS_TREE) is row
    assert row.access_class is access_class


def test_every_row_has_a_case() -> None:
    covered = {row for _, _, row, _ in CASES}

    assert covered == set(Row), sorted(row.name for row in set(Row) - covered)
