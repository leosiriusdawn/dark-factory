"""The access classification table (``df_access_classes``): A7.3 of plans/verify-result-cache-prd-a7-per-test.md.

The classification cases use pure values: a fake checkout that exists on no
filesystem, which the classifier never looks at. The platform list's governance
tests read the live ratification table and this module's own source.
"""
from __future__ import annotations

from pathlib import Path, PurePosixPath

import exception_register
import governed_list_agreement
import pytest
from shared.governed_exceptions import Policy, governed_exceptions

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
    tracked_tree_from_ls_files,
)

pytestmark = pytest.mark.whole_tree_guard

P = PurePosixPath
REPO_ROOT = Path(__file__).parents[2]

ROOT = P('/home/u/src/repo')
TREE = TrackedTree(
    files=frozenset({P('README.md'), P('pkg/a.py'), P('pkg/sub/b.py')}),
    gitlinks=frozenset({P('graphiti')}),
)
LAYOUT_FIELDS = {
    'root': ROOT,
    'git_common_dir': ROOT / '.git',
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
@pytest.mark.parametrize('field', ['root', 'git_common_dir', 'test_temp', 'system_temp'])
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


@pytest.mark.parametrize(
    'toolchain_root',
    [
        pytest.param(ROOT, id='at-the-checkout-root'),
        pytest.param(P('/home/u/src'), id='above-the-checkout-root'),
        pytest.param(P('/'), id='the-filesystem-root'),
        pytest.param(P('/usr'), id='above-platform-entries-as-a-system-interpreter-prefix-is'),
        pytest.param(P('/usr/lib'), id='at-a-platform-entry'),
        pytest.param(P('/usr/local'), id='at-usr-local-ruled-off-the-platform-list'),
        pytest.param(P('/etc/gitconfig'), id='at-git-system-configuration-ruled-off-the-platform-list'),
    ],
)
def test_a_layout_refuses_a_toolchain_root_that_would_hide_a_place_of_another_row(toolchain_root: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        Layout(**{**LAYOUT_FIELDS, 'toolchain_roots': (ROOT / '.venv', toolchain_root)})
    _refusal_names(excinfo, 'toolchain_roots', toolchain_root)


def test_a_layout_refuses_a_toolchain_root_at_or_above_a_linked_worktree_git_store() -> None:
    main = P('/home/u/src/main')
    with pytest.raises(ValueError) as excinfo:
        Layout(**{**LAYOUT_FIELDS, 'git_common_dir': main / '.git', 'toolchain_roots': (main,)})
    _refusal_names(excinfo, 'toolchain_roots', main)


@pytest.mark.parametrize('git_common_dir', [ROOT, P('/home/u/src')], ids=['at-the-checkout-root', 'above-the-checkout-root'])
def test_a_layout_refuses_a_git_common_dir_at_or_above_the_checkout_root(git_common_dir: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        Layout(**{**LAYOUT_FIELDS, 'git_common_dir': git_common_dir})
    _refusal_names(excinfo, 'git_common_dir', git_common_dir)


@pytest.mark.parametrize(
    'toolchain_root',
    [
        pytest.param(P('/usr/lib/python3.13'), id='below-a-platform-entry'),
        pytest.param(P('/usr/local/lib/python3.12'), id='below-usr-local'),
    ],
)
def test_a_layout_accepts_a_toolchain_root_below_a_listed_place(toolchain_root: PurePosixPath) -> None:
    assert Layout(**{**LAYOUT_FIELDS, 'toolchain_roots': (toolchain_root,)}).toolchain_roots == (toolchain_root,)


@pytest.mark.parametrize('test_temp', [ROOT, ROOT / '.pytest-tmp'], ids=['at-the-checkout-root', 'inside-the-checkout'])
def test_a_layout_refuses_a_test_temp_at_or_below_the_checkout_root(test_temp: PurePosixPath) -> None:
    with pytest.raises(ValueError) as excinfo:
        Layout(**{**LAYOUT_FIELDS, 'test_temp': test_temp})
    _refusal_names(excinfo, 'test_temp', test_temp)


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
        pytest.param('graphiti-notes', TreeEntry.UNTRACKED, id='beside-a-gitlink-sharing-its-name-prefix'),
        pytest.param('graphiti-notes/x', TreeEntry.UNTRACKED, id='beneath-a-sibling-of-a-gitlink-sharing-its-name-prefix'),
        pytest.param('vendor/mem0/z', TreeEntry.SUBMODULE, id='beneath-a-nested-gitlink'),
        pytest.param('data', TreeEntry.UNTRACKED, id='an-untracked-directory'),
        pytest.param('data/x.json', TreeEntry.UNTRACKED, id='beneath-an-untracked-directory'),
        pytest.param('pkg/c.py', TreeEntry.UNTRACKED, id='an-untracked-file-in-a-tracked-directory'),
        pytest.param('pkg/a.py/x', TreeEntry.UNTRACKED, id='beneath-a-file'),
        pytest.param('pkg2/a.py', TreeEntry.UNTRACKED, id='beside-a-tracked-directory-sharing-its-name-prefix'),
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
    ('probe-of-the-top-directory', _probe(REPO), Row.TRACKED_DIRECTORY, AccessClass.KEYABLE_BY_PRESENCE),
    (
        'read-beside-a-submodule-sharing-its-name-prefix',
        _read(f'{REPO}/graphiti-notes/x'),
        Row.UNTRACKED_STATE,
        AccessClass.DEFECT,
    ),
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
    ('read-of-gitignore-beside-the-git-entry', _read(f'{REPO}/.gitignore'), Row.UNTRACKED_STATE, AccessClass.DEFECT),
    ('read-beneath-dot-github-beside-the-git-entry', _read(f'{REPO}/.github/x'), Row.UNTRACKED_STATE, AccessClass.DEFECT),
    ('read-of-untracked-state', _read(f'{REPO}/data/x.json'), Row.UNTRACKED_STATE, AccessClass.DEFECT),
    ('listing-of-an-untracked-directory', _listing(f'{REPO}/data'), Row.UNTRACKED_STATE, AccessClass.DEFECT),
    (
        'read-in-the-checkout-venv',
        _read(f'{REPO}/.venv/lib/python3.13/site-packages/x.py'),
        Row.TOOLCHAIN,
        AccessClass.IGNORED,
    ),
    (
        'read-beside-the-checkout-venv-sharing-its-name-prefix',
        _read(f'{REPO}/.venv-old/x.py'),
        Row.UNTRACKED_STATE,
        AccessClass.DEFECT,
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
    ('listing-of-the-filesystem-root', _listing('/'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('probe-of-two-slashes-which-is-not-the-root', _probe('//'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-under-two-leading-slashes-is-in-no-temp', _read('//tmp/other/f'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-under-two-leading-slashes-is-in-no-checkout', _read(f'/{REPO}/pkg/a.py'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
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
    (
        'read-beside-the-checkout-sharing-its-name-prefix',
        _read('/home/u/src/repository/x'),
        Row.UNLISTED_OUTSIDE_PATH,
        AccessClass.DEFECT,
    ),
    (
        'read-beside-a-platform-entry-sharing-its-name-prefix',
        _read('/usr/libexec/x'),
        Row.UNLISTED_OUTSIDE_PATH,
        AccessClass.DEFECT,
    ),
    (
        'read-beside-a-toolchain-root-sharing-its-name-prefix',
        _read('/home/u/.local/share/uv/python-old/os.py'),
        Row.UNLISTED_OUTSIDE_PATH,
        AccessClass.DEFECT,
    ),
    ('read-beside-lib-sharing-its-name-prefix', _read('/lib32/x'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    ('read-beside-the-system-temp-sharing-its-name-prefix', _read('/tmpx/f'), Row.UNLISTED_OUTSIDE_PATH, AccessClass.DEFECT),
    (
        'probe-of-a-name-prefix-of-the-checkout-that-is-no-ancestor',
        _probe('/home/u/sr'),
        Row.UNLISTED_OUTSIDE_PATH,
        AccessClass.DEFECT,
    ),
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
    (
        'a-unix-socket-beside-the-test-temp-sharing-its-name-prefix',
        UnixSocket(P('/tmp/pytest-of-u/basetemp-other/s.sock')),
        Row.OTHER_CONNECTION,
        AccessClass.DEFECT,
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


@pytest.mark.parametrize(
    'root',
    [
        pytest.param(P('/tmp/pytest-of-u/pytest-7/test_x0/repo'), id='under-the-system-temp'),
        pytest.param(P('/tmp/pytest-of-u/basetemp/test_x0/repo'), id='under-the-test-temp'),
    ],
)
def test_a_fixture_checkout_under_a_temp_keeps_its_rows(root: PurePosixPath) -> None:
    store = root.parent / 'main' / '.git'
    layout = Layout(**{**LAYOUT_FIELDS, 'root': root, 'git_common_dir': store, 'toolchain_roots': (root / '.venv',)})

    assert access_classes.classify(_read(f'{root}/pkg/a.py'), layout, PROCESS_TREE) is Row.TRACKED_FILE
    assert access_classes.classify(_read(f'{root}/data/x.json'), layout, PROCESS_TREE) is Row.UNTRACKED_STATE
    assert access_classes.classify(_read(f'{store}/HEAD'), layout, PROCESS_TREE) is Row.GIT_STORE
    assert access_classes.classify(_read(f'{root.parent}/f'), layout, PROCESS_TREE) is Row.SCRATCH


MAIN_STORE = '/home/u/src/main/.git'
LINKED_LAYOUT = Layout(**{**LAYOUT_FIELDS, 'git_common_dir': P(MAIN_STORE)})


@pytest.mark.parametrize(
    ('access', 'row'),
    [
        pytest.param(_read(f'{MAIN_STORE}/objects/ab/cd'), Row.GIT_STORE, id='an-object-in-the-shared-store'),
        pytest.param(_read(f'{MAIN_STORE}/worktrees/repo/HEAD'), Row.GIT_STORE, id='the-worktree-head'),
        pytest.param(_probe(f'{MAIN_STORE}/refs/heads/x', found=False), Row.GIT_STORE, id='a-ref-found-absent'),
        pytest.param(_read(f'{REPO}/.git'), Row.GIT_STORE, id='the-worktree-git-file'),
        pytest.param(_probe(f'{REPO}/.git'), Row.GIT_ENTRY_PROBE, id='a-probe-of-the-worktree-git-entry'),
        pytest.param(
            _read('/home/u/src/main/.gitignore'), Row.UNLISTED_OUTSIDE_PATH, id='beside-the-store-sharing-its-name-prefix',
        ),
        pytest.param(_read('/home/u/src/main/README.md'), Row.UNLISTED_OUTSIDE_PATH, id='a-file-of-the-main-checkout'),
    ],
)
def test_a_linked_worktree_reaches_the_git_store_in_its_main_checkout(access: Access, row: Row) -> None:
    assert access_classes.classify(access, LINKED_LAYOUT, PROCESS_TREE) is row


PLATFORM_PATHS_LIST = governed_exceptions(
    'df_access_classes.PLATFORM_PATHS',
    'A path outside the checkout that the platform provides, ignored with everything beneath it because the '
    'toolchain covers it (plans/verify-result-cache-prd-a7-per-test.md A7.3).',
    sorted(entry.as_posix() for entry in access_classes.PLATFORM_PATHS),
    dispositions={
        '/bin': Policy('inv12-platform-bin'),
        '/dev': Policy('inv12-platform-dev'),
        '/etc/gai.conf': Policy('inv12-platform-etc-gai-conf'),
        '/etc/gnutls': Policy('inv12-platform-etc-gnutls'),
        '/etc/group': Policy('inv12-platform-etc-group'),
        '/etc/host.conf': Policy('inv12-platform-etc-host-conf'),
        '/etc/hosts': Policy('inv12-platform-etc-hosts'),
        '/etc/ld.so.cache': Policy('inv12-platform-etc-ld-so-cache'),
        '/etc/ld.so.preload': Policy('inv12-platform-etc-ld-so-preload'),
        '/etc/localtime': Policy('inv12-platform-etc-localtime'),
        '/etc/mime.types': Policy('inv12-platform-etc-mime-types'),
        '/etc/nsswitch.conf': Policy('inv12-platform-etc-nsswitch-conf'),
        '/etc/os-release': Policy('inv12-platform-etc-os-release'),
        '/etc/passwd': Policy('inv12-platform-etc-passwd'),
        '/etc/resolv.conf': Policy('inv12-platform-etc-resolv-conf'),
        '/etc/selinux': Policy('inv12-platform-etc-selinux'),
        '/etc/ssl': Policy('inv12-platform-etc-ssl'),
        '/etc/terminfo': Policy('inv12-platform-etc-terminfo'),
        '/lib': Policy('inv12-platform-lib'),
        '/lib64': Policy('inv12-platform-lib64'),
        '/proc': Policy('inv12-platform-proc'),
        '/sbin': Policy('inv12-platform-sbin'),
        '/sys': Policy('inv12-platform-sys'),
        '/usr/bin': Policy('inv12-platform-usr-bin'),
        '/usr/lib': Policy('inv12-platform-usr-lib'),
        '/usr/sbin': Policy('inv12-platform-usr-sbin'),
        '/usr/share': Policy('inv12-platform-usr-share'),
    },
)


def test_the_register_reads_the_declaration_as_it_evaluates() -> None:
    governed_list_agreement.assert_register_reads_as_evaluated(__file__, globals())


def test_every_platform_entry_has_its_ratification_row() -> None:
    table = exception_register.load_ratifications(REPO_ROOT / exception_register.TABLE_PATH)
    ratified = {row.id for row in table}
    policies = [d for d in PLATFORM_PATHS_LIST.overrides.values() if isinstance(d, Policy)]
    missing = sorted(policy.ratified for policy in policies if policy.ratified not in ratified)

    assert len(policies) == len(access_classes.PLATFORM_PATHS)
    assert missing == [], f'no ratification row in {exception_register.TABLE_PATH} for {missing}'


@pytest.mark.parametrize('entry', [pytest.param(entry, id=entry.as_posix()) for entry in access_classes.PLATFORM_PATHS])
def test_every_platform_entry_is_ignored_as_platform(entry: PurePosixPath) -> None:
    assert access_classes.classify(_read(entry.as_posix()), LAYOUT, PROCESS_TREE) is Row.PLATFORM


@pytest.mark.parametrize(
    'path',
    [
        pytest.param('/usr/local/bin/tool', id='usr-local-is-installed-by-hand-tool'),
        pytest.param('/usr/local/lib/python3.12/dist-packages', id='usr-local-is-installed-by-hand-dist-packages'),
        pytest.param('/etc/gitconfig', id='git-system-configuration-is-masked-not-ignored-gitconfig'),
        pytest.param('/etc/gitattributes', id='git-system-configuration-is-masked-not-ignored-gitattributes'),
        pytest.param('/run/systemd/system', id='systemd-runtime-directory-is-a-defect'),
        pytest.param('/var/lib/dpkg/status', id='package-database-is-a-defect'),
        pytest.param('/etc/shadow', id='shadow-password-file-is-on-no-list'),
    ],
)
def test_an_existing_path_off_every_list_is_a_defect(path: str) -> None:
    assert access_classes.classify(_read(path), LAYOUT, PROCESS_TREE) is Row.UNLISTED_OUTSIDE_PATH


def test_a_probe_of_absent_git_system_configuration_is_ignored() -> None:
    access = _probe('/etc/gitconfig', found=False)

    assert access_classes.classify(access, LAYOUT, PROCESS_TREE) is Row.NOTHING_FOUND_OUTSIDE


def test_the_platform_list_is_absolute_sorted_unique_and_flat() -> None:
    entries = access_classes.PLATFORM_PATHS
    nested = [(inner, outer) for inner in entries for outer in entries if inner != outer and inner.is_relative_to(outer)]

    assert all(entry.is_absolute() and '..' not in entry.parts for entry in entries)
    assert list(entries) == sorted(set(entries))
    assert nested == []


class TestTrackedTreeFromLsFiles:
    """``git ls-files -s -z`` output: ``<mode> <object> <stage>\\t<path>`` entries, each ended by NUL."""

    def test_a_gitlink_mode_entry_is_a_gitlink_and_every_other_entry_a_file(self) -> None:
        listing = (
            '100644 ce013625030ba8dba906f756967f9e9ca394464a 0\tREADME.md\0'
            '100755 ce013625030ba8dba906f756967f9e9ca394464a 0\tpkg/run.sh\0'
            '120000 ce013625030ba8dba906f756967f9e9ca394464a 0\tpkg/link\0'
            '160000 4b825dc642cb6eb9a060e54bf8d69288fbee4904 0\tgraphiti\0'
        )

        assert tracked_tree_from_ls_files(listing) == TrackedTree(
            files=frozenset({P('README.md'), P('pkg/run.sh'), P('pkg/link')}),
            gitlinks=frozenset({P('graphiti')}),
        )

    def test_an_empty_listing_is_an_empty_tree(self) -> None:
        assert tracked_tree_from_ls_files('') == TrackedTree(frozenset(), frozenset())

    @pytest.mark.parametrize('entry', [
        '100644 ce013625030ba8dba906f756967f9e9ca394464a 0 README.md',
        '100644 ce013625030ba8dba906f756967f9e9ca394464a\tREADME.md',
        'mode ce013625030ba8dba906f756967f9e9ca394464a 0\tREADME.md',
        '100644 ce013625030ba8dba906f756967f9e9ca394464a x\tREADME.md',
    ], ids=['no-tab', 'no-stage-number', 'mode-not-octal', 'stage-not-a-number'])
    def test_a_malformed_entry_raises_naming_it(self, entry: str) -> None:
        with pytest.raises(ValueError, match='README.md'):
            tracked_tree_from_ls_files(f'{entry}\0')
