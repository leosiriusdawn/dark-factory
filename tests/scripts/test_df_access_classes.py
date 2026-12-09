"""The access classification table (``df_access_classes``): A7.3 of plans/verify-result-cache-prd-a7-per-test.md.

Pure values throughout: the layout below is a fake checkout that exists on no
filesystem, and the classifier never looks at one.
"""
from __future__ import annotations

from pathlib import PurePosixPath

import pytest

from df_access_classes import (
    Connection,
    Layout,
    PathAccess,
    PathAccessKind,
    ProcessTree,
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
