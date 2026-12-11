"""Tests for fused_memory.backends.identity_holds: names, namespaces, holds and holder lookup."""

from __future__ import annotations

import errno
import os
import socket
import subprocess
from collections.abc import Iterator

import pytest
from _identity_hold_children import (
    finish,
    fresh_test_namespace,
    holding,
    read_line,
    reap,
    spawn_python,
)
from shared.proc_group import pid_running

from fused_memory.backends import identity_holds
from fused_memory.backends.identity_holds import (
    PRODUCTION_NAMESPACE,
    Hold,
    default_namespace,
    find_holder,
    held_names,
    hold_name,
    scoped_namespace,
    try_hold,
)

pytestmark = [pytest.mark.medium]

_MAX_NAME_BYTES = 107


@pytest.fixture(autouse=True)
def namespace() -> Iterator[str]:
    ns = fresh_test_namespace()
    with identity_holds.scoped_namespace(ns):
        yield ns


def _group_for_verbatim_bytes(namespace: str, total: int) -> str:
    prefix_bytes = len(f'{namespace}:identity:'.encode())
    return 'g' * (total - prefix_bytes)


def test_hold_name_is_namespace_identity_group(namespace: str) -> None:
    assert hold_name(namespace, 'dark_factory') == f'{namespace}:identity:dark_factory'


def test_a_name_of_exactly_the_capacity_comes_back_verbatim(namespace: str) -> None:
    group = _group_for_verbatim_bytes(namespace, _MAX_NAME_BYTES)
    name = hold_name(namespace, group)
    assert name == f'{namespace}:identity:{group}'
    assert len(name.encode()) == _MAX_NAME_BYTES


def test_an_over_long_name_comes_back_as_a_namespaced_digest(namespace: str) -> None:
    group = _group_for_verbatim_bytes(namespace, _MAX_NAME_BYTES + 1)
    name = hold_name(namespace, group)
    assert name.startswith(f'{namespace}:identity-digest:')
    assert len(name.encode()) <= _MAX_NAME_BYTES
    assert hold_name(namespace, group) == name
    assert len(hold_name(namespace, group + 'x' * 50)) == len(name)


def test_over_long_groups_sharing_a_prefix_get_distinct_digests(namespace: str) -> None:
    shared = _group_for_verbatim_bytes(namespace, _MAX_NAME_BYTES)
    assert hold_name(namespace, shared + 'a') != hold_name(namespace, shared + 'b')


@pytest.mark.parametrize('group', ['a\nb', 'a\x00b'])
def test_a_non_printable_group_comes_back_as_a_digest(namespace: str, group: str) -> None:
    assert hold_name(namespace, group).startswith(f'{namespace}:identity-digest:')


@pytest.mark.parametrize(
    ('ns', 'group', 'offending'),
    [
        ('', 'g', "''"),
        ('ok-ns', '', "''"),
        ('bad:ns', 'g', 'bad:ns'),
        ('n' * 33, 'g', 'n' * 33),
        ('bad\nns', 'g', 'bad\\nns'),
    ],
)
def test_hold_name_rejects_an_invalid_namespace_or_group(ns: str, group: str, offending: str) -> None:
    with pytest.raises(ValueError) as raised:
        hold_name(ns, group)
    assert offending in str(raised.value)


def test_scoped_namespace_nests_and_restores(namespace: str) -> None:
    assert default_namespace() == namespace
    with scoped_namespace(f'{namespace}-2'):
        assert default_namespace() == f'{namespace}-2'
    assert default_namespace() == namespace
    with pytest.raises(LookupError), scoped_namespace(f'{namespace}-3'):
        raise LookupError
    assert default_namespace() == namespace


def test_scoped_namespace_refuses_production(namespace: str) -> None:
    with pytest.raises(ValueError, match='fused-memory'), scoped_namespace(PRODUCTION_NAMESPACE):
        pass
    assert default_namespace() == namespace


def test_scoped_namespace_refuses_an_invalid_namespace(namespace: str) -> None:
    with pytest.raises(ValueError, match='bad:ns'), scoped_namespace('bad:ns'):
        pass
    assert default_namespace() == namespace


def test_try_hold_holds_once_and_release_frees_it(namespace: str) -> None:
    name = hold_name(namespace, 'g')
    hold = try_hold(name)
    assert hold is not None
    assert hold.name == name
    try:
        assert try_hold(name) is None
    finally:
        hold.release()
    again = try_hold(name)
    assert again is not None
    again.release()
    again.release()


def test_try_hold_binds_a_name_of_exactly_the_capacity(namespace: str) -> None:
    name = hold_name(namespace, _group_for_verbatim_bytes(namespace, _MAX_NAME_BYTES))
    hold = try_hold(name)
    assert hold is not None
    hold.release()


@pytest.mark.parametrize('name', ['n' * (_MAX_NAME_BYTES + 1), 'ns:identity:a\nb'])
def test_try_hold_rejects_a_name_hold_name_cannot_produce(name: str) -> None:
    with pytest.raises(ValueError):
        try_hold(name)


_EMFILE_BODY = """
import os, resource, sys
from fused_memory.backends.identity_holds import IdentityHoldUnavailable, try_hold
lowest_free = os.open(os.devnull, os.O_RDONLY)
os.close(lowest_free)
_, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (lowest_free, hard))
try:
    try_hold(sys.argv[1])
except IdentityHoldUnavailable as exc:
    print(exc.name, exc.errno, flush=True)
else:
    print('no error', flush=True)
"""


def test_try_hold_raises_unavailable_when_the_host_refuses_a_socket(namespace: str) -> None:
    name = hold_name(namespace, 'g')
    child = spawn_python(_EMFILE_BODY, name, stdin=subprocess.DEVNULL)
    try:
        assert read_line(child) == f'{name} {errno.EMFILE}\n'
    finally:
        finish(child)


@pytest.fixture
def held(namespace: str) -> Iterator[Hold]:
    hold = try_hold(hold_name(namespace, 'g'))
    assert hold is not None
    try:
        yield hold
    finally:
        hold.release()


def test_find_holder_names_this_process_for_its_own_hold(held: Hold) -> None:
    holder = find_holder(held.name)
    assert holder is not None
    assert holder.pid == os.getpid()
    assert len(holder.state) == 1


def test_find_holder_is_none_for_an_unheld_name(namespace: str) -> None:
    assert find_holder(hold_name(namespace, 'unheld')) is None


def test_find_holder_answers_repeatedly_without_connecting(namespace: str) -> None:
    name = hold_name(namespace, 'g')
    with holding(name) as child:
        for _ in range(50):
            holder = find_holder(name)
            assert holder is not None
            assert holder.pid == child.pid
            assert len(holder.state) == 1


def test_find_holder_names_the_new_holder_after_a_rebind(namespace: str) -> None:
    name = hold_name(namespace, 'g')
    with holding(name) as first:
        holder = find_holder(name)
        assert holder is not None
        assert holder.pid == first.pid
        first.kill()
        reap(first)
    with holding(name) as second:
        holder = find_holder(name)
        assert holder is not None
        assert holder.pid == second.pid


def test_held_names_lists_the_namespace_holds_sorted_with_holders(held: Hold, namespace: str) -> None:
    other = hold_name(namespace, 'g2')
    with holding(other) as child:
        listed = held_names(namespace)
    names = [name for name, _ in listed]
    assert names == sorted([held.name, other])
    pids = {name: holder.pid for name, holder in listed if holder is not None}
    assert pids == {held.name: os.getpid(), other: child.pid}


def test_held_names_separates_namespaces(namespace: str) -> None:
    elsewhere = try_hold(hold_name(fresh_test_namespace(), 'g'))
    assert elsewhere is not None
    try:
        assert elsewhere.name not in [name for name, _ in held_names(namespace)]
        assert elsewhere.name in [name for name, _ in held_names(None)]
    finally:
        elsewhere.release()


@pytest.mark.parametrize(
    'suffix',
    [
        '-plain',
        ':other:g',
        ':identity:',
        ':identity-digest:xyz',
        ':identity-digest:' + '0' * 31,
        ':identity-digest:' + '0' * 33,
        ':identity-digest:' + 'G' * 32,
    ],
)
def test_held_names_ignores_a_listening_socket_that_is_no_identity_name(namespace: str, suffix: str) -> None:
    plain_name = f'{namespace}{suffix}'
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as plain:
        plain.bind('\0' + plain_name)
        plain.listen(0)
        assert plain_name not in [name for name, _ in held_names(namespace)]
        assert plain_name not in [name for name, _ in held_names(None)]


def test_held_names_lists_a_digest_name(namespace: str) -> None:
    name = hold_name(namespace, 'g' * (_MAX_NAME_BYTES + 1))
    hold = try_hold(name)
    assert hold is not None
    try:
        assert name in [listed for listed, _ in held_names(namespace)]
    finally:
        hold.release()


def test_a_crashed_holder_releases_its_hold(namespace: str) -> None:
    name = hold_name(namespace, 'g')
    with holding(name) as child:
        child.kill()
        reap(child)
    assert find_holder(name) is None
    assert name not in [listed for listed, _ in held_names(namespace)]
    hold = try_hold(name)
    assert hold is not None
    hold.release()


_SPAWNS_AN_INHERITING_CHILD_BODY = """
import os, subprocess, sys
from fused_memory.backends.identity_holds import try_hold
hold = try_hold(sys.argv[1])
assert hold is not None
grandchild = subprocess.Popen(
    [sys.executable, '-c', 'import sys; sys.stdin.read()'],
    close_fds=False, stdout=subprocess.DEVNULL,
)
print(grandchild.pid, flush=True)
os._exit(0)
"""


def test_a_hold_is_not_inherited_by_a_child_process(namespace: str) -> None:
    name = hold_name(namespace, 'g')
    holder = spawn_python(_SPAWNS_AN_INHERITING_CHILD_BODY, name)
    try:
        grandchild_pid = int(read_line(holder))
        reap(holder)
        assert find_holder(name) is None
        hold = try_hold(name)
        assert hold is not None
        hold.release()
        assert pid_running(grandchild_pid)
    finally:
        finish(holder)
