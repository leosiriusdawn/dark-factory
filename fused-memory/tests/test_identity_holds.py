"""Tests for fused_memory.backends.identity_holds: names, namespaces, holds and holder lookup."""

from __future__ import annotations

import errno
import subprocess
from collections.abc import Iterator

import pytest
from _identity_hold_children import finish, fresh_test_namespace, read_line, spawn_python

from fused_memory.backends import identity_holds
from fused_memory.backends.identity_holds import (
    PRODUCTION_NAMESPACE,
    default_namespace,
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
