"""Tests for fused_memory.backends.identity_holds: names, namespaces, holds and holder lookup."""

from __future__ import annotations

import os
import uuid
from collections.abc import Iterator

import pytest

from fused_memory.backends import identity_holds
from fused_memory.backends.identity_holds import (
    PRODUCTION_NAMESPACE,
    default_namespace,
    hold_name,
    scoped_namespace,
)

pytestmark = [pytest.mark.medium]

_MAX_NAME_BYTES = 107


@pytest.fixture(autouse=True)
def namespace() -> Iterator[str]:
    ns = f'fmtest-{os.getpid()}-{uuid.uuid4().hex[:8]}'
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
