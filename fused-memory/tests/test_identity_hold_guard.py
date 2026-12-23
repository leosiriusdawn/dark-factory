"""The suite never binds a production identity hold: conftest's autouse namespace and the bind guard."""

from __future__ import annotations

import contextlib
import os
import re
from pathlib import Path

import pytest
from _identity_hold_guard import ProductionIdentityHoldBound, guarding_production_holds

from fused_memory.backends.identity_holds import (
    PRODUCTION_NAMESPACE,
    default_namespace,
    find_holder,
    hold_name,
    try_hold,
)


def test_a_test_runs_in_its_own_namespace() -> None:
    namespace = default_namespace()
    assert namespace.startswith(f'fmtest-{os.getpid()}-')
    assert namespace != PRODUCTION_NAMESPACE


def test_a_production_bind_is_aborted_and_recorded() -> None:
    name = hold_name(PRODUCTION_NAMESPACE, 'g')
    with (
        guarding_production_holds() as record,
        pytest.raises(ProductionIdentityHoldBound, match=re.escape(name)) as caught,
    ):
        try_hold(name)
    assert caught.value.address == name
    holder = find_holder(name)
    assert holder is None or holder.pid != os.getpid()
    assert record == [name]


def _open_sockets() -> int:
    """Sockets among this process's fds; the listing's own fd is gone by the time it is read."""
    targets = []
    for fd in os.listdir('/proc/self/fd'):
        with contextlib.suppress(FileNotFoundError):
            targets.append(os.readlink(f'/proc/self/fd/{fd}'))
    return sum(1 for target in targets if target.startswith('socket:'))


def test_an_aborted_production_bind_leaves_no_socket_open() -> None:
    before = _open_sockets()
    with guarding_production_holds(), pytest.raises(ProductionIdentityHoldBound) as caught:
        try_hold(hold_name(PRODUCTION_NAMESPACE, 'g'))

    assert _open_sockets() == before
    assert caught.value.address == hold_name(PRODUCTION_NAMESPACE, 'g')


def test_a_test_namespace_bind_succeeds_and_records_nothing() -> None:
    with guarding_production_holds() as record:
        hold = try_hold(hold_name(default_namespace(), 'g'))
        assert hold is not None
        hold.release()
    assert record == []


def test_an_inner_guard_keeps_its_records_from_the_outer_guard() -> None:
    with guarding_production_holds() as outer:
        with guarding_production_holds() as inner, pytest.raises(ProductionIdentityHoldBound):
            try_hold(hold_name(PRODUCTION_NAMESPACE, 'g'))
        assert inner == [hold_name(PRODUCTION_NAMESPACE, 'g')]
    assert outer == []


def test_other_audit_events_are_ignored(tmp_path: Path) -> None:
    with guarding_production_holds() as record:
        (tmp_path / 'f').write_text('x')
        assert (tmp_path / 'f').read_text() == 'x'
    assert record == []
