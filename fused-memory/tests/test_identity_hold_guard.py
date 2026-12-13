"""The suite never binds a production identity hold: conftest's autouse namespace and the bind guard."""

from __future__ import annotations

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
