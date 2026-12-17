"""The UsageGate's public test seam (S20 ι).

``UsageGate.account_snapshot()`` reads every account's state as frozen copies,
and ``UsageGate.reopen_expired_caps(now=...)`` is the clock's public edge out of
CAPPED. ``shared.testing.drive_to`` puts an account in a chosen phase through
those and the gate's other public calls, never by writing ``phase``.

Every gate here is real (``_usage_gate_test_helpers.make_gate``: reset-wait off,
``_run_probe`` stubbed), and its state moves only through public calls.
"""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from _usage_gate_test_helpers import SCOPE, make_gate

from shared.account_state import AccountPhase, AccountSnapshot
from shared.cli_result import AgentResult

_MONTHS = ('Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec')


def _future_minute(hours: int = 2) -> datetime:
    """A whole-minute UTC instant *hours* from now."""
    return (datetime.now(UTC) + timedelta(hours=hours)).replace(second=0, microsecond=0)


def _cap_banner(resets_at: datetime | None) -> str:
    """The CLI's cap banner, naming *resets_at* in its dated form when given."""
    banner = "You've hit your usage limit"
    if resets_at is None:
        return banner
    hour = resets_at.hour % 12 or 12
    meridiem = 'AM' if resets_at.hour < 12 else 'PM'
    return (
        f'{banner} · resets {_MONTHS[resets_at.month - 1]} {resets_at.day}, '
        f'{hour}:{resets_at.minute:02d}{meridiem} (UTC)'
    )


def _cap_result(resets_at: datetime | None = None) -> AgentResult:
    return AgentResult(success=False, output='', stderr=_cap_banner(resets_at))


class TestAccountSnapshot:
    def test_fresh_gate_reads_every_account_available_in_roster_order(self) -> None:
        gate = make_gate(['a', 'b'])

        snapshots = gate.account_snapshot()

        assert isinstance(snapshots, tuple)
        assert all(isinstance(s, AccountSnapshot) for s in snapshots)
        assert tuple(s.name for s in snapshots) == gate.account_names == ('a', 'b')
        for snap in snapshots:
            assert snap.phase is AccountPhase.AVAILABLE
            assert snap.resets_at is None
            assert snap.near_cap is False
            assert dict(snap.scope_caps) == {}

    async def test_a_snapshot_is_a_copy_taken_when_asked(self) -> None:
        gate = make_gate(['a', 'b'])
        reset = _future_minute()
        before = gate.account_snapshot()

        async with gate.invoke_slot() as slot:
            slot.observe(_cap_result(reset))

        after = gate.account_snapshot()
        assert after[0].name == 'a'
        assert after[0].phase is AccountPhase.CAPPED
        assert after[0].resets_at == reset
        assert after[1].phase is AccountPhase.AVAILABLE
        assert before[0].phase is AccountPhase.AVAILABLE
        assert before[0].resets_at is None

    def test_a_snapshot_field_cannot_be_reassigned(self) -> None:
        snap = make_gate(['a']).account_snapshot()[0]

        with pytest.raises(dataclasses.FrozenInstanceError):
            cast(Any, snap).phase = AccountPhase.CAPPED

    async def test_scope_caps_are_read_only_copies(self) -> None:
        gate = make_gate(['a', 'b'], scoped_cap_models=[SCOPE])

        async with gate.invoke_slot(model=SCOPE) as slot:
            slot.observe(_cap_result())

        snap = gate.account_snapshot()[0]
        assert snap.phase is AccountPhase.AVAILABLE
        assert snap.scope_caps[SCOPE].capped is True
        with pytest.raises(TypeError):
            cast(Any, snap.scope_caps)[SCOPE] = dataclasses.replace(snap.scope_caps[SCOPE])

        copy = snap.scope_caps[SCOPE]
        copy.near_cap = True

        assert gate.account_snapshot()[0].scope_caps[SCOPE].near_cap is False
