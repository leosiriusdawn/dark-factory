"""B12: one cap-event writer and its resumed dual (S20 ε, D11).

Every account-level ``cap_hit`` row is answered by exactly one ``resumed`` row
when the account leaves CAPPED, whichever exit it takes: the resume probe, the
clock (``resets_at`` passed) or the operator's SIGHUP.  A repeat detection on
an already CAPPED account moves its reset without writing a second
``cap_hit``, and a scoped cap writes a ``cap_hit`` carrying ``scope`` and
never moves the account.

Rows are read from a real ``CostStore``.  The gate writes its events
fire-and-forget, so each read first awaits them through
``UsageGate.flush_events`` BEFORE ``gate.shutdown()``, which cancels pending
writes.
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest
from _usage_gate_test_helpers import SCOPE, make_gate

from shared.account_state import AccountPhase
from shared.cost_store import CostStore
from shared.invocation_outcome import CapHit
from shared.usage_gate import InvokeSlot, UsageGate

pytestmark = pytest.mark.medium

MODEL = SCOPE


def _window() -> tuple[str, str]:
    now = datetime.now(UTC)
    return (now - timedelta(minutes=1)).isoformat(), (now + timedelta(hours=1)).isoformat()


async def _rows_after_writes(
    gate: UsageGate, store: CostStore, window: tuple[str, str],
) -> list[dict]:
    """Await every cost-event write the gate has scheduled, then read the rows."""
    await gate.flush_events()
    return await store.account_events_in_window(*window)


def _of(rows: list[dict], event_type: str, account: str | None = None) -> list[dict]:
    return [
        r for r in rows
        if r['event_type'] == event_type and (account is None or r['account_name'] == account)
    ]


def _report_on(gate: UsageGate, name: str, outcome: CapHit) -> None:
    """Lease exactly *name* and report *outcome* through its slot."""
    others = [a.name for a in gate._accounts if a.name != name]
    lease = gate.try_lease(exclude=others)
    assert lease is not None and lease.name == name
    InvokeSlot(gate, lease).report(outcome)


def _account(gate: UsageGate, name: str):
    return next(a for a in gate._accounts if a.name == name)


@pytest.mark.asyncio
class TestOneCapEventWriterAndItsResumedDual:
    async def test_every_exit_from_capped_writes_one_resumed(self, tmp_path) -> None:
        window = _window()
        async with CostStore(tmp_path / 'runs.db') as store:
            gate = make_gate(['a', 'b', 'c', 'd'], cost_store=store, scoped_cap_models=[MODEL])
            try:
                # 1. an unscoped cap on a, through the slot.
                r1 = datetime.now(UTC) + timedelta(hours=1)
                async with gate.invoke_slot() as slot:
                    assert slot.account_name == 'a'
                    slot.report(CapHit(resets_at=r1, reason='You hit your limit (R1)'))
                assert _account(gate, 'a').phase is AccountPhase.CAPPED

                # 2. a repeat detection on the CAPPED a moves its reset only.
                assert gate.detect_cap_hit(
                    "You've hit your usage limit. Your limit resets in 5h.", '',
                    oauth_token='fake-token-a',
                )
                r2 = _account(gate, 'a').resets_at
                assert r2 is not None and r2 - r1 > timedelta(hours=3)

                # 3. a scoped cap on b leaves b's phase alone.
                async with gate.invoke_slot(scope=MODEL) as slot:
                    assert slot.account_name == 'b'
                    slot.report(CapHit(resets_at=None, reason='scoped limit'))
                assert _account(gate, 'b').phase is AccountPhase.AVAILABLE

                # 4. c leaves CAPPED by the clock.
                _report_on(gate, 'c', CapHit(
                    resets_at=datetime.now(UTC) + timedelta(hours=1), reason='c limit',
                ))
                _account(gate, 'c').resets_at = datetime.now(UTC) - timedelta(seconds=1)
                assert await gate._refresh_capped_accounts() is True
                assert _account(gate, 'c').phase is AccountPhase.PROBING

                # 5. d (reset unknown) and a leave CAPPED by SIGHUP.
                _report_on(gate, 'd', CapHit(resets_at=None, reason='d limit'))
                with patch('shared.usage_gate.load_dotenv'):
                    await gate._on_sighup_async()
                assert _account(gate, 'a').phase is AccountPhase.AVAILABLE
                assert _account(gate, 'd').phase is AccountPhase.AVAILABLE

                rows = await _rows_after_writes(gate, store, window)
            finally:
                await gate.shutdown()

        assert len(_of(rows, 'cap_hit', 'a')) == 1, rows
        [scoped] = _of(rows, 'cap_hit', 'b')
        assert json.loads(scoped['details'])['scope'] == MODEL
        resumed = _of(rows, 'resumed')
        assert sorted(r['account_name'] for r in resumed) == ['a', 'c', 'd'], rows
        assert all(json.loads(r['details'])['label'] for r in resumed)
        assert _of(rows, 'resumed', 'b') == []

        # Pairing: per account, unscoped cap_hit and resumed alternate, each
        # cap_hit answered by exactly one resumed.
        for name in ('a', 'b', 'c', 'd'):
            seq = [
                r['event_type'] for r in rows
                if r['account_name'] == name
                and r['event_type'] in ('cap_hit', 'resumed')
                and 'scope' not in json.loads(r['details'] or '{}')
            ]
            capped = False
            for event in seq:
                assert (event == 'cap_hit') != capped, (name, seq)
                capped = event == 'cap_hit'
            assert not capped, (name, seq)

    async def test_a_confirmed_resume_probe_writes_one_resumed(self, tmp_path) -> None:
        window = _window()
        async with CostStore(tmp_path / 'runs.db') as store:
            gate = make_gate(['a'], cost_store=store)
            try:
                _report_on(gate, 'a', CapHit(resets_at=None, reason='a limit'))
                acct = _account(gate, 'a')
                # make_gate's wait_for_reset=False starts no loop of its own;
                # drive one to a confirmed probe from a reset already passed.
                assert acct.resume_task is None
                acct.resets_at = datetime.now(UTC) - timedelta(seconds=1)

                await gate._account_resume_probe_loop(acct)

                assert acct.phase is AccountPhase.PROBING
                rows = await _rows_after_writes(gate, store, window)
            finally:
                await gate.shutdown()

        [resumed] = _of(rows, 'resumed', 'a')
        assert json.loads(resumed['details']) == {'label': 'probe #1 confirmed'}


class TestFlushEvents:
    async def test_waits_for_a_write_still_in_flight_and_one_it_schedules(self) -> None:
        released = asyncio.Event()
        saved: list[str] = []

        async def save_account_event(**kwargs) -> None:
            if kwargs['event_type'] == 'first':
                await released.wait()
                gate._fire_cost_event('a', 'second', '{}')
            saved.append(kwargs['event_type'])

        store = AsyncMock()
        store.save_account_event = AsyncMock(side_effect=save_account_event)
        gate = make_gate(['a'], cost_store=store)
        try:
            gate._fire_cost_event('a', 'first', '{}')
            flush = asyncio.create_task(gate.flush_events())
            await asyncio.sleep(0)
            assert not flush.done()
            assert saved == []

            released.set()
            await flush

            assert saved == ['first', 'second']
        finally:
            await gate.shutdown()

    async def test_returns_at_once_with_nothing_pending(self) -> None:
        gate = make_gate(['a'], cost_store=None)
        try:
            await gate.flush_events()
        finally:
            await gate.shutdown()
