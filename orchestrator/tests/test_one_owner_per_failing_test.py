"""One owner task per red-main failure, whichever filer met it first (task 12715).

The flake ledger, the main-health fix filer and the offline lane share one owner index in
the task store (``orchestrator/src/orchestrator/failing_test_owner.py``).  These tests drive
each filer through its public seam and the REAL
``chronic_flake.py::SchedulerChronicFlakeTaskClient`` over one in-memory task store.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _fake_task_store import FakeTaskStore

from orchestrator.chronic_flake import SchedulerChronicFlakeTaskClient
from orchestrator.failing_test_owner import (
    FAILING_TEST_KEYS,
    FAILING_TEST_SIGHTINGS,
    FailingTest,
    owner_metadata,
)
from orchestrator.flake_ledger import DebtRow, open_debt, read_debt, resolve_debt

PROJECT = 'dark_factory'
T0 = datetime(2026, 12, 2, 9, 0, tzinfo=UTC)
TEST = 'tests/x.py::t'
QUALIFIED = 'orchestrator::tests/x.py::t'
FIX = 'c0ffee' * 6


def _indexed(store: FakeTaskStore, *tests: str, status: str = 'pending', **metadata: object) -> str:
    """An open task another filer owns for *tests*."""
    return store.add(
        status=status,
        metadata={**metadata, **owner_metadata([FailingTest.parse(t) for t in tests])},
    )


class _Ledger:
    def __init__(self, tmp_path: Path, store: FakeTaskStore) -> None:
        self.db = tmp_path / 'runs.db'
        self.store = store
        self.client = SchedulerChronicFlakeTaskClient(store, '/proj')
        self.now = T0

    async def open(self, test_id: str) -> DebtRow | None:
        self.now += timedelta(minutes=1)
        return await open_debt(self.db, PROJECT, test_id, task_client=self.client, now=self.now)

    def row(self, test_id: str) -> DebtRow:
        row = read_debt(self.db, test_id)
        assert row is not None, test_id
        return row


@pytest.fixture
def store() -> FakeTaskStore:
    return FakeTaskStore()


@pytest.fixture
def ledger(tmp_path: Path, store: FakeTaskStore) -> _Ledger:
    return _Ledger(tmp_path, store)


@pytest.mark.asyncio
class TestFlakeLedgerAdoptsAnOpenOwner:
    async def test_an_open_task_another_filer_indexed_adopts_the_debt(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        owner = _indexed(store, TEST, main_health_signature='sig-1')

        row = await ledger.open(TEST)

        assert store.submits == []
        assert row is not None and row.owner_task_id == owner
        assert row.owner_assigned_at == ledger.now.isoformat()
        stored = ledger.row(TEST)
        assert (stored.owner_task_id, stored.owner_assigned_at) == (owner, ledger.now.isoformat())
        assert store.tasks[owner]['metadata'][FAILING_TEST_SIGHTINGS] == [
            {'filer': 'flake_ledger', 'test': TEST},
        ]

    @pytest.mark.parametrize('spellings', [(QUALIFIED, TEST), (TEST, QUALIFIED)])
    async def test_the_two_ledger_spellings_of_one_test_share_one_owner(
        self, ledger: _Ledger, store: FakeTaskStore, spellings: tuple[str, str],
    ) -> None:
        for test_id in spellings:
            await ledger.open(test_id)

        assert len(store.submits) == 1
        owners = {ledger.row(test_id).owner_task_id for test_id in spellings}
        assert len(owners) == 1 and None not in owners

    async def test_parametrized_ids_failing_for_one_cause_yield_one_task(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        ids = [f'{TEST}[{n}]' for n in range(1, 5)]
        for test_id in ids:
            await ledger.open(test_id)

        assert len(store.submits) == 1
        assert {ledger.row(test_id).owner_task_id for test_id in ids} == {'9000'}

    async def test_a_de_flake_task_the_ledger_files_is_indexed(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        await ledger.open(TEST)

        (filed,) = store.submits
        assert filed['metadata'][FAILING_TEST_KEYS] == [TEST]

    async def test_a_failed_lookup_files_nothing_and_the_next_call_retries(
        self, ledger: _Ledger, store: FakeTaskStore, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store.lookup_fails = True

        with caplog.at_level(logging.WARNING, logger='orchestrator.flake_ledger'):
            row = await ledger.open(TEST)

        assert store.submits == []
        assert row is not None and row.owner_task_id is None
        assert TEST in caplog.text
        store.lookup_fails = False
        recovered = await ledger.open(TEST)
        assert len(store.submits) == 1
        assert recovered is not None and recovered.owner_task_id is not None

    async def test_the_debt_cycle_closes_on_an_adopted_owner(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        owner = _indexed(store, QUALIFIED, main_health_signature='sig-1')
        for test_id in (QUALIFIED, TEST):
            await ledger.open(test_id)
        store.set_status(owner, 'done', done_provenance={'kind': 'merged', 'commit': FIX})

        for test_id in (QUALIFIED, TEST):
            assert await resolve_debt(ledger.db, PROJECT, test_id, task_client=ledger.client) is True
            row = ledger.row(test_id)
            assert row.resolved_at is not None
            assert row.prior_resolving_commit == FIX
        assert store.submits == []

    async def test_a_cancelled_stored_owner_is_replaced_by_adoption(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        await ledger.open(TEST)
        filed = ledger.row(TEST).owner_task_id
        assert filed is not None
        store.set_status(filed, 'cancelled')
        other = _indexed(store, TEST)

        row = await ledger.open(TEST)

        assert len(store.submits) == 1, 'no replacement filing'
        assert row is not None and row.owner_task_id == other
        assert ledger.row(TEST).owner_task_id == other

    @pytest.mark.parametrize('status', ['deferred', 'done', 'cancelled'])
    async def test_an_indexed_owner_that_is_not_open_is_not_adopted(
        self, ledger: _Ledger, store: FakeTaskStore, status: str,
    ) -> None:
        closed = _indexed(store, TEST, status=status)

        row = await ledger.open(TEST)

        assert len(store.submits) == 1
        assert row is not None and row.owner_task_id not in (None, closed)
