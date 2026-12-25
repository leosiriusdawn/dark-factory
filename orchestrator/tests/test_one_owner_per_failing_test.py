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
from orchestrator.main_health_actions import MainHealthNextAction
from orchestrator.main_health_fix_owner import (
    SIGNATURE_KEY,
    FixOwner,
    FixSpawnContext,
    MainBreak,
    MainFixTaskFiler,
)

PROJECT = 'dark_factory'
T0 = datetime(2026, 12, 2, 9, 0, tzinfo=UTC)
TEST = 'tests/x.py::t'
QUALIFIED = 'orchestrator::tests/x.py::t'
OTHER = 'tests/y.py::u'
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
        assert 'update_task' not in store.dispatched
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

    async def test_a_claim_lost_after_the_lookup_leaves_the_winner_and_files_nothing(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        store.add(status='pending', metadata={})
        owner = _indexed(store, TEST)
        rival_store = FakeTaskStore()

        async def rival_claims_the_row() -> None:
            rival = SchedulerChronicFlakeTaskClient(rival_store, '/proj')
            await open_debt(ledger.db, PROJECT, TEST, task_client=rival, now=ledger.now)

        store.before_next_lookup = rival_claims_the_row

        await ledger.open(TEST)

        (winner,) = rival_store.tasks
        assert winner != owner
        assert ledger.row(TEST).owner_task_id == winner
        assert store.submits == []
        assert 'update_task' not in store.dispatched
        assert FAILING_TEST_SIGHTINGS not in store.tasks[owner]['metadata']

    @pytest.mark.parametrize('status', ['deferred', 'done', 'cancelled'])
    async def test_an_indexed_owner_that_is_not_open_is_not_adopted(
        self, ledger: _Ledger, store: FakeTaskStore, status: str,
    ) -> None:
        closed = _indexed(store, TEST, status=status)

        row = await ledger.open(TEST)

        assert len(store.submits) == 1
        assert row is not None and row.owner_task_id not in (None, closed)


def _break() -> MainBreak:
    """The break the main-health probe reports for TEST, attributed to its member."""
    return MainBreak('test_failure', TEST, 'main red', failing_tests=(FailingTest('orchestrator', TEST),))


async def _ensure(store: FakeTaskStore, brk: MainBreak | None = None) -> FixOwner:
    return await MainFixTaskFiler(store).ensure(brk or _break(), project_root='/proj')


@pytest.mark.asyncio
class TestMainFixFilerAdoptsATestOwner:
    async def test_an_open_flake_debt_task_is_adopted_and_promoted(self, store: FakeTaskStore) -> None:
        owner = _indexed(store, TEST, spawn_context='flake_ledger_debt', merge_lane='normal')

        fix = await _ensure(store)

        assert store.submits == []
        assert (fix.task_id, fix.filed) == (owner, False)
        metadata = store.tasks[owner]['metadata']
        assert metadata[SIGNATURE_KEY] == _break().signature
        assert metadata['merge_lane'] == 'high'
        assert {'filer': 'main_health', 'test': QUALIFIED} in metadata[FAILING_TEST_SIGHTINGS]
        assert store.precedence_grants == [(owner, 'pending')]

    async def test_an_adoptee_keeps_a_signature_it_already_owns(self, store: FakeTaskStore) -> None:
        owner = _indexed(store, TEST, main_health_signature='another-break')

        fix = await _ensure(store)

        assert store.submits == []
        assert fix.task_id == owner
        metadata = store.tasks[owner]['metadata']
        assert metadata[SIGNATURE_KEY] == 'another-break'
        assert metadata['merge_lane'] == 'high'

    async def test_a_second_break_finds_the_adoptee_by_its_signature(self, store: FakeTaskStore) -> None:
        owner = _indexed(store, TEST, spawn_context='flake_ledger_debt')
        await _ensure(store)
        store.lookups.clear()

        fix = await _ensure(store)

        assert store.submits == []
        assert fix.task_id == owner
        assert store.lookups == [SIGNATURE_KEY]

    async def test_a_second_break_finds_the_adoptee_by_its_tests_when_the_promotion_failed(
        self, store: FakeTaskStore,
    ) -> None:
        owner = _indexed(store, TEST, spawn_context='flake_ledger_debt')
        store.update_fails = True
        first = await _ensure(store)
        assert first.task_id == owner
        assert SIGNATURE_KEY not in store.tasks[owner]['metadata']
        store.update_fails = False
        store.lookups.clear()

        fix = await _ensure(store)

        assert store.submits == []
        assert fix.task_id == owner
        assert store.lookups == [SIGNATURE_KEY, FAILING_TEST_KEYS]
        assert store.tasks[owner]['metadata'][SIGNATURE_KEY] == _break().signature

    async def test_a_filed_fix_main_task_is_indexed_by_the_breaks_tests(self, store: FakeTaskStore) -> None:
        fix = await _ensure(store)

        assert fix.filed
        (filed,) = store.submits
        assert filed['metadata'][FAILING_TEST_KEYS] == [QUALIFIED, TEST]

    async def test_a_break_naming_no_tests_asks_only_for_its_signature(self, store: FakeTaskStore) -> None:
        _indexed(store, TEST)
        brk = MainBreak('test_failure', TEST, 'main red')

        fix = await _ensure(store, brk)

        assert fix.filed
        assert store.lookups == [SIGNATURE_KEY]
        assert FAILING_TEST_KEYS not in store.submits[0]['metadata']

    async def test_a_failed_test_lookup_files_nothing(self, store: FakeTaskStore) -> None:
        store.failing_lookup_keys.add(FAILING_TEST_KEYS)

        fix = await _ensure(store)

        assert store.submits == []
        assert 'update_task' not in store.dispatched
        assert fix.task_id is None

    @pytest.mark.parametrize('owned', [(TEST,), (TEST, OTHER)], ids=['one-owned', 'two-owners'])
    async def test_a_break_whose_tests_have_no_sole_owner_files_its_own_task(
        self, store: FakeTaskStore, owned: tuple[str, ...],
    ) -> None:
        owners = [_indexed(store, test, merge_lane='normal') for test in owned]
        brk = MainBreak('test_failure', TEST, 'main red', failing_tests=(
            FailingTest('orchestrator', TEST), FailingTest('orchestrator', OTHER),
        ))

        fix = await _ensure(store, brk)

        assert fix.filed and fix.task_id not in owners
        assert store.submits[0]['metadata'][FAILING_TEST_KEYS] == owner_metadata(brk.failing_tests)[FAILING_TEST_KEYS]
        for owner in owners:
            metadata = store.tasks[owner]['metadata']
            assert (SIGNATURE_KEY in metadata, metadata['merge_lane']) == (False, 'normal')
            assert FAILING_TEST_SIGHTINGS not in metadata

    async def test_an_adopted_auto_heal_task_is_a_heal_in_flight(self, store: FakeTaskStore) -> None:
        owner = _indexed(
            store, TEST, main_health_signature='another-break',
            spawn_context=FixSpawnContext.AUTO_HEAL.value,
        )

        fix = await _ensure(store)

        assert (fix.task_id, fix.spawn_context) == (owner, FixSpawnContext.AUTO_HEAL)
        assert fix.behind_halt_action(heal_attempted=False) is MainHealthNextAction.AUTO_HEAL_IN_FLIGHT

    async def test_a_signature_owner_filed_without_tests_is_indexed_for_the_other_filers(
        self, ledger: _Ledger, store: FakeTaskStore,
    ) -> None:
        owner = store.add(status='pending', metadata={
            SIGNATURE_KEY: _break().signature, 'spawn_context': FixSpawnContext.STEWARD.value,
        })

        fix = await _ensure(store)
        row = await ledger.open(TEST)

        assert fix.task_id == owner
        assert store.submits == []
        assert row is not None and row.owner_task_id == owner


@pytest.mark.asyncio
class TestOneRedOneTask:
    """The 2026-12-02 incident: the main-health filer and the flake ledger met one red test."""

    LEDGER_IDS = (TEST, f'{TEST}[absolute]', f'{TEST}[relative]')

    async def test_the_main_filer_first_then_the_ledger(self, ledger: _Ledger, store: FakeTaskStore) -> None:
        fix = await _ensure(store)
        for test_id in self.LEDGER_IDS:
            await ledger.open(test_id)

        assert len(store.tasks) == 1
        assert {ledger.row(test_id).owner_task_id for test_id in self.LEDGER_IDS} == {fix.task_id}

    async def test_the_ledger_first_then_the_main_filer(self, ledger: _Ledger, store: FakeTaskStore) -> None:
        for test_id in self.LEDGER_IDS:
            await ledger.open(test_id)
        fix = await _ensure(store)

        [owner] = store.tasks
        assert fix.task_id == owner
        assert {ledger.row(test_id).owner_task_id for test_id in self.LEDGER_IDS} == {owner}
        assert store.tasks[owner]['metadata'][SIGNATURE_KEY] == _break().signature
