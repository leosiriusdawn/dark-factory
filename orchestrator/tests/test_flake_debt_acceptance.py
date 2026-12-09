"""Tests for won't-fix acceptances of flake-debt cycles (task 13113, PRD §5.9).

Subject: ``orchestrator/src/orchestrator/flake_debt_acceptance.py``.  Rows are seeded on a
real ledger with ``_flake_ledger_seed.seed_debt`` and re-read through the ledger's public
readers; the owner seam is ``_flake_ledger_fakes.FakeLedgerTaskClient``.

STRUCTURAL CONSTRAINT — sync and async tests live in strictly separate classes, with
``@pytest.mark.asyncio`` on the async classes only (see test_flake_ledger.py's module
docstring for why a sync test in an async class is a collection error).
"""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from _flake_ledger_fakes import FakeLedgerTaskClient
from _flake_ledger_seed import seed_debt
from shared.task_statuses import OwnerLiveness

from orchestrator.flake_debt_acceptance import (
    AcceptRefusal,
    AcceptRefused,
    DebtAcceptance,
    accept_debt,
    acceptances_covering,
)
from orchestrator.flake_ledger import DebtRow, ensure_schema, read_debt
from orchestrator.flake_report import DEFAULT_OWNER_READ_BUDGET_SECS

TEST_ID = 'tests/test_a.py::test_one'
OWNER = '9001'
OPENED = '2026-11-28T09:00:00+00:00'
NOW = datetime(2026, 12, 7, 15, 0, tzinfo=timezone(timedelta(hours=2)))
RULING = 'Leo 2026-11-28, item 731'


def _ledger(tmp_path: Path) -> Path:
    db_path = tmp_path / 'runs.db'
    ensure_schema(db_path)
    return db_path


def _seeded(
    tmp_path: Path,
    *,
    owner_task_id: str | None = OWNER,
    open_count: int = 1,
    resolved_at: str | None = None,
) -> Path:
    db_path = _ledger(tmp_path)
    seed_debt(
        db_path, test_id=TEST_ID, opened_at=OPENED, owner_task_id=owner_task_id,
        open_count=open_count, resolved_at=resolved_at,
    )
    return db_path


def _covering(db_path: Path) -> dict[str, DebtAcceptance] | None:
    row = read_debt(db_path, TEST_ID)
    assert row is not None
    return acceptances_covering(db_path, [row])


def _execute(db_path: Path, sql: str, params: tuple = ()) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(sql, params)
        conn.commit()
    finally:
        conn.close()


async def _accept(
    db_path: Path,
    client: FakeLedgerTaskClient,
    ruling: str = RULING,
    *,
    owner_read_budget_secs: float = DEFAULT_OWNER_READ_BUDGET_SECS,
):
    return await accept_debt(
        db_path, TEST_ID, ruling=ruling, task_client=client, now=NOW,
        owner_read_budget_secs=owner_read_budget_secs,
    )


def _acceptance(**overrides) -> DebtAcceptance:
    return DebtAcceptance(**({
        'test_id': TEST_ID,
        'open_count': 1,
        'owner_task_id': OWNER,
        'ruling': RULING,
        'accepted_at': NOW.astimezone(UTC).isoformat(),
    } | overrides))


def _debt(**overrides) -> DebtRow:
    return DebtRow(**({
        'test_id': TEST_ID,
        'project_id': 'dark_factory',
        'opened_at': OPENED,
        'resolved_at': None,
        'owner_task_id': OWNER,
        'open_count': 1,
        'prior_resolved_at': None,
        'prior_resolving_commit': None,
        'last_occurrence_at': OPENED,
    } | overrides))


class TestTheAcceptancePredicate:
    def test_it_holds_for_its_own_cycle_and_a_closed_owner(self):
        assert _acceptance().holds_for(_debt(), OwnerLiveness.CLOSED)

    @pytest.mark.parametrize(
        'liveness', [OwnerLiveness.OPEN, OwnerLiveness.DEFERRED, OwnerLiveness.DONE],
    )
    def test_it_does_not_hold_while_the_owner_is_not_closed(self, liveness):
        assert not _acceptance().holds_for(_debt(), liveness)

    @pytest.mark.parametrize(
        'row',
        [
            _debt(owner_task_id='deflake-2'),
            _debt(owner_task_id=None),
            _debt(open_count=2),
            _debt(test_id='tests/test_b.py::test_two'),
            _debt(resolved_at='2026-12-01T00:00:00+00:00'),
        ],
        ids=['other_owner', 'unowned', 'other_cycle', 'other_test', 'resolved'],
    )
    def test_it_covers_only_the_open_row_of_its_cycle_and_owner(self, row):
        assert _acceptance().covers(_debt())
        assert not _acceptance().covers(row)
        assert not _acceptance().holds_for(row, OwnerLiveness.CLOSED)


class TestAcceptancesCovering:
    def test_no_rows_reads_nothing_and_creates_no_ledger(self, tmp_path: Path):
        db_path = tmp_path / 'runs.db'

        assert acceptances_covering(db_path, []) == {}
        assert not db_path.exists()

    def test_a_ledger_with_no_acceptance_covers_nothing(self, tmp_path: Path):
        assert _covering(_seeded(tmp_path)) == {}

    def test_a_failed_read_is_none(self, tmp_path: Path):
        db_path = _seeded(tmp_path)
        _execute(db_path, 'CREATE VIEW flake_debt_acceptance AS SELECT 1 AS unrelated')

        assert _covering(db_path) is None


@pytest.mark.asyncio
class TestRecordingAnAcceptance:
    async def test_a_cancelled_owner_is_accepted_for_its_cycle(self, tmp_path: Path):
        db_path = _seeded(tmp_path, open_count=2)
        client = FakeLedgerTaskClient(statuses={OWNER: 'cancelled'})

        accepted = await _accept(db_path, client)

        assert accepted == _acceptance(open_count=2, accepted_at='2026-12-07T13:00:00+00:00')
        assert _covering(db_path) == {TEST_ID: accepted}
        assert client.task_calls == [OWNER]

    async def test_it_writes_no_task_state(self, tmp_path: Path):
        db_path = _seeded(tmp_path)
        client = FakeLedgerTaskClient(statuses={OWNER: 'cancelled'})

        await _accept(db_path, client)

        assert client.submit_calls == []
        assert client.commit_calls == []
        assert client.status(OWNER) == 'cancelled'

    async def test_an_absent_owner_is_accepted(self, tmp_path: Path):
        db_path = _seeded(tmp_path)

        accepted = await _accept(db_path, FakeLedgerTaskClient())

        assert isinstance(accepted, DebtAcceptance)
        assert _covering(db_path) == {TEST_ID: accepted}

    async def test_re_accepting_keeps_the_first_acceptance(self, tmp_path: Path):
        db_path = _seeded(tmp_path)
        client = FakeLedgerTaskClient(statuses={OWNER: 'cancelled'})
        first = await _accept(db_path, client)

        again = await accept_debt(
            db_path, TEST_ID, ruling='a second ruling', task_client=client,
            now=NOW + timedelta(days=1), owner_read_budget_secs=DEFAULT_OWNER_READ_BUDGET_SECS,
        )

        assert again == first
        assert _covering(db_path) == {TEST_ID: first}


class _RaisingOwnerRead(FakeLedgerTaskClient):
    async def get_task(self, task_id: str):
        raise RuntimeError('get_task exploded')


class _HangingOwnerRead(FakeLedgerTaskClient):
    async def get_task(self, task_id: str):
        await asyncio.Event().wait()
        raise AssertionError('an owner read that never answers answered')


@pytest.mark.asyncio
class TestRefusals:
    async def test_no_debt_row_is_refused(self, tmp_path: Path):
        db_path = _ledger(tmp_path)

        refused = await _accept(db_path, FakeLedgerTaskClient(statuses={OWNER: 'cancelled'}))

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.NO_OPEN_DEBT
        seed_debt(db_path, test_id=TEST_ID, opened_at=OPENED, owner_task_id=OWNER)
        assert _covering(db_path) == {}

    async def test_a_resolved_row_is_refused(self, tmp_path: Path):
        db_path = _seeded(tmp_path, resolved_at='2026-12-01T00:00:00+00:00')

        refused = await _accept(db_path, FakeLedgerTaskClient(statuses={OWNER: 'cancelled'}))

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.NO_OPEN_DEBT
        _execute(db_path, 'UPDATE flake_debt SET resolved_at = NULL')
        assert _covering(db_path) == {}

    async def test_an_unowned_row_is_refused(self, tmp_path: Path):
        db_path = _seeded(tmp_path, owner_task_id=None)
        client = FakeLedgerTaskClient()

        refused = await _accept(db_path, client)

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.UNOWNED
        assert client.task_calls == []
        assert _covering(db_path) == {}

    @pytest.mark.parametrize('status', ['pending', 'deferred', 'done'])
    async def test_an_owner_that_is_not_closed_is_refused(self, tmp_path: Path, status: str):
        db_path = _seeded(tmp_path)

        refused = await _accept(db_path, FakeLedgerTaskClient(statuses={OWNER: status}))

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.OWNER_NOT_CLOSED
        assert status in refused.detail
        assert _covering(db_path) == {}

    @pytest.mark.parametrize(
        'client',
        [FakeLedgerTaskClient(unreachable=True), _RaisingOwnerRead()],
        ids=['error_half', 'raise'],
    )
    async def test_an_unreadable_owner_is_refused(self, tmp_path: Path, client):
        db_path = _seeded(tmp_path)

        refused = await _accept(db_path, client)

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.OWNER_UNREADABLE
        assert _covering(db_path) == {}

    async def test_an_owner_read_that_outlives_its_budget_is_unreadable(self, tmp_path: Path):
        db_path = _seeded(tmp_path)

        refused = await _accept(db_path, _HangingOwnerRead(), owner_read_budget_secs=0.01)

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.OWNER_UNREADABLE
        assert _covering(db_path) == {}

    @pytest.mark.parametrize('ruling', ['', '   \n\t'], ids=['empty', 'whitespace'])
    async def test_a_blank_ruling_is_refused(self, tmp_path: Path, ruling: str):
        db_path = _seeded(tmp_path)
        client = FakeLedgerTaskClient(statuses={OWNER: 'cancelled'})

        refused = await _accept(db_path, client, ruling=ruling)

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.NO_RULING
        assert client.task_calls == []
        assert _covering(db_path) == {}

    async def test_a_missing_ledger_is_refused_and_not_created(self, tmp_path: Path):
        db_path = tmp_path / 'runs.db'

        refused = await _accept(db_path, FakeLedgerTaskClient(statuses={OWNER: 'cancelled'}))

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.NO_LEDGER
        assert not db_path.exists()

    async def test_a_ledger_that_cannot_be_read_is_a_failure_not_an_absent_row(
        self, tmp_path: Path,
    ):
        db_path = tmp_path / 'runs.db'
        db_path.write_bytes(b'this is not a sqlite database ' * 64)
        client = FakeLedgerTaskClient(statuses={OWNER: 'cancelled'})

        refused = await _accept(db_path, client)

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.LEDGER_FAILED
        assert client.task_calls == []

    async def test_a_failed_write_is_refused_not_raised(self, tmp_path: Path):
        db_path = _seeded(tmp_path)
        _execute(db_path, 'CREATE VIEW flake_debt_acceptance AS SELECT 1 AS unrelated')

        refused = await _accept(db_path, FakeLedgerTaskClient(statuses={OWNER: 'cancelled'}))

        assert isinstance(refused, AcceptRefused)
        assert refused.refusal is AcceptRefusal.LEDGER_FAILED


@pytest.mark.asyncio
class TestTheAcceptanceStopsCovering:
    async def _accepted(self, tmp_path: Path) -> Path:
        db_path = _seeded(tmp_path)
        accepted = await _accept(db_path, FakeLedgerTaskClient(statuses={OWNER: 'cancelled'}))
        assert _covering(db_path) == {TEST_ID: accepted}
        return db_path

    async def test_once_the_owner_is_re_pointed(self, tmp_path: Path):
        db_path = await self._accepted(tmp_path)

        _execute(db_path, "UPDATE flake_debt SET owner_task_id = 'deflake-2'")

        assert _covering(db_path) == {}

    async def test_once_the_cycle_changes(self, tmp_path: Path):
        db_path = await self._accepted(tmp_path)

        _execute(db_path, 'UPDATE flake_debt SET open_count = 2')

        assert _covering(db_path) == {}

    async def test_once_the_row_is_resolved(self, tmp_path: Path):
        db_path = await self._accepted(tmp_path)

        _execute(db_path, "UPDATE flake_debt SET resolved_at = '2026-12-08T00:00:00+00:00'")

        assert _covering(db_path) == {}
