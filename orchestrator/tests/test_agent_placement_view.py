"""Where a task's attempt is, as the journal knows it (plans/remote-agent-workers-prd.md §7, task 15642)."""

from __future__ import annotations

import dataclasses
import sqlite3
from pathlib import Path

import pytest
from _agent_attempt_fakes import (
    CHARGE,
    TASK,
    WallClock,
    attempt_spec,
    binding,
    journeys,
)

from orchestrator.agent_attempt_state import AttemptRecord, AttemptState
from orchestrator.agent_ledger import AgentLedger
from orchestrator.agent_placement_view import (
    AgentPlacement,
    PlacementUnreadable,
    agent_placement_lookup,
)

pytestmark = pytest.mark.medium

S = AttemptState
LOST_JOURNEY = 'held, then collected'


@pytest.fixture
def ledger(tmp_path: Path) -> AgentLedger:
    return AgentLedger(tmp_path / 'agent_attempts.db', wall_time_source=WallClock())


async def _led_to(ledger: AgentLedger, state: AttemptState, *, journey: str = 'clean', task: str = TASK) -> AttemptRecord:
    record = await ledger.acquire(attempt_spec(task=task), binding(), slots=9, charge=CHARGE)
    for move in journeys(record)[journey]:
        if record.state is state:
            break
        record = (await ledger.apply(record.ref, move.event, by=move.by)).record
    assert record.state is state
    return record


@pytest.mark.asyncio
class TestATaskWithAnAttempt:
    @pytest.mark.parametrize(('state', 'journey'), [
        (S.RUNNING, 'clean'), (S.STAGED, 'clean'), (S.PUBLISHING, 'clean'),
        (S.RECONCILING, LOST_JOURNEY), (S.HELD, LOST_JOURNEY),
    ])
    async def test_shows_where_it_is(self, ledger: AgentLedger, state: AttemptState, journey: str) -> None:
        record = await _led_to(ledger, state, journey=journey)

        placement = agent_placement_lookup(ledger)(TASK)

        assert isinstance(placement, AgentPlacement)
        assert (placement.host, placement.role, placement.state, placement.owner) == (
            'laptop', 'implementer', state, record.owner)
        assert (placement.request_id, placement.generation, placement.session_id) == (
            str(record.ref.request_id), 1, 'the-session')
        assert placement.observed_at == record.updated_at
        why = {S.RECONCILING: 'ssh exited 255', S.HELD: 'two probes timed out'}.get(state)
        assert (placement.why is None) is (why is None)
        assert why is None or why in str(placement.why)

    async def test_shows_no_path_key_login_or_credential(self, ledger: AgentLedger) -> None:
        record = await _led_to(ledger, S.RUNNING)
        placement = agent_placement_lookup(ledger)(TASK)
        assert isinstance(placement, AgentPlacement)
        shown = repr(dataclasses.asdict(placement))
        for hidden in (
            record.host.worker_root, record.host.gate_root, record.host.git_target, record.host.server_identity,
            record.host.principal, record.host.ssh_alias, CHARGE.account_name,
        ):
            assert hidden not in shown


@pytest.mark.asyncio
class TestATaskWithoutOne:
    async def test_was_never_placed(self, ledger: AgentLedger) -> None:
        assert agent_placement_lookup(ledger)(TASK) is None
        assert not ledger.db_path.exists()

    @pytest.mark.parametrize(('state', 'journey'), [(S.SETTLED, 'clean'), (S.RELEASED, 'refused before the start')])
    async def test_had_one_that_ended(self, ledger: AgentLedger, state: AttemptState, journey: str) -> None:
        await _led_to(ledger, state, journey=journey)
        assert agent_placement_lookup(ledger)(TASK) is None


@pytest.mark.asyncio
class TestWhatCannotBeRead:
    async def test_an_attempt_is_told_as_that_and_no_other_task_is(self, ledger: AgentLedger) -> None:

        await _led_to(ledger, S.RUNNING)
        await _led_to(ledger, S.RUNNING, task='77')
        with sqlite3.connect(ledger.db_path) as journal:
            journal.execute("UPDATE attempts SET record = json_remove(record, '$.worker') WHERE task_id = ?", (TASK,))
        lookup = agent_placement_lookup(ledger)
        unreadable = lookup(TASK)
        assert isinstance(unreadable, PlacementUnreadable)
        assert 'worker' in unreadable.reason
        assert isinstance(lookup('77'), AgentPlacement)

    async def test_a_damaged_journal_says_so_for_every_task(self, ledger: AgentLedger) -> None:
        ledger.db_path.write_bytes(b'half a download' * 1000)
        lookup = agent_placement_lookup(ledger)
        for task in (TASK, 'another'):
            unreadable = lookup(task)
            assert isinstance(unreadable, PlacementUnreadable)
            assert str(ledger.db_path) in unreadable.reason
