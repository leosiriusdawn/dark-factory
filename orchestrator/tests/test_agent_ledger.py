"""The durable journal of remote attempts, on a real database (plans/remote-agent-workers-prd.md §4, task γ)."""

from __future__ import annotations

import asyncio
import sqlite3
import uuid
from collections.abc import Awaitable, Callable, Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from _agent_attempt_fakes import (
    APPLIED,
    CHARGE,
    CLAIMANT,
    EFFECT,
    GIVE_UP,
    LOST,
    NOW,
    PLAN,
    POLICY,
    PROJECT,
    TASK,
    UNREACHABLE,
    WallClock,
    attempt_spec,
    binding,
    journeys,
    reserved,
    result_sealed,
    result_stored,
    trial_receipt,
    workspace_ready,
)

from orchestrator.agent_attempt_decision import RecoveryStep
from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    EffectOutcome,
    FenceReason,
    LeaseRefused,
    LeaseRenewed,
    Owner,
    Refusal,
    Released,
    RemoteCopyReaped,
    StartConfirmed,
    StartIntended,
)
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_host_health import BenchEscalated, HostFailed, HostRechecked
from orchestrator.agent_ledger import SCHEMA_VERSION, AgentLedger, LedgerSnapshot, LedgerUnavailable
from orchestrator.agent_protocol import RequestRef

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

S = AttemptState
_FAILED = HostFailed(reason='ssh: connect timed out')
_WRITTEN_BEFORE = Path(__file__).parent / 'fixtures' / 'agent_attempts_journal'
"""A journal as each schema version wrote it, every one of them with the same four attempts and one benched host."""


@dataclass
class _Journal:
    """One journal file; ``open`` gives a controller that has just started its own ledger over it."""

    path: Path
    clock: WallClock = field(default_factory=WallClock)

    def open(self, **overrides: Any) -> AgentLedger:
        return AgentLedger(self.path, **{'policy': POLICY, 'wall_time_source': self.clock, **overrides})

    @contextmanager
    def raw(self) -> Iterator[sqlite3.Connection]:
        """The file as another program sees it; its changes are committed."""
        with closing(sqlite3.connect(self.path)) as conn, conn:
            yield conn

    async def attempt_in(self, state: AttemptState, *, spec: AgentAttemptSpec | None = None) -> AttemptRecord:
        """A new attempt, led to *state* on the first journey that visits it."""
        ledger = self.open()
        record = await ledger.acquire(spec or attempt_spec(), binding(), slots=99)
        routes = journeys(record).values()
        for move in next(route for route in routes if state in {record.state, *(move.leads_to for move in route)}):
            if record.state is state:
                return record
            record = (await ledger.apply(record.ref, move.event, by=move.by)).record
        assert record.state is state
        return record


@pytest.fixture
def journal(tmp_path: Path) -> _Journal:
    return _Journal(tmp_path / 'data' / 'orchestrator' / 'agent_attempts.db')


async def _refusal(call: Awaitable[object]) -> Refusal:
    with pytest.raises(LeaseRefused) as refused:
        await call
    return refused.value.code


class TestAcquiring:
    async def test_racing_controllers_get_one_owner(self, journal: _Journal) -> None:
        specs = [attempt_spec(claimant=f'run-{n}/15638-x/pid={n}') for n in range(8)]
        outcomes = await asyncio.gather(
            *(journal.open().acquire(spec, binding(f'host-{n}'), slots=1) for n, spec in enumerate(specs)),
            return_exceptions=True,
        )
        [winner] = [outcome for outcome in outcomes if isinstance(outcome, AttemptRecord)]
        losers = [outcome for outcome in outcomes if isinstance(outcome, LeaseRefused)]
        assert [loser.code for loser in losers] == [Refusal.OWNED] * 7
        assert all(str(winner.identity.request_id) in loser.detail for loser in losers)
        assert (await journal.open().task(PROJECT, TASK)).latest == winner

    async def test_racing_tasks_never_overfill_a_host(self, journal: _Journal) -> None:
        outcomes = await asyncio.gather(
            *(journal.open().acquire(attempt_spec(task=str(n)), binding(), slots=2) for n in range(6)),
            return_exceptions=True,
        )
        assert sum(isinstance(outcome, AttemptRecord) for outcome in outcomes) == 2
        assert [o.code for o in outcomes if isinstance(o, LeaseRefused)] == [Refusal.HOST_FULL] * 4

    async def test_a_claimant_that_read_the_task_before_another_attempt_ran_is_stale(self, journal: _Journal) -> None:
        seen = await journal.open().task(PROJECT, TASK)
        assert (seen.latest, seen.next_generation) == (None, 1)
        await journal.attempt_in(S.SETTLED)
        ledger = journal.open()
        for generation in (seen.next_generation, 3):
            stale = ledger.acquire(attempt_spec(generation=generation), binding(), slots=1)
            assert await _refusal(stale) is Refusal.STALE_GENERATION
        fresh = await ledger.task(PROJECT, TASK)
        assert fresh.next_generation == 2
        assert (await ledger.acquire(attempt_spec(generation=2), binding(), slots=1)).ref.generation == 2

    async def test_the_same_task_id_in_another_project_is_another_task(self, journal: _Journal) -> None:
        await journal.attempt_in(S.RUNNING)
        assert (await journal.open().acquire(attempt_spec(project='reify'), binding(), slots=1)).ref.generation == 1

    async def test_a_request_is_used_once(self, journal: _Journal) -> None:
        first = await journal.attempt_in(S.SETTLED)
        again = attempt_spec(task='77', request_id=first.identity.request_id)
        assert await _refusal(journal.open().acquire(again, binding(), slots=9)) is Refusal.DUPLICATE_REQUEST

    async def test_a_slot_is_free_once_the_workers_processes_are_gone(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        ledger, other = journal.open(), attempt_spec(task='77')
        assert await _refusal(ledger.acquire(other, binding(), slots=1)) is Refusal.HOST_FULL
        await ledger.apply(running.ref, result_sealed(running.ref), by=Owner.WORKFLOW)
        assert (await ledger.acquire(other, binding(), slots=1)).state is S.RESERVED

    async def test_a_slot_count_below_one_is_a_callers_mistake(self, journal: _Journal) -> None:
        with pytest.raises(ValueError, match='slots'):
            await journal.open().acquire(attempt_spec(), binding(), slots=0)

    async def test_a_benched_host_gets_nothing_until_a_recheck_passes(self, journal: _Journal) -> None:
        for _ in range(3):
            health = await journal.open().record_host('laptop', _FAILED)
        assert health.needs_escalation
        await journal.open().record_host('laptop', BenchEscalated(escalation_id='esc-1'))
        ledger = journal.open()
        assert await _refusal(ledger.acquire(attempt_spec(), binding(), slots=1)) is Refusal.HOST_BENCHED
        assert (await ledger.acquire(attempt_spec(task='77'), binding('tower'), slots=1)).host.name == 'tower'
        assert (await ledger.record_host('laptop', HostRechecked(refusals=()))).failures == 0
        await ledger.acquire(attempt_spec(), binding(), slots=1)


class TestARestart:
    @pytest.mark.parametrize('name', journeys(reserved()))
    async def test_after_any_event_reports_the_same_attempt(self, journal: _Journal, name: str) -> None:
        record = await journal.open().acquire(attempt_spec(), binding(), slots=1)
        for move in journeys(record)[name]:
            journal.clock.advance(move.after_secs)
            applied = await journal.open().apply(record.ref, move.event, by=move.by)
            assert (applied.changed, applied.record.state) == (True, move.leads_to)
            record, restarted = applied.record, journal.open()
            assert await restarted.attempt(record.ref) == record
            assert (await restarted.task(PROJECT, TASK)).latest == record
            snapshot = await restarted.snapshot()
            assert snapshot.attempts == ((record,) if record.is_outstanding else ())
            decision = await restarted.decide(PROJECT, TASK, live_claimants=())
            assert (decision.attempt, decision.fenced) == (record, record.is_active)

    async def test_keeps_the_health_of_every_host(self, journal: _Journal) -> None:
        await journal.open().record_host('laptop', _FAILED)
        tower = await journal.open().record_host('tower', _FAILED)
        laptop = await journal.open().record_host('laptop', _FAILED)
        assert laptop.failures == 2
        assert (await journal.open().snapshot()).hosts == (laptop, tower)

    async def test_an_orphan_is_released_or_fenced_by_whether_its_start_was_intended(self, journal: _Journal) -> None:
        prepared = await journal.attempt_in(S.PREPARED)
        ledger = journal.open()
        assert (await ledger.decide(PROJECT, TASK, live_claimants=())).step is RecoveryStep.RELEASE
        await ledger.apply(prepared.ref, StartIntended(), by=Owner.WORKFLOW)
        assert (await journal.open().decide(PROJECT, TASK, live_claimants=())).step is RecoveryStep.FENCE


class TestADeployment:
    @pytest.mark.parametrize('version', range(1, SCHEMA_VERSION + 1))
    async def test_reads_and_continues_a_journal_written_before_it(self, journal: _Journal, version: int) -> None:
        """When this fails, the change makes journals on disk unreadable: raise ``SCHEMA_VERSION`` and migrate."""
        journal.path.parent.mkdir(parents=True)
        with journal.raw() as conn:
            conn.executescript((_WRITTEN_BEFORE / f'v{version}.sql').read_text())
        ledger = journal.open()
        snapshot = await ledger.snapshot()
        assert snapshot.unreadable == ()
        assert [(record.identity.task_id, record.state) for record in snapshot.attempts] == [
            ('running', S.RUNNING), ('held', S.HELD), ('abandoned', S.ABANDONED), ('released', S.RELEASED)]
        running, held, *_ = snapshot.attempts
        assert [effect.call.call_id for effect in running.open_effects] == ['call-1']
        assert [effect.outcome for effect in held.effects] == [EffectOutcome.APPLIED, EffectOutcome.NOT_APPLIED]
        assert [(host.host, host.is_benched, host.escalation_id) for host in snapshot.hosts] == [('laptop', True, 'esc-1')]
        assert (await ledger.apply(held.ref, PLAN, by=Owner.RECOVERY)).record.state is S.PUBLISHING
        assert snapshot.trials == ()
        receipt = trial_receipt()
        await ledger.record_trial(receipt)
        assert (await ledger.acquire(attempt_spec(), binding('tower'), slots=1, charge=CHARGE)).state is S.RESERVED
        after = await journal.open().snapshot()
        assert after.trials == (receipt,)
        assert after.attempts[-1].charge == CHARGE
        with journal.raw() as conn:
            assert conn.execute('PRAGMA user_version').fetchone() == (version,)


class TestTheChargeBasis:
    async def test_stays_with_the_attempt_to_its_end(self, journal: _Journal) -> None:
        record = await journal.open().acquire(attempt_spec(), binding(), slots=1, charge=CHARGE)
        for move in journeys(record)['clean']:
            record = (await journal.open().apply(record.ref, move.event, by=move.by)).record
            assert record.charge == CHARGE
        assert (await journal.open().attempt(record.ref)).charge == CHARGE

    async def test_is_absent_when_nobody_gave_one(self, journal: _Journal) -> None:
        assert (await journal.attempt_in(S.RESERVED)).charge is None


class TestTrials:
    async def test_the_latest_receipt_of_a_profile_on_a_machine_stands(self, journal: _Journal) -> None:
        first, later = trial_receipt(), trial_receipt(host='renamed', cost_usd=0.5)
        for receipt in (first, later):
            await journal.open().record_trial(receipt)
        assert (await journal.open().snapshot()).trials == (later,)

    @pytest.mark.parametrize('another', [
        {'project_id': 'reify'}, {'machine_id': 'm-2'}, {'principal': 'someone'}, {'profile': 'implementer'},
    ], ids=lambda another: next(iter(another)))
    async def test_a_receipt_of_something_else_stands_beside_it(
        self, journal: _Journal, another: dict[str, str],
    ) -> None:
        first, other = trial_receipt(), trial_receipt(**another)
        for receipt in (first, other):
            await journal.open().record_trial(receipt)
        assert set((await journal.open().snapshot()).trials) == {first, other}

    async def test_one_nobody_can_read_proves_nothing_and_harms_nothing(
        self, journal: _Journal, caplog: pytest.LogCaptureFixture,
    ) -> None:
        running = await journal.attempt_in(S.RUNNING)
        intact = trial_receipt(machine_id='m-2')
        for receipt in (trial_receipt(), intact):
            await journal.open().record_trial(receipt)
        with journal.raw() as conn:
            conn.execute("UPDATE trials SET receipt = json_remove(receipt, '$.runtime') WHERE machine_id = 'm-1'")
        snapshot = await journal.open().snapshot()
        assert (snapshot.trials, snapshot.attempts, snapshot.unreadable) == ((intact,), (running,), ())
        assert 'm-1' in caplog.text
        assert 'runtime' in caplog.text
        fences = await journal.open().fences(live_claimants=(CLAIMANT,))
        assert fences.on('another') is None
        assert fences.journal_fault is None


class TestAnObsoleteGeneration:
    async def test_changes_neither_itself_nor_its_successor(self, journal: _Journal) -> None:
        old = await journal.attempt_in(S.PREPARED)
        ledger = journal.open()
        await ledger.apply(old.ref, Released(reason='too slow'), by=Owner.RECOVERY)
        new = await ledger.acquire(attempt_spec(generation=2), binding(), slots=1)
        for event in (StartIntended(), LeaseRenewed(), EFFECT, LOST, PLAN, result_sealed(old.ref), result_stored(old.ref)):
            assert await _refusal(journal.open().apply(old.ref, event, by=Owner.WORKFLOW)) is Refusal.WRONG_STATE
        assert await journal.open().attempt(new.ref) == new

    async def test_a_generation_the_request_never_had_is_refused(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        other = RequestRef(request_id=running.ref.request_id, generation=2)
        ledger = journal.open()
        assert await _refusal(ledger.apply(other, LOST, by=Owner.WORKFLOW)) is Refusal.STALE_GENERATION
        assert await _refusal(ledger.attempt(other)) is Refusal.STALE_GENERATION

    async def test_an_attempt_nobody_acquired_is_unknown(self, journal: _Journal) -> None:
        nobody = RequestRef(request_id=uuid.uuid4(), generation=1)
        assert await _refusal(journal.open().attempt(nobody)) is Refusal.UNKNOWN_ATTEMPT
        assert await _refusal(journal.open().apply(nobody, LOST, by=Owner.WORKFLOW)) is Refusal.UNKNOWN_ATTEMPT


class TestApplying:
    async def test_a_call_delivered_twice_at_once_is_forwarded_once(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        applied = await asyncio.gather(
            *(journal.open().apply(running.ref, EFFECT, by=Owner.WORKFLOW) for _ in range(4)))
        assert sorted(each.changed for each in applied) == [False, False, False, True]

    async def test_one_of_two_racing_starts_is_sent(self, journal: _Journal) -> None:
        prepared = await journal.attempt_in(S.PREPARED)
        outcomes = await asyncio.gather(
            *(journal.open().apply(prepared.ref, StartIntended(), by=Owner.WORKFLOW) for _ in range(2)),
            return_exceptions=True,
        )
        assert [o.code for o in outcomes if isinstance(o, LeaseRefused)] == [Refusal.WRONG_STATE]

    async def test_time_is_the_ledgers_own(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        journal.clock.advance(29)
        renewed = (await journal.open().apply(running.ref, LeaseRenewed(), by=Owner.WORKFLOW)).record
        assert renewed.deadline == journal.clock.now + timedelta(seconds=30)
        journal.clock.advance(30)
        assert await _refusal(journal.open().apply(running.ref, LeaseRenewed(), by=Owner.WORKFLOW)) is Refusal.EXPIRED

    async def test_a_refused_event_writes_nothing(self, journal: _Journal) -> None:
        reserved_only = await journal.attempt_in(S.RESERVED)
        wrong = workspace_ready(reserved_only, spec_digest='0' * 64)
        assert await _refusal(journal.open().apply(reserved_only.ref, wrong, by=Owner.WORKFLOW)) is Refusal.MISMATCH
        assert await journal.open().attempt(reserved_only.ref) == reserved_only

    async def test_events_that_belong_together_are_taken_together_or_not_at_all(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        ledger = journal.open()
        before = (await ledger.apply(running.ref, EFFECT, by=Owner.WORKFLOW)).record
        prelude = [(LOST, Owner.RECOVERY), (UNREACHABLE, Owner.RECOVERY), (APPLIED, Owner.OPERATOR)]
        unproven = GIVE_UP.model_copy(update={'termination': None})

        refused = ledger.apply_all(running.ref, [*prelude, (unproven, Owner.OPERATOR)])
        assert await _refusal(refused) is Refusal.UNPROVEN
        assert await journal.open().attempt(running.ref) == before

        applied = await ledger.apply_all(running.ref, [*prelude, (GIVE_UP, Owner.OPERATOR)])
        assert (applied.changed, applied.record.state) == (True, S.ABANDONED)
        assert await journal.open().attempt(running.ref) == applied.record


class TestTheSnapshot:
    async def test_can_be_taken_without_an_event_loop(self, journal: _Journal) -> None:
        await journal.attempt_in(S.RUNNING)
        await journal.open().record_trial(trial_receipt())
        assert journal.open().snapshot_now() == await journal.open().snapshot()

    async def test_cannot_be_taken_from_a_damaged_journal(self, journal: _Journal) -> None:
        journal.path.parent.mkdir(parents=True)
        journal.path.write_bytes(b'half a download' * 1000)
        with pytest.raises(LedgerUnavailable):
            journal.open().snapshot_now()

    async def test_holds_what_is_still_outstanding_in_the_order_it_was_acquired(self, journal: _Journal) -> None:
        settled = await journal.attempt_in(S.SETTLED, spec=attempt_spec(task='1'))
        journal.clock.advance(1)
        running = await journal.attempt_in(S.RUNNING, spec=attempt_spec(task='2'))
        journal.clock.advance(1)
        successor = await journal.attempt_in(S.RESERVED, spec=attempt_spec(task='1', generation=2))
        snapshot = await journal.open().snapshot()
        assert snapshot.attempts == (settled, running, successor)
        assert snapshot.taken_at == journal.clock.now
        await journal.open().apply(settled.ref, RemoteCopyReaped(), by=Owner.RECOVERY)
        assert (await journal.open().snapshot()).attempts == (running, successor)


_EVERY_ENDING = (S.SETTLED, S.RELEASED, S.ABANDONED)


class TestTheFences:
    @pytest.mark.parametrize('state', AttemptState)
    @pytest.mark.parametrize('live', [(CLAIMANT,), ()], ids=['driven', 'orphaned'])
    async def test_hold_a_task_while_it_has_an_active_attempt(
        self, journal: _Journal, state: AttemptState, live: tuple[str, ...],
    ) -> None:
        record = await journal.attempt_in(state)
        fences = await journal.open().fences(live_claimants=live)
        if state in _EVERY_ENDING:
            assert fences.on(TASK) is None
            return
        decision = fences.on(TASK)
        assert decision is not None
        assert decision.fenced
        assert decision.attempt == record
        assert decision == await journal.open().decide(PROJECT, TASK, live_claimants=live)

    async def test_do_not_hold_a_task_that_never_had_one(self, journal: _Journal) -> None:
        await journal.attempt_in(S.RUNNING)
        assert (await journal.open().fences(live_claimants=())).on('another') is None

    async def test_say_that_a_host_is_revoked(self, journal: _Journal) -> None:
        await journal.attempt_in(S.RUNNING)
        decision = (await journal.open().fences(live_claimants=(CLAIMANT,), revoked_hosts=('laptop',))).on(TASK)
        assert decision is not None
        assert decision.fence_reason is FenceReason.REVOKED

    async def test_an_attempt_nobody_can_read_holds_its_own_task_only(self, journal: _Journal) -> None:
        damaged = await journal.attempt_in(S.RUNNING)
        with journal.raw() as conn:
            conn.execute("UPDATE attempts SET record = json_remove(record, '$.worker')")
        fences = await journal.open().fences(live_claimants=(CLAIMANT,))
        decision = fences.on(TASK)
        assert decision is not None
        assert decision.step is RecoveryStep.REPAIR_JOURNAL
        assert str(damaged.ref.request_id) in decision.detail
        assert fences.on('another') is None

    async def test_a_journal_nobody_wrote_holds_nothing_and_is_not_created(self, journal: _Journal) -> None:
        assert (await journal.open().fences(live_claimants=())).on(TASK) is None
        assert not journal.path.parent.exists()

    async def test_a_corrupt_journal_holds_every_task(self, journal: _Journal) -> None:
        journal.path.parent.mkdir(parents=True)
        journal.path.write_bytes(b'half a download' * 1000)
        fences = await journal.open().fences(live_claimants=())
        for task_id in (TASK, 'another'):
            decision = fences.on(task_id)
            assert decision is not None
            assert decision.step is RecoveryStep.REPAIR_JOURNAL
            assert str(journal.path) in decision.detail


_EMPTY = LedgerSnapshot(taken_at=NOW, attempts=(), unreadable=(), hosts=())
_READS: dict[str, Callable[[AgentLedger], Awaitable[object]]] = {
    'task': lambda ledger: ledger.task(PROJECT, TASK),
    'snapshot': lambda ledger: ledger.snapshot(),
    'attempt': lambda ledger: ledger.attempt(RequestRef(request_id=uuid.uuid4(), generation=1)),
}
_CALLS: dict[str, Callable[[AgentLedger], Awaitable[object]]] = {
    **_READS,
    'acquire': lambda ledger: ledger.acquire(attempt_spec(), binding(), slots=1),
    'apply': lambda ledger: ledger.apply(RequestRef(request_id=uuid.uuid4(), generation=1), LOST, by=Owner.WORKFLOW),
    'record_host': lambda ledger: ledger.record_host('laptop', _FAILED),
    'record_trial': lambda ledger: ledger.record_trial(trial_receipt()),
}


async def _assert_unavailable(ledger: AgentLedger, *, naming: str = '') -> None:
    """Every call says so, and the task is fenced."""
    for call in _CALLS.values():
        with pytest.raises(LedgerUnavailable) as unavailable:
            await call(ledger)
        assert str(ledger.db_path) in str(unavailable.value)
        assert naming in str(unavailable.value)
    decision = await ledger.decide(PROJECT, TASK, live_claimants=())
    assert (decision.step, decision.fenced) == (RecoveryStep.REPAIR_JOURNAL, True)
    assert naming in decision.detail


class TestTheStore:
    async def test_reading_one_that_was_never_written_finds_nothing_and_creates_nothing(self, journal: _Journal) -> None:
        ledger = journal.open()
        assert await ledger.snapshot() == _EMPTY
        assert (await ledger.task(PROJECT, TASK)).latest is None
        assert not (await ledger.decide(PROJECT, TASK, live_claimants=())).fenced
        assert not journal.path.parent.exists()

    async def test_a_blank_file_is_one_nobody_wrote_to(self, journal: _Journal) -> None:
        journal.path.parent.mkdir(parents=True)
        journal.path.touch()
        assert await journal.open().snapshot() == _EMPTY
        record = await journal.open().acquire(attempt_spec(), binding(), slots=1)
        assert await journal.open().attempt(record.ref) == record

    async def test_a_file_that_is_no_database_fences(self, journal: _Journal) -> None:
        journal.path.parent.mkdir(parents=True)
        journal.path.write_bytes(b'half a download' * 1000)
        await _assert_unavailable(journal.open())

    async def test_a_damaged_database_fences(self, journal: _Journal) -> None:
        await journal.attempt_in(S.RUNNING)
        content = journal.path.read_bytes()
        journal.path.write_bytes(content[:4096] + b'\xff' * (len(content) - 4096))
        await _assert_unavailable(journal.open())

    async def test_another_programs_database_fences(self, journal: _Journal) -> None:
        journal.path.parent.mkdir(parents=True)
        with journal.raw() as conn:
            conn.execute('CREATE TABLE tasks (id INTEGER)')
        await _assert_unavailable(journal.open(), naming='version 0')

    async def test_a_journal_of_another_version_fences_and_says_which(self, journal: _Journal) -> None:
        await journal.attempt_in(S.RUNNING)
        with journal.raw() as conn:
            conn.execute('PRAGMA user_version = 2')
        await _assert_unavailable(journal.open(), naming='version 2')

    async def test_an_unreachable_path_fences(self, journal: _Journal) -> None:
        journal.path.parent.parent.mkdir(parents=True)
        journal.path.parent.write_text('a file where the directory should be')
        await _assert_unavailable(journal.open())

    async def test_a_store_that_stays_locked_is_unavailable_to_writers(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        with closing(sqlite3.connect(journal.path, isolation_level=None)) as blocker:
            blocker.execute('BEGIN IMMEDIATE')
            ledger = journal.open(busy_timeout_ms=1)
            with pytest.raises(LedgerUnavailable, match='locked'):
                await ledger.apply(running.ref, LeaseRenewed(), by=Owner.WORKFLOW)
            assert await ledger.attempt(running.ref) == running

    async def test_a_write_that_fails_leaves_the_last_durable_state(self, journal: _Journal) -> None:
        prepared = await journal.attempt_in(S.PREPARED)
        with journal.raw() as conn:
            conn.execute(
                "CREATE TRIGGER full AFTER UPDATE ON attempts BEGIN SELECT RAISE(ABORT, 'the disk is full'); END")
        with pytest.raises(LedgerUnavailable, match='disk is full'):
            await journal.open().apply(prepared.ref, StartIntended(), by=Owner.WORKFLOW)
        assert await journal.open().attempt(prepared.ref) == prepared
        with journal.raw() as conn:
            conn.execute('DROP TRIGGER full')
        ledger = journal.open()
        await ledger.apply(prepared.ref, StartIntended(), by=Owner.WORKFLOW)
        assert (await ledger.apply(prepared.ref, StartConfirmed(), by=Owner.WORKFLOW)).record.state is S.RUNNING

    async def test_an_unreadable_attempt_fences_its_own_task_only(self, journal: _Journal) -> None:
        damaged = await journal.attempt_in(S.RUNNING)
        journal.clock.advance(1)
        intact = await journal.attempt_in(S.SETTLED, spec=attempt_spec(task='77'))
        with journal.raw() as conn:
            conn.execute(
                "UPDATE attempts SET record = json_remove(record, '$.worker') WHERE task_id = ?", (TASK,))
        ledger = journal.open()
        decision = await ledger.decide(PROJECT, TASK, live_claimants=())
        assert (decision.step, decision.fenced) == (RecoveryStep.REPAIR_JOURNAL, True)
        assert str(damaged.identity.request_id) in decision.detail
        assert not (await ledger.decide(PROJECT, '77', live_claimants=())).fenced
        assert await _refusal(ledger.acquire(attempt_spec(generation=2), binding(), slots=9)) is Refusal.OWNED
        snapshot = await ledger.snapshot()
        assert snapshot.attempts == (intact,)
        [unreadable] = snapshot.unreadable
        assert (unreadable.request_id, unreadable.generation) == (str(damaged.ref.request_id), 1)
        assert (unreadable.project_id, unreadable.task_id) == (PROJECT, TASK)
        assert 'worker' in unreadable.detail

    async def test_waiting_for_the_store_leaves_the_event_loop_free(self, journal: _Journal) -> None:
        running = await journal.attempt_in(S.RUNNING)
        with closing(sqlite3.connect(journal.path, isolation_level=None)) as blocker:
            blocker.execute('BEGIN IMMEDIATE')
            renewing = asyncio.create_task(journal.open().apply(running.ref, LeaseRenewed(), by=Owner.WORKFLOW))
            # On the loop, the call would wait out its busy timeout before this line and fail.
            await asyncio.sleep(0)
            blocker.execute('ROLLBACK')
            assert (await renewing).changed
