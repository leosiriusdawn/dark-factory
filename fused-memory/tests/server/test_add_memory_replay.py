"""server/add_memory_replay.py: an identical add_memory does not write twice within its window."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from shared.testing_virtual_clock import virtual_clock_test

from fused_memory.config.schema import ServerConfig, WriteJournalConfig
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import AddMemoryResponse
from fused_memory.server.add_memory_replay import (
    AddMemoryReplay,
    ReplaySource,
    WriteAttempt,
    WriteOutcome,
    write_key,
)
from server.add_memory_replay_harness import NO_DEADLINE, ONE_HOUR, open_journal, patient_replay

LANDED_ACK = {
    'memory_ids': ['m-1'],
    'stores_written': ['mem0'],
    'stores_queued': [],
    'stores_pending_retry': [],
    'store_errors': {},
    'category': 'observations_and_summaries',
    'message': "Memory written to ['mem0']",
    'classification_fallback': None,
}

KEY_FIELDS = {
    'project_id': 'dark_factory',
    'agent_id': 'claude-task-1',
    'category': 'observations_and_summaries',
    'dual_write': False,
    'content': 'the replay does not write twice',
    'metadata': {'topic': 'replay', 'source': 'test'},
    'entities': [{'kind': 'task', 'id': 1}],
}


REJECTION = {'error': 'refused', 'error_type': 'ProceduralKnowledgeNearDuplicateWriteRejected'}


@pytest_asyncio.fixture
async def journal(tmp_path):
    async with open_journal(tmp_path / 'replay_wj') as j:
        yield j


class FakeWrite:
    """An add_memory body: counts its calls and, when gated, waits on ``gate`` after setting ``entered``.

    ``finished`` is set as the body returns, so a waiter wakes before the replay
    has seen the write end.
    """

    def __init__(
        self,
        ack=None,
        *,
        reached_a_store: bool = True,
        gated: bool = False,
        raises: BaseException | None = None,
    ):
        self.ack = LANDED_ACK if ack is None else ack
        self.reached_a_store = reached_a_store
        self.calls = 0
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()
        self.finished = asyncio.Event()
        if not gated:
            self.gate.set()
        self.raises = raises

    async def __call__(self) -> WriteAttempt:
        self.calls += 1
        self.entered.set()
        await self.gate.wait()
        if self.raises is not None:
            raise self.raises
        self.finished.set()
        return WriteAttempt(dict(self.ack), reached_a_store=self.reached_a_store)


def a_key(**overrides) -> str:
    return write_key(**{**KEY_FIELDS, **overrides})


class TestWriteKey:
    def test_identical_inputs_give_an_identical_key(self):
        assert a_key() == a_key()

    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('content', 'the replay does not write twice!'),
            ('agent_id', 'claude-task-2'),
            ('project_id', 'reify'),
            ('category', 'procedural_knowledge'),
            ('dual_write', True),
            ('metadata', {'topic': 'replay', 'source': 'other'}),
            ('entities', [{'kind': 'task', 'id': 2}]),
        ],
    )
    def test_any_stored_argument_changes_the_key(self, field, value):
        assert a_key(**{field: value}) != a_key()

    def test_metadata_key_order_does_not_change_the_key(self):
        assert a_key(metadata={'source': 'test', 'topic': 'replay'}) == a_key()

    def test_a_causation_id_does_not_change_the_key(self):
        first = a_key(metadata={**KEY_FIELDS['metadata'], '_causation_id': 'c-1'})
        second = a_key(metadata={**KEY_FIELDS['metadata'], '_causation_id': 'c-2'})
        assert first == second == a_key()


class TestWriteAttempt:
    @pytest.mark.parametrize(
        ('response', 'reached'),
        [
            (AddMemoryResponse(memory_ids=['m-1'], stores_written=[SourceStore.mem0]), True),
            (AddMemoryResponse(store_errors={SourceStore.mem0: 'boom'}), False),
            (MagicMock(), False),
        ],
        ids=['a-store-written', 'only-store-errors', 'not-a-response'],
    )
    def test_a_written_attempt_reached_a_store_as_its_response_reports(self, response, reached):
        assert WriteAttempt.written({}, response).reached_a_store is reached

    def test_a_refused_attempt_reached_no_store(self):
        assert WriteAttempt.refused(REJECTION).reached_a_store is False


class TestAFreshWrite:
    @pytest.mark.asyncio
    async def test_the_first_call_writes_once_and_returns_its_ack_unchanged(self, journal):
        replay = patient_replay(journal)
        write = FakeWrite()

        ack = await replay.run(a_key(), write)

        assert write.calls == 1
        assert ack == LANDED_ACK
        assert 'write_outcome' not in ack


class TestSingleFlight:
    @pytest.mark.asyncio
    async def test_a_concurrent_identical_call_joins_the_write_in_flight(self, journal):
        replay = patient_replay(journal)
        write = FakeWrite(gated=True)
        key = a_key()

        first = asyncio.create_task(replay.run(key, write))
        await write.entered.wait()
        second = asyncio.create_task(replay.run(key, write))
        write.gate.set()
        first_ack, second_ack = await asyncio.gather(first, second)

        assert write.calls == 1
        assert first_ack['memory_ids'] == second_ack['memory_ids'] == ['m-1']
        assert second_ack['write_outcome'] == WriteOutcome.REPLAYED
        assert second_ack['replay_source'] == ReplaySource.IN_FLIGHT
        assert second_ack['write_key'] == key

    @pytest.mark.asyncio
    async def test_a_caller_giving_up_does_not_abort_the_write(self, journal):
        replay = patient_replay(journal)
        write = FakeWrite(gated=True)
        key = a_key()

        caller = asyncio.create_task(replay.run(key, write))
        await write.entered.wait()
        caller.cancel()
        write.gate.set()
        await replay.wait_idle()

        retry = await replay.run(key, write)

        assert caller.cancelled()
        assert write.calls == 1
        assert retry['write_outcome'] == WriteOutcome.REPLAYED
        assert retry['replay_source'] == ReplaySource.RECORDED
        assert retry['memory_ids'] == ['m-1']

    @pytest.mark.asyncio
    async def test_giving_up_on_wait_idle_does_not_abort_the_write(self, journal):
        replay = patient_replay(journal)
        write = FakeWrite(gated=True)

        caller = asyncio.create_task(replay.run(a_key(), write))
        await write.entered.wait()
        waiter = asyncio.create_task(replay.wait_idle())
        await asyncio.sleep(0)
        waiter.cancel()
        write.gate.set()
        ack = await caller

        assert waiter.cancelled()
        assert ack == LANDED_ACK

    @pytest.mark.asyncio
    async def test_a_call_joining_a_rejected_write_shares_the_rejection_unmarked(self, journal):
        replay = patient_replay(journal)
        write = FakeWrite(REJECTION, reached_a_store=False, gated=True)
        key = a_key()

        first = asyncio.create_task(replay.run(key, write))
        await write.entered.wait()
        second = asyncio.create_task(replay.run(key, write))
        write.gate.set()
        first_ack, second_ack = await asyncio.gather(first, second)

        assert write.calls == 1
        assert first_ack == second_ack == REJECTION
        assert first_ack is not second_ack

    @pytest.mark.asyncio
    async def test_a_call_after_the_write_finished_does_not_join_it(self, journal):
        """A call arriving before the replay has cleared a finished write runs the gates again."""
        replay = patient_replay(journal)
        write = FakeWrite(REJECTION, reached_a_store=False, gated=True)
        key = a_key()

        async def as_the_write_returns():
            await write.finished.wait()
            return await replay.run(key, write)

        first = asyncio.create_task(replay.run(key, write))
        await write.entered.wait()
        second = asyncio.create_task(as_the_write_returns())
        write.gate.set()
        await asyncio.gather(first, second)

        assert write.calls == 2


class TestTheRecord:
    @pytest.mark.asyncio
    async def test_a_restarted_server_replays_the_recorded_ack(self, journal):
        key = a_key()
        await patient_replay(journal).run(
            key, FakeWrite()
        )
        restarted_write = FakeWrite()

        ack = await patient_replay(journal).run(key, restarted_write)

        assert restarted_write.calls == 0
        assert ack['memory_ids'] == ['m-1']
        assert ack['write_outcome'] == WriteOutcome.REPLAYED
        assert ack['replay_source'] == ReplaySource.RECORDED

    @pytest.mark.asyncio
    async def test_a_record_older_than_the_window_is_not_replayed(self, journal):
        key = a_key()
        await patient_replay(journal).run(
            key, FakeWrite()
        )
        later = AddMemoryReplay(
            journal,
            window=ONE_HOUR,
            deadline_seconds=NO_DEADLINE,
            clock=lambda: datetime.now(UTC) + timedelta(hours=2),
        )
        write = FakeWrite()

        ack = await later.run(key, write)

        assert write.calls == 1
        assert 'write_outcome' not in ack

    @pytest.mark.asyncio
    async def test_a_write_after_the_window_renews_the_record(self, journal):
        key = a_key()
        write = FakeWrite()
        await patient_replay(journal).run(
            key, write
        )
        later = AddMemoryReplay(
            journal,
            window=ONE_HOUR,
            deadline_seconds=NO_DEADLINE,
            clock=lambda: datetime.now(UTC) + timedelta(hours=2),
        )

        fresh = await later.run(key, write)

        assert write.calls == 2
        assert 'write_outcome' not in fresh

        retry = await later.run(key, write)

        assert write.calls == 2
        assert retry['write_outcome'] == WriteOutcome.REPLAYED
        assert retry['replay_source'] == ReplaySource.RECORDED
        assert retry['memory_ids'] == ['m-1']

    @pytest.mark.asyncio
    async def test_the_record_is_stamped_by_the_replays_own_clock(self, journal):
        key = a_key()
        write = FakeWrite()
        earlier = AddMemoryReplay(
            journal,
            window=ONE_HOUR,
            deadline_seconds=NO_DEADLINE,
            clock=lambda: datetime.now(UTC) - timedelta(hours=2),
        )
        await earlier.run(key, write)

        ack = await patient_replay(journal).run(key, write)

        assert write.calls == 2
        assert 'write_outcome' not in ack


class TestWhatIsNotRecorded:
    @pytest.mark.parametrize(
        'ack',
        [REJECTION, {**LANDED_ACK, 'memory_ids': [], 'stores_written': []}],
        ids=['a-gate-rejection', 'no-store-reached'],
    )
    @pytest.mark.asyncio
    async def test_an_attempt_that_reached_no_store_is_returned_and_not_replayed(
        self, journal, ack
    ):
        replay = patient_replay(journal)
        write = FakeWrite(ack, reached_a_store=False)
        key = a_key()

        first = await replay.run(key, write)
        second = await replay.run(key, write)

        assert first == second == ack
        assert write.calls == 2

    @pytest.mark.asyncio
    async def test_a_failed_write_propagates_and_is_retried_afresh(self, journal):
        replay = patient_replay(journal)
        failing = FakeWrite(raises=RuntimeError('mem0 down'))
        key = a_key()

        with pytest.raises(RuntimeError, match='mem0 down'):
            await replay.run(key, failing)
        retried = FakeWrite()
        ack = await replay.run(key, retried)

        assert retried.calls == 1
        assert ack == LANDED_ACK


class TestALoopFatalEscape:
    @pytest.mark.asyncio
    async def test_a_system_exit_in_the_write_reaches_its_caller_not_the_event_loop(
        self, journal
    ):
        """The server's tool wrapper contains a SystemExit only if it surfaces in the caller."""
        replay = patient_replay(journal)

        with pytest.raises(SystemExit, match='escaped the write'):
            await replay.run(a_key(), FakeWrite(raises=SystemExit('escaped the write')))


class TestUnresolved:
    @pytest.mark.asyncio
    async def test_a_write_past_the_deadline_is_reported_unresolved_and_later_replayed(
        self, journal
    ):
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=0)
        write = FakeWrite(gated=True)
        key = a_key()

        unresolved = await replay.run(key, write)
        await write.entered.wait()
        write.gate.set()
        await replay.wait_idle()
        # A zero deadline expires before any journal read can answer, so the
        # follow-up is served by a server whose deadline the record beats.
        retry = await patient_replay(journal).run(key, write)

        assert unresolved['write_outcome'] == WriteOutcome.UNRESOLVED
        assert unresolved['write_key'] == key
        assert unresolved['memory_ids'] == []
        assert 'error' not in unresolved
        assert write.calls == 1
        assert retry['write_outcome'] == WriteOutcome.REPLAYED
        assert retry['memory_ids'] == ['m-1']


class TestFromConfig:
    @pytest.mark.asyncio
    async def test_the_window_comes_from_the_write_journal_config(self, journal):
        key = a_key()
        await patient_replay(journal).run(
            key, FakeWrite()
        )
        replay = AddMemoryReplay.from_config(
            WriteJournalConfig(add_memory_replay_window_seconds=60),
            ServerConfig(add_memory_response_deadline_seconds=NO_DEADLINE),
            journal=journal,
            clock=lambda: datetime.now(UTC) + timedelta(seconds=120),
        )
        write = FakeWrite()

        ack = await replay.run(key, write)

        assert write.calls == 1
        assert 'write_outcome' not in ack

    @virtual_clock_test
    async def test_the_deadline_comes_from_the_server_config(self):
        replay = AddMemoryReplay.from_config(
            WriteJournalConfig(),
            ServerConfig(add_memory_response_deadline_seconds=5.0),
            journal=None,
        )
        write = FakeWrite(gated=True)
        loop = asyncio.get_running_loop()
        started = loop.time()

        ack = await replay.run(a_key(), write)

        assert ack['write_outcome'] == WriteOutcome.UNRESOLVED
        assert loop.time() - started == 5.0
        write.gate.set()
        await replay.wait_idle()

    @pytest.mark.asyncio
    async def test_without_a_journal_concurrent_identical_calls_still_write_once(self):
        replay = AddMemoryReplay.from_config(
            WriteJournalConfig(),
            ServerConfig(add_memory_response_deadline_seconds=NO_DEADLINE),
            journal=None,
        )
        write = FakeWrite(gated=True)
        key = a_key()

        first = asyncio.create_task(replay.run(key, write))
        await write.entered.wait()
        second = asyncio.create_task(replay.run(key, write))
        write.gate.set()
        first_ack, second_ack = await asyncio.gather(first, second)

        assert write.calls == 1
        assert first_ack == LANDED_ACK
        assert second_ack['replay_source'] == ReplaySource.IN_FLIGHT
