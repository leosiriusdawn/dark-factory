"""server/add_memory_replay.py: an identical add_memory never writes twice within its window."""

import asyncio
import math
from datetime import UTC, datetime, timedelta

import pytest
import pytest_asyncio
from shared.testing_virtual_clock import virtual_clock_test

from fused_memory.config.schema import ServerConfig, WriteJournalConfig
from fused_memory.server.add_memory_replay import (
    AddMemoryReplay,
    ReplaySource,
    WriteOutcome,
    write_key,
)
from fused_memory.services.write_journal import WriteJournal

ONE_HOUR = timedelta(hours=1)
# The deadline is not the behaviour under test: a joined or recorded call waits for its flight.
NO_DEADLINE = math.inf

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
    'content': 'the replay never writes twice',
    'metadata': {'topic': 'replay', 'source': 'test'},
    'entities': [{'kind': 'task', 'id': 1}],
}


@pytest_asyncio.fixture
async def journal(tmp_path):
    j = WriteJournal(tmp_path / 'replay_wj')
    await j.initialize()
    yield j
    await j.close()


class FakeWrite:
    """An add_memory body: counts its calls and, when gated, waits on ``gate`` after setting ``entered``."""

    def __init__(self, ack=None, *, gated: bool = False, raises: BaseException | None = None):
        self.ack = LANDED_ACK if ack is None else ack
        self.calls = 0
        self.entered = asyncio.Event()
        self.gate = asyncio.Event()
        if not gated:
            self.gate.set()
        self.raises = raises

    async def __call__(self) -> dict:
        self.calls += 1
        self.entered.set()
        await self.gate.wait()
        if self.raises is not None:
            raise self.raises
        return dict(self.ack)


async def drain_flights() -> None:
    """Let every write the replay is still flying run to completion."""
    pending = asyncio.all_tasks() - {asyncio.current_task()}
    await asyncio.gather(*pending, return_exceptions=True)


def a_key(**overrides) -> str:
    return write_key(**{**KEY_FIELDS, **overrides})


class TestWriteKey:
    def test_identical_inputs_give_an_identical_key(self):
        assert a_key() == a_key()

    @pytest.mark.parametrize(
        ('field', 'value'),
        [
            ('content', 'the replay never writes twice!'),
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


class TestAFreshWrite:
    @pytest.mark.asyncio
    async def test_the_first_call_writes_once_and_returns_its_ack_unchanged(self, journal):
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)
        write = FakeWrite()

        ack = await replay.run(a_key(), write)

        assert write.calls == 1
        assert ack == LANDED_ACK
        assert 'write_outcome' not in ack


class TestSingleFlight:
    @pytest.mark.asyncio
    async def test_a_concurrent_identical_call_joins_the_write_in_flight(self, journal):
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)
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
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)
        write = FakeWrite(gated=True)
        key = a_key()

        caller = asyncio.create_task(replay.run(key, write))
        await write.entered.wait()
        caller.cancel()
        write.gate.set()
        await drain_flights()

        retry = await replay.run(key, write)

        assert caller.cancelled()
        assert write.calls == 1
        assert retry['write_outcome'] == WriteOutcome.REPLAYED
        assert retry['replay_source'] == ReplaySource.RECORDED
        assert retry['memory_ids'] == ['m-1']


class TestTheRecord:
    @pytest.mark.asyncio
    async def test_a_restarted_server_replays_the_recorded_ack(self, journal):
        key = a_key()
        await AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE).run(
            key, FakeWrite()
        )
        restarted_write = FakeWrite()

        ack = await AddMemoryReplay(
            journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE
        ).run(key, restarted_write)

        assert restarted_write.calls == 0
        assert ack['memory_ids'] == ['m-1']
        assert ack['write_outcome'] == WriteOutcome.REPLAYED
        assert ack['replay_source'] == ReplaySource.RECORDED

    @pytest.mark.asyncio
    async def test_a_record_older_than_the_window_is_not_replayed(self, journal):
        key = a_key()
        await AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE).run(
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
        await AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE).run(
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

        ack = await AddMemoryReplay(
            journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE
        ).run(key, write)

        assert write.calls == 2
        assert 'write_outcome' not in ack


class TestWhatIsNotRecorded:
    @pytest.mark.parametrize(
        'ack',
        [
            {'error': 'refused', 'error_type': 'ProceduralKnowledgeNearDuplicateWriteRejected'},
            {**LANDED_ACK, 'memory_ids': [], 'stores_written': []},
            {**LANDED_ACK, 'memory_ids': [], 'stores_written': [], 'store_errors': {'mem0': 'boom'}},
        ],
        ids=['a-gate-rejection', 'no-store-reached', 'only-store-errors'],
    )
    @pytest.mark.asyncio
    async def test_an_ack_that_reached_no_store_is_returned_and_not_replayed(self, journal, ack):
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)
        write = FakeWrite(ack)
        key = a_key()

        first = await replay.run(key, write)
        second = await replay.run(key, write)

        assert first == second == ack
        assert write.calls == 2

    @pytest.mark.asyncio
    async def test_a_failed_write_propagates_and_is_retried_afresh(self, journal):
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)
        failing = FakeWrite(raises=RuntimeError('mem0 down'))
        key = a_key()

        with pytest.raises(RuntimeError, match='mem0 down'):
            await replay.run(key, failing)
        await drain_flights()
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
        replay = AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE)

        with pytest.raises(SystemExit, match='escaped the write'):
            await replay.run(a_key(), FakeWrite(raises=SystemExit('escaped the write')))
        await drain_flights()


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
        await drain_flights()
        # A zero deadline expires before any journal read can answer, so the
        # follow-up is served by a server whose deadline the record beats.
        retry = await AddMemoryReplay(
            journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE
        ).run(key, write)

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
        await AddMemoryReplay(journal, window=ONE_HOUR, deadline_seconds=NO_DEADLINE).run(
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
        await drain_flights()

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
