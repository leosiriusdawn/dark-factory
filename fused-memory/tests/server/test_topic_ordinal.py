"""Tests for the server-assigned topic ordinal (task 5483).

Driven through the module's public seam with a plain fake reader rather than
``AsyncMock``: the allocator depends on one narrow read, so the fake states
exactly the rows a topic holds and records how it was asked for them.
"""

from __future__ import annotations

import asyncio

import pytest

from fused_memory.server.topic_ordinal import (
    TOPIC_ORDINAL_METADATA_KEY,
    TopicOrdinal,
    TopicOrdinalAllocator,
)

PROJECT = 'dark_factory'
TOPIC = 'pytest-xdist-serial-override'


def _row(index: int, **metadata: object) -> dict:
    return {
        'id': f'mem-{index}',
        'created_at': f'2026-12-09T00:00:{index:02d}+00:00',
        'metadata': {'topic': TOPIC, **metadata},
    }


def _legacy_rows(count: int) -> list[dict]:
    return [_row(i) for i in range(count)]


class _FakeReader:
    """A topic's live membership, as ``MemoryService.get_memories_by_metadata`` returns it."""

    def __init__(self, rows: list[dict], *, yield_before_returning: bool = False) -> None:
        self._rows = rows
        self._yield_before_returning = yield_before_returning
        self.calls: list[dict] = []

    async def get_memories_by_metadata(
        self, *, project_id: str, filters: dict, limit: int,
    ) -> list[dict]:
        self.calls.append({'project_id': project_id, 'filters': dict(filters), 'limit': limit})
        if self._yield_before_returning:
            await asyncio.sleep(0)
        return [dict(row) for row in self._rows]


async def _allocate(
    allocator: TopicOrdinalAllocator,
    reader: _FakeReader,
    *,
    project_id: str = PROJECT,
    topic: str = TOPIC,
) -> TopicOrdinal:
    outcome = await allocator.allocate(reader, project_id=project_id, topic=topic)
    assert isinstance(outcome, TopicOrdinal)
    return outcome


class TestAllocation:
    @pytest.mark.asyncio
    async def test_empty_topic_gets_ordinal_one_and_reads_its_membership(self):
        reader = _FakeReader([])

        outcome = await _allocate(TopicOrdinalAllocator(), reader)

        assert (outcome.topic, outcome.ordinal, outcome.members_before) == (TOPIC, 1, 0)
        [call] = reader.calls
        assert call['project_id'] == PROJECT
        assert call['filters'] == {'topic': TOPIC}
        assert call['limit'] > 0

    @pytest.mark.asyncio
    async def test_live_member_count_is_the_floor_over_unstamped_legacy_peers(self):
        outcome = await _allocate(TopicOrdinalAllocator(), _FakeReader(_legacy_rows(25)))

        assert (outcome.topic, outcome.ordinal, outcome.members_before) == (TOPIC, 26, 25)

    @pytest.mark.asyncio
    async def test_highest_stamped_ordinal_wins_over_a_count_lowered_by_deletions(self):
        rows = [
            _row(0, **{TOPIC_ORDINAL_METADATA_KEY: 3}),
            _row(1, **{TOPIC_ORDINAL_METADATA_KEY: 26}),
            _row(2),
            _row(3),
        ]

        outcome = await _allocate(TopicOrdinalAllocator(), _FakeReader(rows))

        assert (outcome.topic, outcome.ordinal, outcome.members_before) == (TOPIC, 27, 4)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('bogus', [True, '40', 9.0, 0, -5])
    async def test_a_stamped_value_that_is_not_a_positive_int_is_ignored(self, bogus):
        rows = [_row(0, **{TOPIC_ORDINAL_METADATA_KEY: bogus}), _row(1)]

        outcome = await _allocate(TopicOrdinalAllocator(), _FakeReader(rows))

        assert (outcome.topic, outcome.ordinal, outcome.members_before) == (TOPIC, 3, 2)

    @pytest.mark.asyncio
    async def test_sequential_allocations_before_the_first_write_lands_do_not_collide(self):
        allocator = TopicOrdinalAllocator()
        reader = _FakeReader(_legacy_rows(25))

        first = await _allocate(allocator, reader)
        second = await _allocate(allocator, reader)

        assert (first.ordinal, first.members_before) == (26, 25)
        assert (second.ordinal, second.members_before) == (27, 25)

    @pytest.mark.asyncio
    async def test_concurrent_allocations_reserve_after_the_read_and_do_not_collide(self):
        allocator = TopicOrdinalAllocator()
        reader = _FakeReader(_legacy_rows(25), yield_before_returning=True)

        outcomes = await asyncio.gather(
            _allocate(allocator, reader), _allocate(allocator, reader),
        )

        assert {outcome.ordinal for outcome in outcomes} == {26, 27}

    @pytest.mark.asyncio
    async def test_high_water_is_kept_per_project_and_topic(self):
        allocator = TopicOrdinalAllocator()
        reader = _FakeReader(_legacy_rows(25))

        await _allocate(allocator, reader, topic='a')
        await _allocate(allocator, reader, topic='a')
        other_topic = await _allocate(allocator, reader, topic='b')
        other_project = await _allocate(allocator, reader, project_id='other', topic='a')

        assert other_topic.ordinal == 26
        assert other_project.ordinal == 26


class TestTopicOrdinalResult:
    def test_stamped_returns_a_new_dict_carrying_the_ordinal(self):
        outcome = TopicOrdinal(topic=TOPIC, ordinal=26, members_before=25)
        metadata = {'topic': TOPIC, 'source': 'notes'}

        stamped = outcome.stamped(metadata)

        assert stamped == {'topic': TOPIC, 'source': 'notes', TOPIC_ORDINAL_METADATA_KEY: 26}
        assert stamped is not metadata
        assert metadata == {'topic': TOPIC, 'source': 'notes'}

    def test_to_ack_names_topic_ordinal_and_members_before(self):
        outcome = TopicOrdinal(topic=TOPIC, ordinal=26, members_before=25)

        assert outcome.to_ack() == {'topic': TOPIC, 'ordinal': 26, 'members_before': 25}
