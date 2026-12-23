"""Tests for the server-assigned topic ordinal (task 5483).

Driven through the module's public seam with a plain fake reader rather than
``AsyncMock``: the allocator depends on one narrow read, so the fake states
exactly the rows a topic holds and records how it was asked for them.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock

import pytest

from fused_memory.server.topic_ordinal import (
    TOPIC_ORDINAL_METADATA_KEY,
    TopicOrdinal,
    TopicOrdinalAllocator,
    TopicOrdinalUnavailable,
    TopicOrdinalUnavailableReason,
    ordinal_topic,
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


class _ScriptedReader:
    """A reader whose answer is computed from the limit it was asked with, or raised."""

    def __init__(self, respond: Callable[[int], Any]) -> None:
        self._respond = respond

    async def get_memories_by_metadata(
        self, *, project_id: str, filters: dict, limit: int,
    ) -> list[dict]:
        return self._respond(limit)


def _raising(exc: BaseException) -> Callable[[int], Any]:
    def respond(limit: int) -> Any:
        raise exc

    return respond


_UNREADABLE_MEMBERSHIP = [
    pytest.param(
        _raising(RuntimeError('qdrant unavailable')),
        TopicOrdinalUnavailableReason.READ_FAILED,
        id='raises',
    ),
    pytest.param(
        _raising(TimeoutError()), TopicOrdinalUnavailableReason.READ_FAILED, id='times_out',
    ),
    pytest.param(
        _raising(TypeError("unexpected keyword argument 'filters'")),
        TopicOrdinalUnavailableReason.READ_FAILED,
        id='raises_a_wiring_error',
    ),
    pytest.param(
        lambda limit: MagicMock(),
        TopicOrdinalUnavailableReason.NOT_A_LIST,
        id='returns_a_non_list',
    ),
    pytest.param(
        _legacy_rows, TopicOrdinalUnavailableReason.WINDOW_FULL, id='returns_a_full_window',
    ),
]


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

    @pytest.mark.asyncio
    async def test_one_row_short_of_the_scan_window_is_still_numbered(self):
        asked_limits: list[int] = []

        def respond(limit: int) -> list[dict]:
            asked_limits.append(limit)
            return _legacy_rows(limit - 1)

        outcome = await TopicOrdinalAllocator().allocate(
            _ScriptedReader(respond), project_id=PROJECT, topic=TOPIC,
        )

        [limit] = asked_limits
        assert isinstance(outcome, TopicOrdinal)
        assert (outcome.ordinal, outcome.members_before) == (limit, limit - 1)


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


class TestFailOpen:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('respond', 'reason'), _UNREADABLE_MEMBERSHIP)
    async def test_unreadable_membership_is_unavailable_and_stamps_nothing(
        self, respond, reason,
    ):
        outcome = await TopicOrdinalAllocator().allocate(
            _ScriptedReader(respond), project_id=PROJECT, topic=TOPIC,
        )

        assert isinstance(outcome, TopicOrdinalUnavailable)
        assert (outcome.topic, outcome.reason) == (TOPIC, reason)
        metadata = {'topic': TOPIC, 'source': 'notes'}
        assert outcome.stamped(metadata) == {'topic': TOPIC, 'source': 'notes'}
        assert outcome.to_ack() == {'topic': TOPIC, 'unavailable': reason.value}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('respond', 'reason'), _UNREADABLE_MEMBERSHIP)
    async def test_an_unavailable_allocation_does_not_advance_the_high_water(
        self, respond, reason,
    ):
        allocator = TopicOrdinalAllocator()
        await allocator.allocate(_ScriptedReader(respond), project_id=PROJECT, topic=TOPIC)

        outcome = await _allocate(allocator, _FakeReader(_legacy_rows(25)))

        assert outcome.ordinal == 26


_LOGGER_NAME = 'fused_memory.server.topic_ordinal'


def _logged_levels(caplog: pytest.LogCaptureFixture) -> list[int]:
    return [record.levelno for record in caplog.records if record.name == _LOGGER_NAME]


class TestAPersistentFailOpenIsLoud:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('exc', 'level'),
        [
            pytest.param(RuntimeError('qdrant unavailable'), logging.WARNING, id='transient'),
            pytest.param(TypeError('bad signature'), logging.ERROR, id='type-error'),
            pytest.param(AttributeError('no such method'), logging.ERROR, id='attribute-error'),
            pytest.param(NameError('undefined'), logging.ERROR, id='name-error'),
        ],
    )
    async def test_a_wiring_error_is_logged_at_error_and_a_transient_one_at_warning(
        self, caplog, exc, level,
    ):
        caplog.set_level(logging.WARNING, logger=_LOGGER_NAME)

        await TopicOrdinalAllocator().allocate(
            _ScriptedReader(_raising(exc)), project_id=PROJECT, topic=TOPIC,
        )

        assert _logged_levels(caplog) == [level]

    @pytest.mark.asyncio
    async def test_a_full_window_is_logged_at_error_once_per_project_and_topic(self, caplog):
        caplog.set_level(logging.WARNING, logger=_LOGGER_NAME)
        allocator = TopicOrdinalAllocator()
        full = _ScriptedReader(_legacy_rows)

        await allocator.allocate(full, project_id=PROJECT, topic='a')
        await allocator.allocate(full, project_id=PROJECT, topic='a')
        await allocator.allocate(full, project_id=PROJECT, topic='b')
        await allocator.allocate(full, project_id='other', topic='a')

        assert _logged_levels(caplog) == [
            logging.ERROR, logging.WARNING, logging.ERROR, logging.ERROR,
        ]


_TOPIC_META = {'topic': TOPIC}


@pytest.mark.parametrize(
    ('metadata', 'category', 'dual_write', 'expected'),
    [
        pytest.param(_TOPIC_META, 'procedural_knowledge', False, TOPIC, id='procedural'),
        pytest.param(_TOPIC_META, 'preferences_and_norms', False, TOPIC, id='preferences'),
        pytest.param(_TOPIC_META, 'observations_and_summaries', False, TOPIC, id='observations'),
        pytest.param(
            _TOPIC_META, 'decisions_and_rationale', True, TOPIC, id='graphiti-dual-write',
        ),
        pytest.param(None, 'procedural_knowledge', False, None, id='no-metadata'),
        pytest.param({'source': 'notes'}, 'procedural_knowledge', False, None, id='no-topic'),
        pytest.param({'topic': 7}, 'procedural_knowledge', False, None, id='non-str-topic'),
        pytest.param(
            {'topic': 'Not A Slug'}, 'procedural_knowledge', False, None, id='invalid-slug',
        ),
        pytest.param(_TOPIC_META, None, False, None, id='no-category'),
        pytest.param(_TOPIC_META, None, True, None, id='no-category-dual-write'),
        pytest.param(
            _TOPIC_META, 'decisions_and_rationale', False, None, id='graphiti-decisions',
        ),
        pytest.param(_TOPIC_META, 'entities_and_relations', False, None, id='graphiti-entities'),
        pytest.param(_TOPIC_META, 'temporal_facts', False, None, id='graphiti-temporal'),
    ],
)
def test_only_a_valid_topic_on_an_explicit_mem0_write_is_numbered(
    metadata, category, dual_write, expected,
):
    assert ordinal_topic(metadata, category=category, dual_write=dual_write) == expected
