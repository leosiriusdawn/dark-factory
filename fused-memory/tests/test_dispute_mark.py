"""The dispute mark: its two keys' standing in the metadata vocabulary, and
``services/dispute_mark.py``'s two entry points at their public seams:
``mark_disputed`` (the tool path) and ``mark_disputed_after_retry`` (the retry
pass, once a deferred write lands)."""

from __future__ import annotations

import asyncio
import copy
import json
from typing import Any

import pytest

from fused_memory.memory_metadata import (
    DISPUTED_BY_METADATA_KEY,
    DISPUTES_METADATA_KEY,
    child_parent_id,
    classify_unknown_keys,
    disputed_record_id,
    validate_memory_metadata,
)
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import AddMemoryResponse
from fused_memory.services.dispute_mark import (
    DISPUTE_ACK_KEY,
    DisputeMark,
    DisputeStatus,
    DisputeUnmarkedReason,
    mark_disputed,
    mark_disputed_after_retry,
)
from fused_memory.services.mem0_add_outcome import Mem0AddOutcome
from fused_memory.services.supersession_mark import MARK_RETRY_SOURCE

PROJECT_ID = 'dark_factory'
NEW_ID = '0f6c2a4e-8b1d-4c3e-9a7f-5d2e1b0c9a8f'
NEW_ID2 = '99999999-aaaa-4bbb-8ccc-dddddddddddd'
OLD = '11111111-2222-3333-4444-555555555555'
_LOGGER = 'fused_memory.services.dispute_mark'


class TestTheMarkKeysAreQuietVocabulary:
    @pytest.mark.parametrize(
        'metadata',
        [{DISPUTED_BY_METADATA_KEY: [NEW_ID]}, {DISPUTES_METADATA_KEY: OLD}],
        ids=['disputed-by', 'disputes'],
    )
    def test_neither_key_is_a_violation_or_an_unknown_key(self, metadata):
        assert validate_memory_metadata(metadata) == []
        assert classify_unknown_keys(metadata) == []

    def test_the_disputed_record_is_read_back(self):
        assert disputed_record_id({DISPUTES_METADATA_KEY: OLD}) == OLD

    @pytest.mark.parametrize(
        'metadata',
        [
            None,
            OLD,
            {},
            {'topic': 't'},
            {DISPUTES_METADATA_KEY: None},
            {DISPUTES_METADATA_KEY: ''},
            {DISPUTES_METADATA_KEY: [OLD]},
        ],
        ids=['none', 'str', 'empty', 'absent-key', 'null-value', 'empty-str', 'list-value'],
    )
    def test_anything_else_names_no_disputed_record(self, metadata: Any):
        assert disputed_record_id(metadata) is None

    def test_the_disputed_record_is_not_a_parent(self):
        assert child_parent_id({DISPUTES_METADATA_KEY: OLD, 'kind': 'amendment'}) is None


class _Store:
    """Mem0 as a mark sees it: a by-id read, and a metadata-merging update that yields first."""

    def __init__(self, **metadata_by_id: dict[str, Any]) -> None:
        self.metadata = metadata_by_id
        self.patches: list[dict[str, Any]] = []
        self.read_failure: Exception | None = None
        self.patch_failure: Exception | None = None
        self.patch_refusal: dict[str, Any] | None = None

    async def get_memory_by_id(self, *, project_id: str, memory_id: str) -> dict[str, Any] | None:
        if self.read_failure is not None:
            raise self.read_failure
        if memory_id not in self.metadata:
            return None
        record = {'id': memory_id, 'content': 'text', 'metadata': copy.deepcopy(self.metadata[memory_id])}
        await asyncio.sleep(0)
        return record

    async def update_memory(self, **kwargs: Any) -> object:
        self.patches.append(kwargs)
        await asyncio.sleep(0)
        if self.patch_failure is not None:
            raise self.patch_failure
        if self.patch_refusal is not None:
            return self.patch_refusal
        self.metadata[kwargs['memory_id']].update(kwargs['metadata_patch'])
        return {'status': 'updated', 'store': 'mem0'}


def _store_with_old(**metadata: Any) -> _Store:
    return _Store(**{OLD: metadata})


def _written(*memory_ids: str) -> AddMemoryResponse:
    return AddMemoryResponse(memory_ids=list(memory_ids), stores_written=[SourceStore.mem0])


async def _mark(
    store: _Store, metadata: Any, written: AddMemoryResponse | None = None,
) -> DisputeMark | None:
    return await mark_disputed(
        store,
        metadata=metadata,
        written=written if written is not None else _written(NEW_ID),
        project_id=PROJECT_ID,
        agent_id='claude-interactive',
        session_id='session-1',
        causation_id='cause-1',
        source='mcp_tool',
    )


async def _mark_old(store: _Store, written: AddMemoryResponse | None = None) -> DisputeMark:
    mark = await _mark(store, {DISPUTES_METADATA_KEY: OLD}, written)
    assert mark is not None
    return mark


class TestMarkDisputed:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'metadata',
        [None, {}, {'topic': 't'}, {'supersedes': [OLD]}, {'parent_id': OLD}],
        ids=['none', 'empty', 'other-key', 'supersedes', 'parent'],
    )
    async def test_a_write_that_disputes_nothing_never_touches_the_store(self, metadata) -> None:
        store = _store_with_old()
        store.read_failure = AssertionError('the store was read')

        assert await _mark(store, metadata) is None
        assert store.patches == []

    @pytest.mark.asyncio
    async def test_the_disputed_record_is_marked_with_the_new_id(self) -> None:
        store = _store_with_old(topic='t')

        mark = await _mark_old(store)

        assert store.metadata[OLD] == {'topic': 't', DISPUTED_BY_METADATA_KEY: [NEW_ID]}
        assert mark == DisputeMark(
            disputes=OLD, disputed_by=NEW_ID, status=DisputeStatus.MARKED,
        )

    @pytest.mark.asyncio
    async def test_the_mark_is_one_metadata_only_patch_under_the_calls_attribution(self) -> None:
        store = _store_with_old()

        await _mark_old(store)

        assert store.patches == [{
            'memory_id': OLD,
            'project_id': PROJECT_ID,
            'content': None,
            'metadata_patch': {DISPUTED_BY_METADATA_KEY: [NEW_ID]},
            'metadata_mode': 'merge',
            'agent_id': 'claude-interactive',
            'session_id': 'session-1',
            'causation_id': 'cause-1',
            '_source': 'mcp_tool',
        }]

    @pytest.mark.asyncio
    async def test_a_second_dispute_joins_the_first(self) -> None:
        store = _store_with_old()

        await _mark_old(store, _written(NEW_ID))
        await _mark_old(store, _written(NEW_ID2))

        assert store.metadata[OLD][DISPUTED_BY_METADATA_KEY] == [NEW_ID, NEW_ID2]

    @pytest.mark.asyncio
    async def test_the_same_dispute_is_listed_once(self) -> None:
        store = _store_with_old()

        await _mark_old(store)
        mark = await _mark_old(store)

        assert store.metadata[OLD][DISPUTED_BY_METADATA_KEY] == [NEW_ID]
        assert mark.status == DisputeStatus.MARKED

    @pytest.mark.asyncio
    async def test_two_concurrent_disputes_are_both_kept(self) -> None:
        store = _store_with_old()

        await asyncio.gather(
            _mark_old(store, _written(NEW_ID)), _mark_old(store, _written(NEW_ID2)),
        )

        assert sorted(store.metadata[OLD][DISPUTED_BY_METADATA_KEY]) == sorted([NEW_ID, NEW_ID2])

    @pytest.mark.asyncio
    async def test_a_write_pending_retry_is_reported_and_marks_nothing_yet(self) -> None:
        store = _store_with_old()
        pending = AddMemoryResponse(memory_ids=[], stores_pending_retry=[SourceStore.mem0])

        mark = await _mark_old(store, pending)

        assert store.patches == []
        assert mark == DisputeMark(
            disputes=OLD, disputed_by=None, status=DisputeStatus.PENDING_RETRY,
        )


def _unreadable() -> _Store:
    store = _store_with_old(**{DISPUTED_BY_METADATA_KEY: [NEW_ID2]})
    store.read_failure = TimeoutError('qdrant timeout')
    return store


def _refusing() -> _Store:
    store = _store_with_old()
    store.patch_refusal = {'error_type': 'MemoryNotFound', 'error': 'no such memory'}
    return store


def _raising() -> _Store:
    store = _store_with_old()
    store.patch_failure = RuntimeError('qdrant timeout')
    return store


class TestAFailedMarkIsReportedNeverRaised:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('make_store', 'written', 'reason', 'error'),
        [
            (_store_with_old, _written(), DisputeUnmarkedReason.NO_DISPUTING_RECORD, '0 Mem0 ids'),
            (
                _store_with_old,
                _written(NEW_ID, NEW_ID2),
                DisputeUnmarkedReason.NO_DISPUTING_RECORD,
                '2 Mem0 ids',
            ),
            (_unreadable, _written(NEW_ID), DisputeUnmarkedReason.READ_FAILED, 'TimeoutError'),
            (_Store, _written(NEW_ID), DisputeUnmarkedReason.RECORD_GONE, OLD),
            (_refusing, _written(NEW_ID), DisputeUnmarkedReason.PATCH_FAILED, 'MemoryNotFound'),
            (_raising, _written(NEW_ID), DisputeUnmarkedReason.PATCH_FAILED, 'RuntimeError'),
        ],
        ids=['no-id', 'two-ids', 'unreadable', 'gone', 'refused-patch', 'raising-patch'],
    )
    async def test_the_reason_is_typed_and_logged(
        self, make_store, written, reason, error, caplog,
    ) -> None:
        with caplog.at_level('INFO', logger=_LOGGER):
            mark = await _mark_old(make_store(), written)

        assert (mark.disputes, mark.status, mark.reason) == (OLD, DisputeStatus.UNMARKED, reason)
        assert mark.error is not None and error in mark.error
        [line] = caplog.records
        assert line.levelname == 'WARNING'
        assert OLD in line.getMessage() and reason.value in line.getMessage()

    @pytest.mark.asyncio
    async def test_a_record_that_cannot_be_read_is_not_overwritten(self) -> None:
        store = _unreadable()

        await _mark_old(store)

        assert store.patches == []
        assert store.metadata[OLD] == {DISPUTED_BY_METADATA_KEY: [NEW_ID2]}


class TestTheAckShape:
    @pytest.mark.asyncio
    async def test_a_marked_record(self) -> None:
        ack = (await _mark_old(_store_with_old())).to_ack()

        assert ack == {
            DISPUTE_ACK_KEY: {'disputes': OLD, 'disputed_by': NEW_ID, 'status': 'marked'},
        }
        assert type(ack[DISPUTE_ACK_KEY]['status']) is str

    @pytest.mark.asyncio
    async def test_an_unmarked_record_says_why(self) -> None:
        ack = (await _mark_old(_refusing())).to_ack()

        assert ack == {
            DISPUTE_ACK_KEY: {
                'disputes': OLD,
                'disputed_by': NEW_ID,
                'status': 'unmarked',
                'reason': 'patch_failed',
                'error': 'MemoryNotFound: no such memory',
            },
        }
        assert type(ack[DISPUTE_ACK_KEY]['reason']) is str


def _intent(metadata: dict[str, Any], *, project_id: str | None = 'reify') -> dict[str, Any]:
    """A ``mem0_intents`` row as the journal hands it back: metadata is a JSON column."""
    return {
        'id': 'intent-1',
        'write_op_id': 'op-1',
        'project_id': project_id,
        'agent_id': 'claude-task-9',
        'session_id': 'session-9',
        'causation_id': 'cause-9',
        'category': 'procedural_knowledge',
        'content': 'the disputing claim',
        'metadata': json.dumps(metadata),
        'status': 'retrying',
    }


def _landed(*memory_ids: str) -> Mem0AddOutcome:
    return Mem0AddOutcome(memory_ids=memory_ids, empty_result_error=None)


class TestMarkDisputedAfterRetry:
    @pytest.mark.asyncio
    async def test_the_record_is_marked_under_the_intents_attribution(self) -> None:
        store = _store_with_old(**{DISPUTED_BY_METADATA_KEY: [NEW_ID2]})

        mark = await mark_disputed_after_retry(
            store, _intent({DISPUTES_METADATA_KEY: OLD, 'topic': 't'}), _landed(NEW_ID),
        )

        [patch] = store.patches
        assert patch['metadata_patch'] == {DISPUTED_BY_METADATA_KEY: [NEW_ID2, NEW_ID]}
        assert patch['project_id'] == 'reify'
        assert patch['agent_id'] == 'claude-task-9'
        assert patch['session_id'] == 'session-9'
        assert patch['causation_id'] == 'cause-9'
        assert patch['_source'] == MARK_RETRY_SOURCE
        assert mark == DisputeMark(
            disputes=OLD, disputed_by=NEW_ID, status=DisputeStatus.MARKED,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize('metadata', [{}, {'supersedes': [OLD]}], ids=['empty', 'supersedes'])
    async def test_an_intent_that_disputes_nothing_marks_nothing(self, metadata) -> None:
        store = _store_with_old()

        assert await mark_disputed_after_retry(store, _intent(metadata), _landed(NEW_ID)) is None
        assert store.patches == []

    @pytest.mark.asyncio
    async def test_without_a_landed_id_nothing_is_patched(self) -> None:
        store = _store_with_old()

        mark = await mark_disputed_after_retry(
            store, _intent({DISPUTES_METADATA_KEY: OLD}), _landed(),
        )

        assert mark is not None
        assert mark.reason == DisputeUnmarkedReason.NO_DISPUTING_RECORD
        assert store.patches == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('project_id', [None, ''], ids=['missing', 'empty'])
    async def test_an_intent_naming_no_project_is_not_marked_in_a_default_one(
        self, project_id,
    ) -> None:
        store = _store_with_old()

        mark = await mark_disputed_after_retry(
            store, _intent({DISPUTES_METADATA_KEY: OLD}, project_id=project_id), _landed(NEW_ID),
        )

        assert mark is not None
        assert mark.reason == DisputeUnmarkedReason.NO_PROJECT_ID
        assert store.patches == []
