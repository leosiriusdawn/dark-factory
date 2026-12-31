"""A judged contest the attach guard refuses marks the record it disputes, at the ``add_memory`` boundary.

The write is stored standalone, so without the mark nothing would tell a reader
of the disputed record that a later one disagrees. The service here is backed by
a dict of records, so what a test reads back is what the tool wrote.
"""

from __future__ import annotations

import copy
import itertools
from collections.abc import Mapping
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest

from fused_memory.memory_metadata import (
    AMENDMENT_KIND,
    DISPUTED_BY_METADATA_KEY,
    DISPUTES_METADATA_KEY,
    PARENT_ID_KEY,
    TRIAGE_CONTESTED_METADATA_KEY,
)
from fused_memory.models.enums import SourceStore
from fused_memory.models.memory import AddMemoryResponse
from fused_memory.server import tools
from fused_memory.server.grouped_read import CONTESTED_METADATA_KEY
from fused_memory.server.tools import create_mcp_server
from fused_memory.server.write_triage import (
    CANONICAL_ID_KEY,
    OUTCOME_AMENDED,
    OUTCOME_CONTESTED,
    OUTCOME_STORED,
    ROUTED_KEY,
    TriageFailOpenCounter,
    TriageJudgeVerdict,
)
from fused_memory.services.dispute_mark import DISPUTE_ACK_KEY
from fused_memory.services.memory_reads import SearchResults
from server.write_triage_harness import configure_triage_config, search_candidate

_PROJECT_ID = 'dark_factory'
_PARENT = '11111111-2222-3333-4444-555555555555'
_CHILD = '66666666-7777-4888-9999-aaaaaaaaaaaa'
_OTHER = '77777777-8888-4999-8aaa-bbbbbbbbbbbb'
_NEW_ID = 'd0000000-0000-4000-8000-{:012d}'

#: Patched at the consumer, as in test_add_memory_write_triage_gate.py.
_JUDGE_PATH = 'fused_memory.server.tools.judge_write'
_FLOOR = 0.60
_BELOW_FLOOR = 0.55
_ABOVE_FLOOR = 0.80


class _Corpus:
    """Mem0 as a dict of records, served through the service methods the tools call."""

    def __init__(self, *, triage_enabled: bool = True) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self.cosines: dict[str, float] = {}
        self.pending_retry = False
        self._ids = (_NEW_ID.format(n) for n in itertools.count(1))
        self.service = AsyncMock()
        configure_triage_config(
            self.service,
            enabled=triage_enabled,
            t_low=0.50,
            min_parent_cosine=_FLOOR,
            hoist_max_cosine_gap=0.05,
        )
        self.service.add_memory.side_effect = self._add
        self.service.update_memory.side_effect = self._update
        self.service.get_memory_by_id.side_effect = self._by_id
        self.service.get_memories_by_ids.side_effect = self._by_ids
        self.service.get_memories_by_metadata.side_effect = self._by_metadata
        self.service.count_memories_by_metadata.side_effect = self._count
        self.service.search.side_effect = self._search

    def seed(self, memory_id: str, *, cosine: float | None = None, **metadata: Any) -> None:
        self.records[memory_id] = {
            'id': memory_id, 'content': f'the text of {memory_id}', 'metadata': metadata,
        }
        if cosine is not None:
            self.cosines[memory_id] = cosine

    def metadata(self, memory_id: str) -> dict[str, Any]:
        return self.records[memory_id]['metadata']

    async def _add(self, *, content: str, metadata: Mapping[str, Any] | None, **_: Any) -> AddMemoryResponse:
        if self.pending_retry:
            return AddMemoryResponse(memory_ids=[], stores_pending_retry=[SourceStore.mem0])
        memory_id = next(self._ids)
        self.records[memory_id] = {
            'id': memory_id, 'content': content, 'metadata': dict(metadata or {}),
        }
        return AddMemoryResponse(memory_ids=[memory_id], stores_written=[SourceStore.mem0])

    async def _update(
        self, *, memory_id: str, metadata_patch: Mapping[str, Any], content: str | None, **_: Any,
    ) -> dict[str, Any]:
        assert content is None, 'a mark never edits a record\'s text'
        self.records[memory_id]['metadata'].update(metadata_patch)
        return {'status': 'updated', 'store': 'mem0', 'id': memory_id}

    async def _by_id(self, project_id: str, memory_id: str) -> dict[str, Any] | None:
        return copy.deepcopy(self.records.get(memory_id))

    async def _by_ids(self, project_id: str, memory_ids: Any) -> dict[str, dict[str, Any]]:
        return {i: copy.deepcopy(self.records[i]) for i in memory_ids if i in self.records}

    def _matching(self, filters: Mapping[str, Any]) -> list[dict[str, Any]]:
        return [
            copy.deepcopy(record) for record in self.records.values()
            if all(record['metadata'].get(key) == value for key, value in filters.items())
        ]

    async def _by_metadata(
        self, project_id: str, filters: Mapping[str, Any], limit: int = 1000,
    ) -> list[dict[str, Any]]:
        return self._matching(filters)[:limit]

    async def _count(self, project_id: str, filters: Mapping[str, Any]) -> int:
        return len(self._matching(filters))

    async def _search(self, **_: Any) -> SearchResults:
        return SearchResults([
            search_candidate(
                memory_id,
                cosine,
                content=self.records[memory_id]['content'],
                store_rank=rank,
                extra_metadata=copy.deepcopy(self.metadata(memory_id)),
            )
            for rank, (memory_id, cosine) in enumerate(self.cosines.items(), start=1)
        ])


@pytest.fixture
def fail_opens(monkeypatch) -> TriageFailOpenCounter:
    counter = TriageFailOpenCounter(time_provider=lambda: 1000.0)
    monkeypatch.setattr(tools, 'TriageFailOpenCounter', lambda: counter)
    return counter


@pytest.fixture
def corpus() -> _Corpus:
    """One record the judge can name, below the floor, so a contest of it is refused."""
    corpus = _Corpus()
    corpus.seed(_PARENT, cosine=_BELOW_FLOOR, topic='t')
    return corpus


async def _write(
    corpus: _Corpus,
    *,
    verdict: str = OUTCOME_CONTESTED,
    about: str = _PARENT,
    content: str = 'a claim that disputes an earlier one',
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    judge = AsyncMock(return_value=TriageJudgeVerdict(verdict, about))
    args: dict[str, Any] = {
        'content': content,
        'category': 'procedural_knowledge',
        'agent_id': 'claude-interactive',
        'project_id': _PROJECT_ID,
    }
    if metadata is not None:
        args['metadata'] = metadata
    with patch(_JUDGE_PATH, new=judge):
        return await create_mcp_server(corpus.service)._tool_manager.call_tool('add_memory', args)


async def _read(corpus: _Corpus, tool: str, **args: Any) -> dict[str, Any]:
    server = create_mcp_server(corpus.service)
    return await server._tool_manager.call_tool(tool, {'project_id': _PROJECT_ID, **args})


def _new_id(ack: dict[str, Any]) -> str:
    [memory_id] = ack['memory_ids']
    return memory_id


class TestARefusedContestMarksTheRecordItDisputes:
    @pytest.mark.asyncio
    async def test_the_write_is_acked_as_a_plain_store_that_marked_a_record(self, corpus) -> None:
        ack = await _write(corpus)

        assert ack[ROUTED_KEY] == OUTCOME_STORED, f'{ack!r}'
        assert CANONICAL_ID_KEY not in ack, f'{ack!r}'
        assert ack[DISPUTE_ACK_KEY] == {
            'disputes': _PARENT, 'disputed_by': _new_id(ack), 'status': 'marked',
        }, f'{ack!r}'

    @pytest.mark.asyncio
    async def test_the_new_record_is_standalone_and_names_what_it_disputes(self, corpus) -> None:
        ack = await _write(corpus, metadata={'source': 'notes'})

        assert corpus.metadata(_new_id(ack)) == {
            'source': 'notes', DISPUTES_METADATA_KEY: _PARENT,
        }

    @pytest.mark.asyncio
    async def test_the_disputed_record_gains_the_mark_and_nothing_else(self, corpus) -> None:
        text = corpus.records[_PARENT]['content']

        ack = await _write(corpus)

        assert corpus.records[_PARENT]['content'] == text
        assert corpus.metadata(_PARENT) == {
            'topic': 't', DISPUTED_BY_METADATA_KEY: [_new_id(ack)],
        }

    @pytest.mark.asyncio
    async def test_a_reader_of_the_disputed_record_is_told(self, corpus) -> None:
        new_id = _new_id(await _write(corpus))

        by_id = await _read(corpus, 'get_memory_by_id', memory_id=_PARENT)
        searched = await _read(corpus, 'search', query='the disputed claim')

        assert by_id['metadata'][DISPUTED_BY_METADATA_KEY] == [new_id]
        [hit] = [hit for hit in searched['results'] if hit['id'] == _PARENT]
        assert hit['metadata'][DISPUTED_BY_METADATA_KEY] == [new_id]

    @pytest.mark.asyncio
    async def test_a_refused_hoist_marks_the_named_child_not_its_parent(self) -> None:
        corpus = _Corpus()
        corpus.seed(_CHILD, cosine=_ABOVE_FLOOR, kind=AMENDMENT_KIND, **{PARENT_ID_KEY: _PARENT})
        corpus.seed(_PARENT, cosine=_FLOOR + 0.05)

        ack = await _write(corpus, about=_CHILD)

        assert ack[ROUTED_KEY] == OUTCOME_STORED, f'{ack!r}'
        assert corpus.metadata(_CHILD)[DISPUTED_BY_METADATA_KEY] == [_new_id(ack)]
        assert corpus.metadata(_CHILD)[PARENT_ID_KEY] == _PARENT
        assert corpus.metadata(_PARENT) == {}

    @pytest.mark.asyncio
    async def test_two_disputes_are_both_listed(self, corpus) -> None:
        first = _new_id(await _write(corpus, content='one dispute'))
        second = _new_id(await _write(corpus, content='another dispute'))

        assert corpus.metadata(_PARENT)[DISPUTED_BY_METADATA_KEY] == [first, second]


class TestOtherVerdictsMarkNothing:
    @pytest.mark.asyncio
    async def test_a_refused_amendment(self, corpus) -> None:
        ack = await _write(corpus, verdict=OUTCOME_AMENDED)

        assert ack[ROUTED_KEY] == OUTCOME_STORED, f'{ack!r}'
        assert DISPUTE_ACK_KEY not in ack, f'{ack!r}'
        assert corpus.metadata(_new_id(ack)) == {}
        corpus.service.update_memory.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_an_accepted_contest_attaches_as_before(self) -> None:
        corpus = _Corpus()
        corpus.seed(_PARENT, cosine=_ABOVE_FLOOR)

        ack = await _write(corpus)

        assert (ack[ROUTED_KEY], ack[CANONICAL_ID_KEY]) == (OUTCOME_CONTESTED, _PARENT), f'{ack!r}'
        assert DISPUTE_ACK_KEY not in ack, f'{ack!r}'
        assert corpus.metadata(_new_id(ack)) == {
            PARENT_ID_KEY: _PARENT,
            'kind': AMENDMENT_KIND,
            CONTESTED_METADATA_KEY: True,
            TRIAGE_CONTESTED_METADATA_KEY: True,
        }
        corpus.service.update_memory.assert_not_awaited()


class TestAMarkNeverCostsTheWrite:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('outcome', 'error'),
        [
            ({'side_effect': RuntimeError('qdrant timeout')}, 'RuntimeError: qdrant timeout'),
            (
                {
                    'side_effect': None,
                    'return_value': {'error_type': 'MemoryNotFound', 'error': 'no such memory'},
                },
                'MemoryNotFound: no such memory',
            ),
        ],
        ids=['raises', 'refuses'],
    )
    async def test_a_failed_mark_is_disclosed_and_is_not_a_fail_open(
        self, corpus, fail_opens, outcome, error,
    ) -> None:
        corpus.service.update_memory.configure_mock(**outcome)

        ack = await _write(corpus)

        assert 'error' not in ack, f'{ack!r}'
        assert ack[DISPUTE_ACK_KEY] == {
            'disputes': _PARENT,
            'disputed_by': _new_id(ack),
            'status': 'unmarked',
            'reason': 'patch_failed',
            'error': error,
        }, f'{ack!r}'
        assert corpus.metadata(_new_id(ack))[DISPUTES_METADATA_KEY] == _PARENT
        assert fail_opens.live_count() == 0

    @pytest.mark.asyncio
    async def test_a_deferred_write_journals_what_to_mark_when_it_lands(self, corpus) -> None:
        corpus.pending_retry = True

        ack = await _write(corpus)

        assert ack[DISPUTE_ACK_KEY] == {
            'disputes': _PARENT, 'disputed_by': None, 'status': 'pending_retry',
        }, f'{ack!r}'
        corpus.service.update_memory.assert_not_awaited()
        journaled = corpus.service.add_memory.await_args.kwargs['metadata']
        assert journaled == {DISPUTES_METADATA_KEY: _PARENT}


class TestOnlyTheServerWritesTheDisputeKeys:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('triage_enabled', [True, False], ids=['triage-on', 'triage-off'])
    async def test_caller_supplied_keys_are_not_persisted_and_mark_nothing(
        self, triage_enabled,
    ) -> None:
        corpus = _Corpus(triage_enabled=triage_enabled)
        corpus.seed(_OTHER)

        ack = await _write(corpus, metadata={
            DISPUTES_METADATA_KEY: _OTHER,
            DISPUTED_BY_METADATA_KEY: [_OTHER],
            'source': 'notes',
        })

        assert corpus.metadata(_new_id(ack)) == {'source': 'notes'}
        assert corpus.metadata(_OTHER) == {}
        assert DISPUTE_ACK_KEY not in ack, f'{ack!r}'
        corpus.service.update_memory.assert_not_awaited()
