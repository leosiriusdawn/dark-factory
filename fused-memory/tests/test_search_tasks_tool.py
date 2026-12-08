"""Tests for the search_tasks MCP tool, TaskInterceptor.search_tasks, and
TaskCurator.search_corpus."""

from __future__ import annotations

import json
import subprocess
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import ANY, AsyncMock, MagicMock, patch

import pytest
from _curator_helpers import (
    ExhaustibleEmbedder,
    exhaustible_embedder,
    in_memory_corpus_curator,
    keyed_embedder,
    make_config,
)
from _fused_memory_tool_surface import FUSED_MEMORY_TOOL_PREFIX, registered_fused_memory_tools
from _out_of_band_task_writes import write_task_out_of_band
from mcp.server.fastmcp import FastMCP
from qdrant_client import AsyncQdrantClient

from fused_memory.backends.sqlite_task_backend import SqliteTaskBackend
from fused_memory.config.schema import TaskmasterConfig
from fused_memory.middleware.curator_types import CandidateTask
from fused_memory.middleware.task_curator import CorpusSearchError, NoStoredVectorError, TaskCurator
from fused_memory.middleware.task_interceptor import TaskInterceptor
from fused_memory.models.scope import resolve_project_id
from fused_memory.reconciliation.event_buffer import EventBuffer
from fused_memory.server.tools import create_mcp_server

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]


def _mock_point(payload: dict, score: float) -> MagicMock:
    point = MagicMock()
    point.payload = payload
    point.score = score
    return point


# ──────────────────────────────────────────────────────────────────────────────
# Curator layer: TaskCurator.search_corpus
# ──────────────────────────────────────────────────────────────────────────────


class TestSearchCorpus:
    @pytest.mark.asyncio
    async def test_search_corpus_returns_ranked_hits(self):
        """search_corpus embeds the query, calls query_points with limit +
        score_threshold, and maps payload + score into hit dicts."""
        curator = TaskCurator(config=make_config(), taskmaster=None)
        project_id = 'myproject'

        results = MagicMock()
        results.points = [
            _mock_point(
                {
                    'task_id': '42',
                    'title': 'Fix the parser',
                    'description': 'Parser chokes on unicode',
                    'files_to_modify': ['src/parse.py'],
                    'priority': 'high',
                    'updated_at': '2026-05-26T00:00:00+00:00',
                },
                score=0.82,
            ),
            _mock_point({'task_id': '7', 'title': 'Other task'}, score=0.41),
        ]

        mock_client = AsyncMock()
        mock_client.collection_exists = AsyncMock(return_value=True)
        mock_client.query_points = AsyncMock(return_value=results)

        mock_embedder = AsyncMock()
        mock_embedder.create = AsyncMock(return_value=[0.1] * 1536)

        with patch.object(curator, '_get_qdrant', return_value=mock_client), \
             patch.object(curator, '_get_embedder', return_value=mock_embedder):
            hits = await curator.search_corpus(
                'parser bug', project_id, limit=5, score_threshold=0.3,
            )

        # Embedded the raw query string (not composed via _embedding_text).
        mock_embedder.create.assert_awaited_once_with('parser bug')

        # query_points forwarded limit + score_threshold.
        mock_client.query_points.assert_awaited_once()
        kwargs = mock_client.query_points.call_args.kwargs
        assert kwargs['collection_name'] == f'task_curator_{project_id}'
        assert kwargs['limit'] == 5
        assert kwargs['score_threshold'] == 0.3
        assert kwargs['with_payload'] is True

        # Hits carry task_id + score, in returned order.
        assert [h['task_id'] for h in hits] == ['42', '7']
        assert hits[0]['score'] == 0.82
        assert hits[0]['title'] == 'Fix the parser'
        assert hits[0]['files_to_modify'] == ['src/parse.py']

    @pytest.mark.asyncio
    async def test_search_corpus_missing_collection_returns_empty(self):
        """No collection (no tasks ever filed) → [], and query_points is never
        called (reads must not create the collection)."""
        curator = TaskCurator(config=make_config(), taskmaster=None)

        mock_client = AsyncMock()
        mock_client.collection_exists = AsyncMock(return_value=False)
        mock_client.query_points = AsyncMock()

        mock_embedder = AsyncMock()
        mock_embedder.create = AsyncMock(return_value=[0.1] * 1536)

        with patch.object(curator, '_get_qdrant', return_value=mock_client), \
             patch.object(curator, '_get_embedder', return_value=mock_embedder):
            hits = await curator.search_corpus('anything', 'emptyproject')

        assert hits == []
        mock_client.query_points.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_exhausted_embedder_raises_corpus_search_error(self):
        """A dead embedder makes the corpus unsearchable, which is not "no similar task"."""
        embedder = exhaustible_embedder()
        curator = in_memory_corpus_curator(embedder)
        try:
            await curator.record_task('42', CandidateTask(title='Fix the parser'), 'p')
            hits = await curator.search_corpus('Fix the parser', 'p')
            assert [h['task_id'] for h in hits] == ['42']

            embedder.exhaust()
            with pytest.raises(CorpusSearchError) as raised:
                await curator.search_corpus('Fix the parser', 'p')
        finally:
            await curator.close()

        err = raised.value
        assert err.error_type == 'RateLimitError'
        assert err.billing_exhausted == 'api_key_credits'
        assert 'api_key_credits' in str(err)

    @pytest.mark.asyncio
    async def test_an_unreachable_qdrant_raises_corpus_search_error(self):
        config = make_config()
        config.mem0.qdrant_url = 'http://127.0.0.1:9'
        curator = TaskCurator(
            config=config, taskmaster=None,
            embedder=exhaustible_embedder(), qdrant_client=None,
        )
        try:
            with pytest.raises(CorpusSearchError) as raised:
                await curator.search_corpus('anything', 'p')
        finally:
            await curator.close()

        err = raised.value
        assert err.billing_exhausted is None
        assert isinstance(err.error_type, str)
        assert err.error_type not in ('', 'CorpusSearchError')

    @pytest.mark.asyncio
    async def test_nothing_filed_is_a_genuine_empty_result_even_with_a_dead_embedder(self):
        embedder = exhaustible_embedder()
        embedder.exhaust()
        curator = in_memory_corpus_curator(embedder)
        try:
            assert await curator.search_corpus('anything', 'p') == []
        finally:
            await curator.close()


# ──────────────────────────────────────────────────────────────────────────────
# Curator layer: TaskCurator.search_corpus_near_task
# ──────────────────────────────────────────────────────────────────────────────


_NEAR_TASK_DIRECTIONS = {
    'kwOrigin': [1.0, 0.0, 0.0],
    'kwNearby': [0.9, 0.43589, 0.0],
    'kwFaraway': [0.2, 0.0, 0.9798],
    'kwExcluded': [0.95, 0.31225, 0.0],
}
_NEAR_TASK_PROJECT = 'p'


@asynccontextmanager
async def _near_task_corpus(
    qdrant_client: AsyncQdrantClient | None = None,
) -> AsyncIterator[tuple[TaskCurator, Any]]:
    """A curator whose corpus holds origin N=1, near=2, far=3 and excluded x=4, and its embedder."""
    embedder = keyed_embedder(_NEAR_TASK_DIRECTIONS)
    curator = in_memory_corpus_curator(embedder, qdrant_client=qdrant_client)
    try:
        for task_id, keyword in (('1', 'kwOrigin'), ('2', 'kwNearby'), ('3', 'kwFaraway'), ('4', 'kwExcluded')):
            await curator.record_task(task_id, CandidateTask(title=f'task {keyword}'), _NEAR_TASK_PROJECT)
        yield curator, embedder
    finally:
        await curator.close()


class TestSearchCorpusNearTask:
    @pytest.mark.asyncio
    async def test_neighbours_rank_by_the_stored_vector_and_leave_out_the_task_and_exclusions(self):
        async with _near_task_corpus() as (curator, _):
            hits = await curator.search_corpus_near_task(
                '1', _NEAR_TASK_PROJECT, limit=10, score_threshold=0.0, exclude_task_ids=['4'],
            )
            query_hits = await curator.search_corpus('task kwNearby', _NEAR_TASK_PROJECT, score_threshold=0.0)

        assert [hit['task_id'] for hit in hits] == ['2', '3']
        assert hits[0]['score'] > hits[1]['score']
        assert {frozenset(hit) for hit in hits} == {frozenset(query_hits[0])}
        assert hits[0]['title'] == 'task kwNearby'

    @pytest.mark.asyncio
    async def test_limit_and_score_threshold_are_honoured(self):
        async with _near_task_corpus() as (curator, _):
            above_threshold = await curator.search_corpus_near_task(
                '1', _NEAR_TASK_PROJECT, limit=10, score_threshold=0.5, exclude_task_ids=['4'],
            )
            limited = await curator.search_corpus_near_task(
                '1', _NEAR_TASK_PROJECT, limit=1, score_threshold=0.0,
            )

        assert [hit['task_id'] for hit in above_threshold] == ['2']
        assert [hit['task_id'] for hit in limited] == ['4']

    @pytest.mark.asyncio
    async def test_no_embedding_call_is_made(self):
        async with _near_task_corpus() as (curator, embedder):
            before = await curator.search_corpus_near_task(
                '1', _NEAR_TASK_PROJECT, limit=10, score_threshold=0.0,
            )
            embedder.exhaust()
            after = await curator.search_corpus_near_task(
                '1', _NEAR_TASK_PROJECT, limit=10, score_threshold=0.0,
            )

        assert [hit['task_id'] for hit in after] == [hit['task_id'] for hit in before] == ['4', '2', '3']

    @pytest.mark.asyncio
    async def test_a_task_never_recorded_has_no_stored_vector(self):
        async with _near_task_corpus() as (curator, _):
            with pytest.raises(NoStoredVectorError) as raised:
                await curator.search_corpus_near_task(
                    '99', _NEAR_TASK_PROJECT, limit=10, score_threshold=0.0,
                )

        assert (raised.value.project_id, raised.value.task_id) == (_NEAR_TASK_PROJECT, '99')
        assert raised.value.error_type == 'NoStoredVector'

    @pytest.mark.asyncio
    async def test_a_project_with_no_collection_has_no_stored_vector_and_gains_none(self):
        client = AsyncQdrantClient(location=':memory:')
        curator = in_memory_corpus_curator(keyed_embedder(_NEAR_TASK_DIRECTIONS), qdrant_client=client)
        try:
            with pytest.raises(NoStoredVectorError) as raised:
                await curator.search_corpus_near_task('1', 'never_filed', limit=10, score_threshold=0.0)
            collections = (await client.get_collections()).collections
        finally:
            await curator.close()

        assert (raised.value.project_id, raised.value.task_id) == ('never_filed', '1')
        assert collections == []

    @pytest.mark.asyncio
    async def test_an_unreachable_qdrant_raises_corpus_search_error(self):
        config = make_config()
        config.mem0.qdrant_url = 'http://127.0.0.1:9'
        curator = TaskCurator(
            config=config, taskmaster=None,
            embedder=exhaustible_embedder(), qdrant_client=None,
        )
        try:
            with pytest.raises(CorpusSearchError):
                await curator.search_corpus_near_task('1', 'p', limit=10, score_threshold=0.0)
        finally:
            await curator.close()


# ──────────────────────────────────────────────────────────────────────────────
# Interceptor layer: TaskInterceptor.similar_tasks over a real task store
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class SimilarStack:
    interceptor: TaskInterceptor
    backend: SqliteTaskBackend
    curator: TaskCurator | None
    root: str

    async def file(self, title: str, *, metadata: dict[str, Any] | None = None) -> str:
        added = await self.backend.add_task(
            project_root=self.root, title=title,
            metadata=None if metadata is None else json.dumps(metadata),
        )
        task_id = added['id']
        if self.curator is not None:
            await self.curator.record_task(task_id, CandidateTask(title=title), resolve_project_id(self.root))
        return task_id


@asynccontextmanager
async def _similar_stack(tmp_path: Path, curator: TaskCurator | None) -> AsyncIterator[SimilarStack]:
    """A TaskInterceptor over a real SqliteTaskBackend; the curator is on iff *curator* is given."""
    backend = SqliteTaskBackend(TaskmasterConfig(project_root=str(tmp_path)))
    await backend.start()
    buffer = EventBuffer(db_path=tmp_path / 'eb.db', buffer_size_threshold=100)
    await buffer.initialize()
    config = make_config()
    config.taskmaster = None
    config.curator.enabled = curator is not None
    interceptor = TaskInterceptor(backend, AsyncMock(), buffer, config=config, curator=curator)
    try:
        yield SimilarStack(interceptor, backend, curator, str(tmp_path / 'proj'))
    finally:
        await interceptor.close()
        if curator is not None:
            await curator.close()
        await buffer.close()
        await backend.close()


class TestSimilarTasks:
    @pytest.mark.asyncio
    async def test_neighbours_leave_out_the_task_and_everything_spawned_from_it(self, tmp_path):
        curator = in_memory_corpus_curator(keyed_embedder({'kwShared': [1.0]}))
        async with _similar_stack(tmp_path, curator) as stack:
            origin = await stack.file('origin kwShared')
            child_str = await stack.file('child one kwShared', metadata={'spawned_from': origin})
            child_int = await stack.file('child two kwShared', metadata={'spawned_from': int(origin)})
            open_task = await stack.file('unrelated open kwShared')
            done_task = await stack.file('unrelated done kwShared')
            write_task_out_of_band(stack.root, done_task, status='done')

            reply = await stack.interceptor.similar_tasks(stack.root, origin)

        assert list(reply) == ['results']
        statuses = {hit['task_id']: hit['status'] for hit in reply['results']}
        assert statuses == {open_task: 'pending', done_task: 'done'}
        assert not {origin, child_str, child_int} & set(statuses)

    @pytest.mark.asyncio
    async def test_a_task_with_no_stored_vector_answers_no_stored_vector(self, tmp_path):
        curator = in_memory_corpus_curator(keyed_embedder({'kwShared': [1.0]}))
        async with _similar_stack(tmp_path, curator) as stack:
            await stack.file('filed kwShared')
            reply = await stack.interceptor.similar_tasks(stack.root, '999')

        assert set(reply) == {'error', 'error_type', 'task_id'}
        assert reply['error_type'] == 'NoStoredVector'
        assert reply['task_id'] == '999'
        assert '999' in reply['error']

    @pytest.mark.asyncio
    async def test_an_unreachable_corpus_answers_degraded_as_search_tasks_does(self, tmp_path):
        config = make_config()
        config.mem0.qdrant_url = 'http://127.0.0.1:9'
        curator = TaskCurator(
            config=config, taskmaster=None, embedder=exhaustible_embedder(), qdrant_client=None,
        )
        async with _similar_stack(tmp_path, curator) as stack:
            similar = await stack.interceptor.similar_tasks(stack.root, '1')
            searched = await stack.interceptor.search_tasks(stack.root, 'anything')

        assert set(similar) == set(searched) == {
            'results', 'degraded', 'error', 'error_type', 'billing_exhausted',
        }
        assert similar['results'] == []
        assert similar['degraded'] is True
        assert similar['error_type'] == searched['error_type']

    @pytest.mark.asyncio
    async def test_a_disabled_curator_answers_as_search_tasks_does(self, tmp_path):
        async with _similar_stack(tmp_path, None) as stack:
            similar = await stack.interceptor.similar_tasks(stack.root, '1')
            searched = await stack.interceptor.search_tasks(stack.root, 'anything')

        assert similar == searched
        assert similar['error_type'] == 'ConfigurationError'


# ──────────────────────────────────────────────────────────────────────────────
# MCP tool layer: search_tasks
# ──────────────────────────────────────────────────────────────────────────────


PROJECT_ROOT = str(Path(__file__).resolve().parents[2])


def _make_mock_service() -> AsyncMock:
    mock_service = AsyncMock()
    mock_service.add_memory.return_value = MagicMock()
    return mock_service


@pytest.mark.asyncio
async def test_search_tasks_tool_returns_enriched_results():
    """The tool passes through the interceptor's status-enriched results."""
    mock_interceptor = AsyncMock()
    mock_interceptor.search_tasks = AsyncMock(
        return_value={'results': [{'task_id': '42', 'status': 'done', 'score': 0.9}]},
    )
    server = create_mcp_server(_make_mock_service(), mock_interceptor)

    result = await server._tool_manager.call_tool(
        'search_tasks',
        {'query': 'parser bug', 'project_root': PROJECT_ROOT},
    )

    assert result['results'][0]['status'] == 'done'
    assert result['results'][0]['score'] == 0.9
    mock_interceptor.search_tasks.assert_awaited_once()


@pytest.mark.asyncio
async def test_search_tasks_rejects_empty_query():
    """Blank query → ValidationError, interceptor not called."""
    mock_interceptor = AsyncMock()
    mock_interceptor.search_tasks = AsyncMock()
    server = create_mcp_server(_make_mock_service(), mock_interceptor)

    result = await server._tool_manager.call_tool(
        'search_tasks',
        {'query': '   ', 'project_root': PROJECT_ROOT},
    )

    assert result['error_type'] == 'ValidationError'
    mock_interceptor.search_tasks.assert_not_called()


@pytest.mark.asyncio
async def test_search_tasks_rejects_nonpositive_limit():
    """limit <= 0 → ValidationError, interceptor not called."""
    mock_interceptor = AsyncMock()
    mock_interceptor.search_tasks = AsyncMock()
    server = create_mcp_server(_make_mock_service(), mock_interceptor)

    result = await server._tool_manager.call_tool(
        'search_tasks',
        {'query': 'parser bug', 'project_root': PROJECT_ROOT, 'limit': 0},
    )

    assert result['error_type'] == 'ValidationError'
    mock_interceptor.search_tasks.assert_not_called()


def _similar_server(reply: dict[str, Any] | None = None) -> tuple[FastMCP, AsyncMock]:
    interceptor = AsyncMock()
    interceptor.similar_tasks = AsyncMock(return_value=reply or {'results': []})
    interceptor.search_tasks = AsyncMock(return_value={'results': []})
    return create_mcp_server(_make_mock_service(), interceptor), interceptor


async def _call_search_tasks(server: FastMCP, **arguments: Any) -> dict[str, Any]:
    return await server._tool_manager.call_tool('search_tasks', {'project_root': PROJECT_ROOT, **arguments})


class TestSearchTasksSimilarToMode:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('reply', [
        {'results': [{'task_id': '7', 'status': 'pending', 'score': 0.8}]},
        {'error': 'task 42 has no vector', 'error_type': 'NoStoredVector', 'task_id': '42'},
    ])
    async def test_similar_to_dispatches_to_similar_tasks_and_passes_its_reply_through(self, reply):
        server, interceptor = _similar_server(reply)

        result = await _call_search_tasks(server, similar_to='42')

        assert result == reply
        interceptor.similar_tasks.assert_awaited_once_with(ANY, '42', limit=10, score_threshold=0.3)
        interceptor.search_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_an_int_similar_to_is_accepted_as_its_decimal_text(self):
        server, interceptor = _similar_server()

        await _call_search_tasks(server, similar_to=42)

        assert interceptor.similar_tasks.await_args.args[1] == '42'

    @pytest.mark.asyncio
    async def test_both_query_and_similar_to_is_a_validation_error_naming_both(self):
        server, interceptor = _similar_server()

        result = await _call_search_tasks(server, query='parser bug', similar_to='42')

        assert result['error_type'] == 'ValidationError'
        assert 'query' in result['error'] and 'similar_to' in result['error']
        interceptor.similar_tasks.assert_not_called()
        interceptor.search_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_neither_query_nor_similar_to_is_a_validation_error(self):
        server, interceptor = _similar_server()

        result = await _call_search_tasks(server)

        assert result['error_type'] == 'ValidationError'
        assert 'query' in result['error'] and 'similar_to' in result['error']
        interceptor.search_tasks.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('similar_to', ['0', 'abc', '15.2'])
    async def test_a_similar_to_that_is_no_task_id_is_a_validation_error(self, similar_to):
        server, interceptor = _similar_server()

        result = await _call_search_tasks(server, similar_to=similar_to)

        assert result['error_type'] == 'ValidationError'
        assert similar_to in result['error']
        interceptor.similar_tasks.assert_not_called()

    @pytest.mark.asyncio
    async def test_limit_is_clamped_in_similar_to_mode(self):
        server, interceptor = _similar_server()

        await _call_search_tasks(server, similar_to='42', limit=500)

        assert interceptor.similar_tasks.await_args.kwargs['limit'] == 100

    @pytest.mark.asyncio
    async def test_query_mode_still_dispatches_to_search_tasks(self):
        server, interceptor = _similar_server()

        await _call_search_tasks(server, query='parser bug', limit=5, score_threshold=0.6)

        interceptor.search_tasks.assert_awaited_once_with(
            project_root=ANY, query='parser bug', limit=5, score_threshold=0.6,
        )
        interceptor.similar_tasks.assert_not_called()

    def test_the_live_schema_makes_query_optional_and_lists_the_new_params(self):
        schema = registered_fused_memory_tools()[f'{FUSED_MEMORY_TOOL_PREFIX}search_tasks'].inputSchema

        assert schema.get('required', []) == ['project_root']
        assert {'similar_to', 'caller_agent_id', 'caller_task_id', 'query'} <= set(schema['properties'])


@pytest.mark.asyncio
async def test_search_tasks_passes_through_curator_disabled():
    """ConfigurationError shape from the interceptor is passed through."""
    mock_interceptor = AsyncMock()
    mock_interceptor.search_tasks = AsyncMock(
        return_value={
            'error': 'Task curator is not enabled',
            'error_type': 'ConfigurationError',
            'results': [],
        },
    )
    server = create_mcp_server(_make_mock_service(), mock_interceptor)

    result = await server._tool_manager.call_tool(
        'search_tasks',
        {'query': 'parser bug', 'project_root': PROJECT_ROOT},
    )

    assert result['error_type'] == 'ConfigurationError'
    assert result['results'] == []


# ──────────────────────────────────────────────────────────────────────────────
# MCP tool over a real interceptor and curator: a failed lookup is not "nothing filed"
# ──────────────────────────────────────────────────────────────────────────────


_FILED_TITLE = 'link-heal sweep caps its adjudications per run'


@dataclass
class SearchStack:
    server: FastMCP
    curator: TaskCurator
    root: str

    async def search(self, query: str, **arguments: Any) -> dict[str, Any]:
        return await self.server._tool_manager.call_tool(
            'search_tasks', {'project_root': self.root, 'query': query, **arguments},
        )

    async def file(self, task_id: str, title: str) -> None:
        await self.curator.record_task(
            task_id, CandidateTask(title=title), resolve_project_id(self.root),
        )


@asynccontextmanager
async def _search_stack(
    tmp_path: Path, embedder: ExhaustibleEmbedder,
) -> AsyncIterator[SearchStack]:
    """The search_tasks tool over a real TaskInterceptor whose curator has an in-memory corpus."""
    project_dir = tmp_path / 'project'
    project_dir.mkdir()
    subprocess.run(['git', 'init', '-q', str(project_dir)], check=True, capture_output=True)
    buffer = EventBuffer(db_path=tmp_path / 'eb.db', buffer_size_threshold=100)
    await buffer.initialize()
    taskmaster = AsyncMock()
    taskmaster.get_statuses_raw = AsyncMock(return_value={'1': 'pending'})
    curator = in_memory_corpus_curator(embedder)
    interceptor = TaskInterceptor(
        taskmaster, AsyncMock(), buffer, config=make_config(), curator=curator,
    )
    try:
        yield SearchStack(
            create_mcp_server(_make_mock_service(), interceptor),
            curator,
            str(project_dir.resolve()),
        )
    finally:
        await interceptor.close()
        await curator.close()
        await buffer.close()


@pytest.mark.asyncio
async def test_an_exhausted_embedder_answers_degraded_not_empty(tmp_path):
    embedder = exhaustible_embedder()
    async with _search_stack(tmp_path, embedder) as stack:
        await stack.file('1', _FILED_TITLE)
        healthy = await stack.search(_FILED_TITLE, score_threshold=0.1)
        embedder.exhaust()
        degraded = await stack.search(_FILED_TITLE, score_threshold=0.1)

    assert [hit['task_id'] for hit in healthy['results']] == ['1']
    assert healthy['results'][0]['status'] == 'pending'
    assert 'degraded' not in healthy
    assert 'error' not in healthy

    assert degraded['results'] == []
    assert degraded['degraded'] is True
    assert degraded['error_type'] == 'RateLimitError'
    assert degraded['billing_exhausted'] == 'api_key_credits'
    assert isinstance(degraded['error'], str)
    assert degraded['error']


@pytest.mark.asyncio
async def test_a_degraded_answer_leaves_a_server_side_warning(tmp_path, caplog):
    embedder = exhaustible_embedder()
    async with _search_stack(tmp_path, embedder) as stack:
        await stack.file('1', _FILED_TITLE)
        embedder.exhaust()
        with caplog.at_level('WARNING', logger='fused_memory.middleware.task_interceptor'):
            await stack.search(_FILED_TITLE)

    warnings = [
        record for record in caplog.records
        if record.name == 'fused_memory.middleware.task_interceptor'
        and 'answering degraded' in record.getMessage()
    ]
    assert len(warnings) == 1
    assert warnings[0].exc_info is not None
    assert isinstance(warnings[0].exc_info[1], CorpusSearchError)


@pytest.mark.asyncio
async def test_nothing_filed_stays_a_genuine_empty_answer(tmp_path):
    embedder = exhaustible_embedder()
    embedder.exhaust()
    async with _search_stack(tmp_path, embedder) as stack:
        reply = await stack.search(_FILED_TITLE)

    assert reply == {'results': []}
