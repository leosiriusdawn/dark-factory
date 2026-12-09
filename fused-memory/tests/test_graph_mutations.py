"""GraphMutations: the journaled graph mutators MemoryService delegates to (boundary row 22).

The parity test drives each public mutator through the service delegate and
through a directly built GraphMutations with the same arguments, over two real
write journals, and requires the same result and the same journal rows.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from _graph_mutations_fixtures import build_graph_mutations, graph_double
from _journal_rows import journal_rows

from fused_memory.models.reconciliation import EventType
from fused_memory.services.graph_mutations import RemoveEdgesResult
from fused_memory.services.journaled_ops import EventSink
from fused_memory.services.write_journal import WriteJournal

_PROJECT = 'proj'
_EDGE_UUID = '00000000-0000-4000-8000-000000000042'

#: Each public mutator, called with only the arguments it cannot do without,
#: so the defaults of the delegate and of GraphMutations are compared too.
_PARITY_CALLS = [
    pytest.param('update_edge', {'edge_uuid': 'e-1', 'fact': 'updated'}, id='update_edge'),
    pytest.param(
        'reassign_edge',
        {'edge_uuid': 'edge-uuid', 'new_endpoint_uuid': 'new-uuid', 'which_end': 'source'},
        id='reassign_edge',
    ),
    pytest.param('ensure_entity_node', {'name': 'Task 1', 'project_id': _PROJECT}, id='ensure_entity_node'),
    pytest.param('delete_episode', {'episode_id': 'ep-1'}, id='delete_episode'),
    pytest.param(
        'redact_episode_content', {'episode_uuid': 'ep-1', 'new_content': 'clean'},
        id='redact_episode_content',
    ),
    pytest.param('refresh_entity_summary', {'entity_uuid': 'n-1'}, id='refresh_entity_summary'),
    pytest.param('set_entity_summary', {'entity_uuid': 'n-1', 'summary': 'set'}, id='set_entity_summary'),
    pytest.param('rename_entity', {'new_name': 'Task 1', 'entity_uuid': 'n-1'}, id='rename_entity'),
    pytest.param('rebuild_entity_summaries', {}, id='rebuild_entity_summaries'),
    pytest.param(
        'merge_entities', {'deprecated_uuid': 'n-deprecated', 'surviving_uuid': 'n-survivor'},
        id='merge_entities',
    ),
    pytest.param('delete_entity', {'entity_uuid': 'n-1'}, id='delete_entity'),
    pytest.param(
        'remove_edges', {'uuids': ['e-1', 'e-2'], 'project_id': _PROJECT, 'reason': 'parity'},
        id='remove_edges',
    ),
]

#: The mutators that journal a backend call beside their write_ops row.
_BACKEND_JOURNALED = frozenset({'update_edge', 'delete_episode', 'redact_episode_content'})

_UNCOMPARABLE_WRITE_COLUMNS = frozenset({'id', 'created_at'})
_UNCOMPARABLE_BACKEND_COLUMNS = frozenset({'id', 'write_op_id', 'created_at', 'duration_ms'})


@pytest.fixture
def graphiti():
    return graph_double()


@pytest.fixture
def journal():
    return AsyncMock(spec=WriteJournal)


@pytest.fixture
def mutations(mock_config, graphiti, journal):
    return build_graph_mutations(mock_config, graphiti, write_journal=journal)


@pytest_asyncio.fixture
async def open_journal(tmp_path):
    """Factory: a real WriteJournal under *tmp_path*/<name>, closed at teardown."""
    opened: list[WriteJournal] = []

    async def _open(name: str) -> WriteJournal:
        journal = WriteJournal(tmp_path / name)
        await journal.initialize()
        opened.append(journal)
        return journal

    yield _open
    for journal in opened:
        await journal.close()


async def _journaled(journal: WriteJournal, operation: str) -> tuple[list[dict], list[dict]]:
    """The *operation* write_ops rows and the backend_ops rows under them, minus per-run columns."""
    write_rows = await journal_rows(journal, operation)
    backend_rows = [
        row
        for write_row in write_rows
        for row in await journal.get_backend_ops_for_write_op(write_row['id'])
    ]
    return (
        [{k: v for k, v in row.items() if k not in _UNCOMPARABLE_WRITE_COLUMNS} for row in write_rows],
        [{k: v for k, v in row.items() if k not in _UNCOMPARABLE_BACKEND_COLUMNS} for row in backend_rows],
    )


class TestServiceDelegateParity:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(('mutator', 'kwargs'), _PARITY_CALLS)
    async def test_the_delegate_and_the_direct_call_agree_on_result_and_rows(
        self, mutator, kwargs, mock_config, build_memory_service, open_journal,
    ):
        service_journal = await open_journal('service')
        direct_journal = await open_journal('direct')
        service = build_memory_service(
            mock_config, graphiti=graph_double(), mem0=MagicMock(), write_journal=service_journal,
        )
        direct = build_graph_mutations(mock_config, graph_double(), write_journal=direct_journal)

        via_service = await getattr(service, mutator)(**kwargs)
        via_direct = await getattr(direct, mutator)(**kwargs)

        assert via_service == via_direct
        service_rows = await _journaled(service_journal, mutator)
        direct_rows = await _journaled(direct_journal, mutator)
        assert service_rows == direct_rows
        write_rows, backend_rows = direct_rows
        assert len(write_rows) == 1
        assert bool(backend_rows) == (mutator in _BACKEND_JOURNALED)

    @pytest.mark.asyncio
    async def test_remove_edges_answers_with_its_result_type(self, mutations):
        result = await mutations.remove_edges(['e-1', 'e-2'], project_id=_PROJECT, reason='parity')

        assert result == RemoveEdgesResult(requested=2, removed=1)


class TestOneEventSink:
    @pytest.mark.asyncio
    async def test_graph_mutations_and_service_emitters_reach_the_one_wired_buffer(
        self, mock_config, build_memory_service,
    ):
        graphiti = graph_double()
        service = build_memory_service(mock_config, graphiti=graphiti, mem0=MagicMock())
        buffer = MagicMock()
        buffer.push = AsyncMock()
        service.set_event_buffer(buffer)

        await service.update_edge(edge_uuid='e-1', fact='updated', project_id=_PROJECT)
        await service.reassign_edge(
            edge_uuid='edge-uuid', new_endpoint_uuid='new-uuid', which_end='source',
            project_id=_PROJECT,
        )
        await service.delete_memory(memory_id=_EDGE_UUID, store='graphiti', project_id=_PROJECT)

        events = [call.args[0] for call in buffer.push.await_args_list]
        assert [(event.type, event.payload['store']) for event in events] == [
            (EventType.memory_updated, 'graphiti'),
            (EventType.memory_updated, 'graphiti'),
            (EventType.memory_deleted, 'graphiti'),
        ]
        assert [
            events[0].payload['edge_uuid'],
            events[1].payload['edge_uuid'],
            events[2].payload['memory_id'],
        ] == ['e-1', 'edge-uuid', _EDGE_UUID]

    @pytest.mark.asyncio
    async def test_an_unwired_sink_emits_nothing_and_the_mutation_still_lands(self, mock_config):
        sink = EventSink()
        graphiti = graph_double()
        mutations = build_graph_mutations(mock_config, graphiti, events=sink)

        updated = await mutations.update_edge(edge_uuid='e-1', fact='updated', project_id=_PROJECT)
        reassigned = await mutations.reassign_edge(
            edge_uuid='edge-uuid', new_endpoint_uuid='new-uuid', which_end='source',
            project_id=_PROJECT,
        )

        assert updated['status'] == 'updated'
        assert reassigned['status'] == 'reassigned'
        assert sink.buffer is None
        graphiti.update_edge.assert_awaited_once()
        graphiti.reassign_edge.assert_awaited_once()


class TestUpdateEdge:
    @pytest.mark.asyncio
    async def test_update_edge_success(self, mutations):
        result = await mutations.update_edge(
            edge_uuid='edge-1', fact='new fact', project_id='test'
        )
        assert result['status'] == 'updated'
        assert result['store'] == 'graphiti'

    @pytest.mark.asyncio
    async def test_update_edge_calls_backend(self, mutations, graphiti):
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        await mutations.update_edge(edge_uuid='e-1', fact='new fact', project_id='proj')
        graphiti.update_edge.assert_called_once_with(
            'e-1', 'new fact', group_id='proj', invalid_at=None,
            clear_invalid_at=False,
        )

    @pytest.mark.asyncio
    async def test_update_edge_invalid_at_only(self, mutations, graphiti):
        from datetime import UTC, datetime
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'unchanged', 'refreshed_nodes': []}
        )
        ts = datetime(2026, 4, 19, 12, 0, tzinfo=UTC)
        await mutations.update_edge(
            edge_uuid='e-1', project_id='proj', invalid_at=ts,
        )
        graphiti.update_edge.assert_called_once_with(
            'e-1', None, group_id='proj', invalid_at=ts,
            clear_invalid_at=False,
        )

    @pytest.mark.asyncio
    async def test_update_edge_requires_fact_or_invalid_at(self, mutations):
        with pytest.raises(ValueError, match='fact, invalid_at, or clear_invalid_at'):
            await mutations.update_edge(edge_uuid='e-1', project_id='proj')

    @pytest.mark.asyncio
    async def test_update_edge_not_found_propagates(self, mutations, graphiti):
        from graphiti_core.errors import EdgeNotFoundError

        graphiti.update_edge = AsyncMock(
            side_effect=EdgeNotFoundError('e-missing')
        )
        with pytest.raises(EdgeNotFoundError):
            await mutations.update_edge(
                edge_uuid='e-missing', fact='x', project_id='test'
            )

    @pytest.mark.asyncio
    async def test_update_edge_returns_refreshed_nodes(self, mutations, graphiti):
        graphiti.update_edge = AsyncMock(return_value={
            'uuid': 'e-1', 'fact': 'new', 'refreshed_nodes': ['n-src', 'n-tgt'],
        })
        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new', project_id='test'
        )
        assert result['refreshed_nodes'] == ['n-src', 'n-tgt']


class TestUpdateEdgeVerification:
    """Tests for the post-write persistence verification in update_edge (Guard 2)."""

    @pytest.mark.asyncio
    async def test_update_edge_returns_verified_true_when_readback_matches(self, mutations, graphiti):
        """When get_edge_text returns the same fact text, verified must be True."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'new fact'))

        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='test'
        )

        assert result['verified'] is True
        graphiti.get_edge_text.assert_called_once_with('e-1', group_id='test')

    @pytest.mark.asyncio
    async def test_update_edge_returns_verified_false_when_readback_differs(self, mutations, graphiti):
        """When get_edge_text returns a different fact text, verified must be False."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(
            return_value=('Edge', 'old stale fact')
        )

        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='test'
        )

        assert result['verified'] is False

    @pytest.mark.asyncio
    async def test_update_edge_returns_verified_false_when_readback_raises(self, mutations, graphiti):
        """When get_edge_text raises EdgeNotFoundError, verified must be False
        and verification_error must be a non-empty string mentioning EdgeNotFoundError.
        The save itself succeeded — do NOT re-raise the readback exception.
        """
        from graphiti_core.errors import EdgeNotFoundError

        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(
            side_effect=EdgeNotFoundError('e-1')
        )

        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='test'
        )

        assert result['verified'] is False
        assert 'verification_error' in result
        assert 'EdgeNotFoundError' in result['verification_error']
        assert result['verification_error']  # non-empty string

    @pytest.mark.asyncio
    async def test_update_edge_invalid_at_only_returns_verified_true_without_readback(self, mutations, graphiti):
        """When only invalid_at is supplied (no fact), verified must be True
        and get_edge_text must NOT be called.
        """
        from datetime import UTC, datetime

        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'unchanged', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock()

        ts = datetime(2026, 5, 4, tzinfo=UTC)
        result = await mutations.update_edge(
            edge_uuid='e-1', project_id='test', invalid_at=ts
        )

        assert result['verified'] is True
        graphiti.get_edge_text.assert_not_called()

    @pytest.mark.asyncio
    async def test_update_edge_with_empty_string_fact_runs_verification(self, mutations, graphiti):
        """fact='' is not None so get_edge_text must still be called and verified computed.

        Guards against an accidental future change from ``if fact is not None:``
        to ``if fact:`` which would silently skip verification for empty-string
        facts and regress the invalid_at-only bypass.
        """
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': '', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', ''))

        result = await mutations.update_edge(
            edge_uuid='e-1', fact='', project_id='test'
        )

        graphiti.get_edge_text.assert_called_once_with('e-1', group_id='test')
        assert result['verified'] is True

    @pytest.mark.asyncio
    async def test_update_edge_logs_verified_in_journal(self, mutations, graphiti, journal):
        """The verified field must appear in the result_summary logged to the write journal."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'new fact'))

        # --- matching readback: verified=True ---
        await mutations.update_edge(edge_uuid='e-1', fact='new fact', project_id='test')

        call_args = journal.log_write_op.call_args
        result_summary = call_args.kwargs.get('result_summary', {})
        assert result_summary.get('verified') is True
        assert result_summary.get('status') == 'updated'

        # --- mismatched readback: verified=False ---
        journal.log_write_op.reset_mock()
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'stale'))

        await mutations.update_edge(edge_uuid='e-1', fact='new fact', project_id='test')

        call_args = journal.log_write_op.call_args
        result_summary = call_args.kwargs.get('result_summary', {})
        assert result_summary.get('verified') is False


class TestDeleteEpisode:
    @pytest.mark.asyncio
    async def test_delete_episode_still_uses_remove_episode(self, mutations, graphiti):
        """Regression guard: delete_episode must continue to call remove_episode
        (not the new remove_edge), since episodes are EpisodicNodes."""
        await mutations.delete_episode(episode_id='ep-uuid-123', project_id='test')
        graphiti.remove_episode.assert_called_once_with('ep-uuid-123', group_id='test')
        graphiti.remove_edge.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('cascade', [True, False])
    async def test_the_response_says_no_cascade_was_applied(self, mutations, graphiti, cascade):
        """No cascade is performed for either value (task 4876, #4779): the
        Episodic node goes, and every edge extracted from it survives citing it."""
        graphiti.remove_episode.return_value = None
        result = await mutations.delete_episode(episode_id='ep-uuid-123', project_id='test', cascade=cascade)

        assert result['cascade_requested'] is cascade
        assert result['cascade_applied'] is False
        assert 'cascade' not in result
        assert graphiti.mock_calls == [('remove_episode', ('ep-uuid-123',), {'group_id': 'test'})]
        graphiti.remove_episode.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('cascade', [True, False])
    async def test_the_journal_records_the_requested_cascade(self, mutations, journal, cascade):
        await mutations.delete_episode(episode_id='ep-uuid-123', project_id='test', cascade=cascade)

        journal.log_write_op.assert_awaited_once()
        logged = journal.log_write_op.call_args.kwargs
        assert logged['params'] == {'episode_id': 'ep-uuid-123', 'cascade': cascade}
        assert logged['result_summary']['cascade_applied'] is False


class TestUpdateEdgeClearInvalidAt:
    """GraphMutations.update_edge must forward clear_invalid_at through to the backend."""

    @pytest.mark.asyncio
    async def test_clear_invalid_at_forwards_to_backend(self, mutations, graphiti):
        """GraphMutations.update_edge(clear_invalid_at=True) calls backend with clear_invalid_at=True."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'unchanged', 'refreshed_nodes': []}
        )
        await mutations.update_edge(edge_uuid='e-1', project_id='proj', clear_invalid_at=True)
        graphiti.update_edge.assert_called_once_with(
            'e-1', None, group_id='proj', invalid_at=None, clear_invalid_at=True,
        )

    @pytest.mark.asyncio
    async def test_clear_invalid_at_result_is_verified_true(self, mutations, graphiti):
        """Clear-only update is verified=True when the invalid_at readback confirms the clear.

        Revised (task 1940) from the old 'verified=True without a readback'
        contract: the no-fact branch used to hardcode verified=True even
        though the clear itself was never confirmed to have persisted.
        """
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'unchanged', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('edge', 'fact'))
        graphiti.get_edge_invalid_at = AsyncMock(return_value=None)
        result = await mutations.update_edge(
            edge_uuid='e-1', project_id='proj', clear_invalid_at=True
        )
        assert result.get('verified') is True, (
            'clear-only update must be verified=True when invalid_at readback is None'
        )
        graphiti.get_edge_invalid_at.assert_awaited_once_with(
            'e-1', group_id='proj'
        )
        graphiti.get_edge_text.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_clear_only_verified_false_when_still_invalid(self, mutations, graphiti):
        """get_edge_invalid_at returning a non-None value means the clear did not persist."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'unchanged', 'refreshed_nodes': []}
        )
        graphiti.get_edge_invalid_at = AsyncMock(
            return_value='2026-01-01T00:00:00+00:00'
        )
        result = await mutations.update_edge(
            edge_uuid='e-1', project_id='proj', clear_invalid_at=True
        )
        assert result.get('verified') is False
        assert 'verification_error' in result
        assert result['verification_error']  # non-empty string

    @pytest.mark.asyncio
    async def test_fact_plus_clear_verified_false_when_not_cleared(self, mutations, graphiti):
        """fact readback matches but invalid_at readback is non-None → verified False (AND)."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'new fact'))
        graphiti.get_edge_invalid_at = AsyncMock(
            return_value='2026-01-01T00:00:00+00:00'
        )
        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='proj', clear_invalid_at=True
        )
        assert result.get('verified') is False, (
            'verified must be the AND of the fact and invalid_at readbacks'
        )
        assert 'invalid_at' in result.get('verification_error', '')

    @pytest.mark.asyncio
    async def test_fact_plus_clear_verified_true_when_both_ok(self, mutations, graphiti):
        """fact readback matches AND invalid_at readback is None → verified True."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'new fact'))
        graphiti.get_edge_invalid_at = AsyncMock(return_value=None)
        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='proj', clear_invalid_at=True
        )
        assert result.get('verified') is True

    @pytest.mark.asyncio
    async def test_fact_fail_plus_clear_ok_verified_false(self, mutations, graphiti):
        """fact readback mismatches even though invalid_at readback clears → verified False (AND).

        Exercises the AND logic from the 'fact fails' side: a successful
        clear must not paper over a failed fact-text verification.
        """
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'stale fact'))
        graphiti.get_edge_invalid_at = AsyncMock(return_value=None)
        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='proj', clear_invalid_at=True
        )
        assert result.get('verified') is False, (
            'verified must stay False when the fact readback fails, even if invalid_at clears'
        )
        assert 'Readback fact mismatch' in result.get('verification_error', '')

    @pytest.mark.asyncio
    async def test_fact_fail_plus_clear_exception_preserves_fact_error(self, mutations, graphiti):
        """An exception in the clear_invalid_at readback must not discard a prior fact-mismatch error.

        Regression test: the Guard-2b exception handler used to overwrite
        result['verification_error'] outright, discarding the fact-mismatch
        diagnostic set by the block above it.
        """
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'new fact', 'refreshed_nodes': []}
        )
        graphiti.get_edge_text = AsyncMock(return_value=('Edge', 'stale fact'))
        graphiti.get_edge_invalid_at = AsyncMock(side_effect=RuntimeError('boom'))
        result = await mutations.update_edge(
            edge_uuid='e-1', fact='new fact', project_id='proj', clear_invalid_at=True
        )
        assert result.get('verified') is False
        error = result.get('verification_error', '')
        assert 'Readback fact mismatch' in error, (
            'the earlier fact-verification error must be preserved, not overwritten'
        )
        assert 'RuntimeError: boom' in error

    @pytest.mark.asyncio
    async def test_clear_invalid_at_alone_does_not_raise(self, mutations, graphiti):
        """Guard must allow clear_invalid_at=True even when fact and invalid_at are None."""
        graphiti.update_edge = AsyncMock(
            return_value={'uuid': 'e-1', 'fact': 'f', 'refreshed_nodes': []}
        )
        # Should NOT raise ValueError
        await mutations.update_edge(edge_uuid='e-1', project_id='proj', clear_invalid_at=True)

    @pytest.mark.asyncio
    async def test_all_none_still_raises(self, mutations):
        """ValueError must still be raised when all three (fact/invalid_at/clear_invalid_at) are falsy."""
        with pytest.raises(ValueError, match='fact, invalid_at, or clear_invalid_at'):
            await mutations.update_edge(
                edge_uuid='e-1', project_id='proj',
                fact=None, invalid_at=None, clear_invalid_at=False,
            )

    @pytest.mark.asyncio
    async def test_journal_params_include_clear_invalid_at(self, mutations, journal):
        """Journal params dict must include clear_invalid_at when True."""
        await mutations.update_edge(
            edge_uuid='e-1', project_id='proj', clear_invalid_at=True
        )
        journal.log_backend_op.assert_awaited_once()
        logged_params = journal.log_backend_op.await_args.kwargs['payload']
        assert logged_params.get('clear_invalid_at') is True, (
            f'clear_invalid_at must appear in journal params; got {logged_params}'
        )
