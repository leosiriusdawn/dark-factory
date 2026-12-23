"""split_entity: mint a node and move chosen edges' ends onto it, under one identity-lock hold (task 3010).

GraphMutations.split_entity is driven directly over tests/_graph_mutations_fixtures.py::graph_double,
which carries the REAL identity lock: any nested acquisition inside the split raises
IdentityLockReentry and fails these tests.
"""

from __future__ import annotations

from collections.abc import Mapping
from unittest.mock import AsyncMock, MagicMock

import pytest
from _edge_detail_builder import edge_detail
from _graph_mutations_fixtures import build_graph_mutations, graph_double
from _id_resolver_fakes import FakeGraphiti, make_resolver
from graphiti_core.errors import EdgeNotFoundError

from fused_memory.backends.edge_detail import EdgeDetail, EdgeEndpoint, EdgeUuidNotUniqueError
from fused_memory.backends.identity_lock import IdentityLockReentry
from fused_memory.config.schema import EntityMintConfig
from fused_memory.models.reconciliation import EventType, ReconciliationEvent
from fused_memory.reconciliation.cli_stage_runner import (
    DISALLOW_MEMORY_WRITES,
    STAGE1_DISALLOWED,
    STAGE3_DISALLOWED,
)
from fused_memory.server.boundary_guards import install_boundary_guards
from fused_memory.server.tools import create_mcp_server, per_use_prefix_resolver
from fused_memory.services.journaled_ops import EventSink
from fused_memory.services.write_journal import WriteJournal

X = 'uuid-x'
B = 'uuid-b'
C = 'uuid-c'
PROJECT = 'proj'
NEW_NAME = 'Task 3222'


def _edge(uuid: str, source: str, target: str) -> EdgeDetail:
    return edge_detail(
        uuid=uuid,
        source=EdgeEndpoint(uuid=source, name=f'node {source}'),
        target=EdgeEndpoint(uuid=target, name=f'node {target}'),
    )


def _answer_edges(graphiti: MagicMock, edges: Mapping[str, EdgeDetail | BaseException]) -> None:
    """get_edge_detail answers from *edges*; a missing key is EdgeNotFoundError, an exception value is raised."""
    async def read(edge_uuid: str, *, group_id: str) -> EdgeDetail:
        found = edges.get(edge_uuid)
        if found is None:
            raise EdgeNotFoundError(edge_uuid)
        if isinstance(found, BaseException):
            raise found
        return found

    graphiti.get_edge_detail.side_effect = read


@pytest.fixture
def graphiti() -> MagicMock:
    double = graph_double()
    _answer_edges(double, {'e1': _edge('e1', X, B), 'e2': _edge('e2', C, X)})
    return double


@pytest.fixture
def journal() -> AsyncMock:
    return AsyncMock(spec=WriteJournal)


@pytest.fixture
def events() -> EventSink:
    return EventSink()


@pytest.fixture
def mutations(mock_config, graphiti, journal, events):
    return build_graph_mutations(mock_config, graphiti, write_journal=journal, events=events)


async def _split(mutations, edge_uuids, *, new_name: str = NEW_NAME, **kwargs):
    return await mutations.split_entity(X, new_name, edge_uuids, project_id=PROJECT, **kwargs)


def _journal_row(journal: AsyncMock) -> dict:
    journal.log_write_op.assert_awaited_once()
    return journal.log_write_op.await_args.kwargs


def _assert_nothing_written(graphiti: MagicMock) -> None:
    graphiti._mint_entity_node.assert_not_awaited()
    graphiti.reassign_edge.assert_not_awaited()


class TestSplitEntityHappyPath:
    @pytest.mark.asyncio
    async def test_validates_then_mints_then_moves_under_one_hold(self, mutations, graphiti, journal):
        order: list[str] = []
        held: list[tuple[str, bool]] = []
        read = graphiti.get_edge_detail.side_effect

        async def recording_read(edge_uuid, *, group_id):
            order.append(f'read:{edge_uuid}')
            return await read(edge_uuid, group_id=group_id)

        async def exact_name(name, *, group_id):
            order.append('exact_name')
            return []

        async def mint(name, *, group_id, summary):
            order.append('mint')
            held.append(('mint', graphiti.identity_lock_held(PROJECT)))
            return 'uuid-new'

        async def move(edge_uuid, new_endpoint_uuid, *, which_end, group_id, expected_old_endpoint_uuid):
            order.append(f'move:{edge_uuid}')
            held.append((edge_uuid, graphiti.identity_lock_held(PROJECT)))
            return {'uuid': edge_uuid, 'moved': True}

        graphiti.get_edge_detail.side_effect = recording_read
        graphiti.get_nodes_by_exact_name.side_effect = exact_name
        graphiti._mint_entity_node.side_effect = mint
        graphiti.reassign_edge.side_effect = move

        result = await _split(mutations, ['e1', 'e2'])

        assert order == ['read:e1', 'read:e2', 'exact_name', 'mint', 'move:e1', 'move:e2']
        graphiti._mint_entity_node.assert_awaited_once_with(NEW_NAME, group_id=PROJECT, summary='')
        assert [c.args for c in graphiti.reassign_edge.await_args_list] == [
            ('e1', 'uuid-new'), ('e2', 'uuid-new'),
        ]
        assert [c.kwargs for c in graphiti.reassign_edge.await_args_list] == [
            {'which_end': 'source', 'group_id': PROJECT, 'expected_old_endpoint_uuid': X},
            {'which_end': 'target', 'group_id': PROJECT, 'expected_old_endpoint_uuid': X},
        ]
        assert result == {
            'status': 'split',
            'entity_uuid': X,
            'new_entity_uuid': 'uuid-new',
            'new_entity_name': NEW_NAME,
            'moved_edges': [
                {'edge_uuid': 'e1', 'which_end': 'source'},
                {'edge_uuid': 'e2', 'which_end': 'target'},
            ],
            'failed_edges': [],
        }
        assert held == [('mint', True), ('e1', True), ('e2', True)]
        assert graphiti.identity_lock_held(PROJECT) is False
        row = _journal_row(journal)
        assert row['operation'] == 'split_entity'
        assert row['success'] is True
        assert row['params'] == {'entity_uuid': X, 'new_name': NEW_NAME, 'edge_uuids': ['e1', 'e2']}

    @pytest.mark.asyncio
    async def test_a_repeated_edge_is_read_and_moved_once_in_first_seen_order(self, mutations, graphiti):
        result = await _split(mutations, ['e2', 'e1', 'e2'])

        assert [c.args[0] for c in graphiti.get_edge_detail.await_args_list] == ['e2', 'e1']
        assert [c.args[0] for c in graphiti.reassign_edge.await_args_list] == ['e2', 'e1']
        assert [m['edge_uuid'] for m in result['moved_edges']] == ['e2', 'e1']


class TestSplitEntityRefusals:
    @pytest.mark.asyncio
    async def test_every_invalid_edge_is_refused_together_before_any_write(
        self, mutations, graphiti, journal,
    ):
        _answer_edges(graphiti, {
            'e1': _edge('e1', X, B),
            'dup': EdgeUuidNotUniqueError('RELATES_TO edge uuid dup matched 2 rows'),
            'far': _edge('far', B, C),
            'loop': _edge('loop', X, X),
        })

        result = await _split(mutations, ['missing', 'dup', 'e1', 'far', 'loop'])

        assert result['status'] == 'refused'
        assert result['error_type'] == 'SplitEntityInvalidEdges'
        assert result['invalid_edges'] == [
            {'edge_uuid': 'missing', 'reason': 'not_found'},
            {'edge_uuid': 'dup', 'reason': 'uuid_not_unique'},
            {'edge_uuid': 'far', 'reason': 'not_incident'},
            {'edge_uuid': 'loop', 'reason': 'self_loop'},
        ]
        graphiti.get_nodes_by_exact_name.assert_not_awaited()
        _assert_nothing_written(graphiti)
        row = _journal_row(journal)
        assert row['success'] is False
        assert row['error'] == 'SplitEntityInvalidEdges'

    @pytest.mark.asyncio
    async def test_a_name_that_already_resolves_is_refused(self, mutations, graphiti):
        graphiti.get_nodes_by_exact_name.return_value = [{'uuid': 'uuid-existing', 'name': NEW_NAME}]

        result = await _split(mutations, ['e1'])

        assert result['status'] == 'refused'
        assert result['error_type'] == 'SplitEntityNameExists'
        assert result['existing_uuid'] == 'uuid-existing'
        assert 'reassign_edge' in result['error']
        _assert_nothing_written(graphiti)

    @pytest.mark.asyncio
    async def test_an_ambiguous_name_passes_the_mint_refusal_through(self, mutations, graphiti):
        graphiti.get_nodes_by_exact_name.return_value = [
            {'uuid': 'uuid-a', 'name': NEW_NAME}, {'uuid': 'uuid-b', 'name': NEW_NAME},
        ]

        result = await _split(mutations, ['e1'])

        assert result['status'] == 'refused'
        assert result['error_type'] == 'EntityMintAmbiguousName'
        assert result['uuids'] == ['uuid-a', 'uuid-b']
        _assert_nothing_written(graphiti)

    @pytest.mark.asyncio
    async def test_no_edges_is_a_value_error_before_any_lock_read_or_journal_row(
        self, mutations, graphiti, journal,
    ):
        with pytest.raises(ValueError):
            await _split(mutations, [])

        graphiti.get_edge_detail.assert_not_awaited()
        journal.log_write_op.assert_not_awaited()
        assert graphiti.identity_lock_held(PROJECT) is False


class TestSplitEntityPartial:
    @pytest.mark.asyncio
    async def test_a_failed_move_is_contained_and_reported(self, mutations, graphiti, journal):
        async def move(edge_uuid, new_endpoint_uuid, **kwargs):
            if edge_uuid == 'e1':
                raise RuntimeError('FalkorDB went away')
            return {'uuid': edge_uuid, 'moved': True}

        graphiti.reassign_edge.side_effect = move

        result = await _split(mutations, ['e1', 'e2'])

        assert result['status'] == 'partial'
        assert result['new_entity_uuid'] == 'uuid-new'
        assert result['moved_edges'] == [{'edge_uuid': 'e2', 'which_end': 'target'}]
        assert result['failed_edges'] == [{
            'edge_uuid': 'e1', 'which_end': 'source',
            'error_type': 'RuntimeError', 'error': 'FalkorDB went away',
        }]
        row = _journal_row(journal)
        assert row['success'] is False
        assert row['error'] == 'SplitEntityPartial'

    @pytest.mark.asyncio
    async def test_a_lock_reentry_escapes_the_split_instead_of_becoming_partial(
        self, mutations, graphiti, journal,
    ):
        """A move that re-takes the identity lock is a code defect: it must
        fail the split loudly, not read as a transient partial."""
        graphiti.reassign_edge.side_effect = IdentityLockReentry(PROJECT)

        with pytest.raises(IdentityLockReentry):
            await _split(mutations, ['e1', 'e2'])

        graphiti.reassign_edge.assert_awaited_once()
        row = _journal_row(journal)
        assert row['success'] is False
        assert row['error'] != 'SplitEntityPartial'
        assert graphiti.identity_lock_held(PROJECT) is False


class TestSplitEntityAfterTheLock:
    """The memory_updated events and the mint-storm count run once the lock is released."""

    @pytest.fixture
    def pushes(self, events, graphiti) -> list[tuple[ReconciliationEvent, bool]]:
        seen: list[tuple[ReconciliationEvent, bool]] = []
        buffer = MagicMock()

        async def push(event):
            seen.append((event, graphiti.identity_lock_held(PROJECT)))

        buffer.push = AsyncMock(side_effect=push)
        events.wire(buffer)
        return seen

    @pytest.mark.asyncio
    async def test_one_memory_updated_event_per_moved_edge_after_release(
        self, mutations, graphiti, pushes,
    ):
        async def move(edge_uuid, new_endpoint_uuid, **kwargs):
            if edge_uuid == 'e1':
                raise RuntimeError('FalkorDB went away')
            return {'uuid': edge_uuid, 'moved': True}

        graphiti.reassign_edge.side_effect = move

        await _split(mutations, ['e1', 'e2'])

        assert [(event.type, event.payload) for event, _ in pushes] == [
            (EventType.memory_updated, {'edge_uuid': 'e2', 'store': 'graphiti'}),
        ]
        assert [held for _, held in pushes] == [False]

    @pytest.mark.asyncio
    async def test_a_refused_split_pushes_nothing(self, mutations, graphiti, pushes):
        graphiti.get_nodes_by_exact_name.return_value = [{'uuid': 'uuid-existing', 'name': NEW_NAME}]

        await _split(mutations, ['e1'])

        assert pushes == []

    @pytest.mark.asyncio
    async def test_a_split_counts_its_mint_toward_the_storm_alarm(self, mutations):
        await _split(mutations, ['e1'], agent_id='curator-split')

        assert mutations.entity_mint_storm_tracked_agents == {'curator-split'}

    @pytest.mark.asyncio
    async def test_a_split_whose_every_move_failed_still_counts_its_mint(
        self, mutations, graphiti, pushes,
    ):
        """The node was minted even though it carries no moved edge, so the
        storm alarm counts it, and nothing is announced."""
        graphiti.reassign_edge.side_effect = RuntimeError('FalkorDB went away')

        result = await _split(mutations, ['e1', 'e2'], agent_id='curator-split')

        assert result['status'] == 'partial'
        assert result['moved_edges'] == []
        assert mutations.entity_mint_storm_tracked_agents == {'curator-split'}
        assert pushes == []

    @pytest.mark.asyncio
    async def test_a_refused_split_counts_no_mint(self, mutations, graphiti):
        graphiti.get_nodes_by_exact_name.return_value = [{'uuid': 'uuid-existing', 'name': NEW_NAME}]

        await _split(mutations, ['e1'], agent_id='curator-split')

        assert mutations.entity_mint_storm_tracked_agents == frozenset()


# ---------------------------------------------------------------------------
# The split_entity MCP tool: ensure_entity_node's mint gate, full uuids only.
# ---------------------------------------------------------------------------

_TOOL_PROJECT = 'dark_factory'
_ENTITY = '00000000-0000-4000-8000-0000000000aa'
_EDGE_1 = '00000000-0000-4000-8000-0000000000e1'
_EDGE_2 = '00000000-0000-4000-8000-0000000000e2'
_CURATOR = 'curator-x'


def _tool_service(**entity_mint_kwargs) -> AsyncMock:
    """A mock MemoryService whose entity_mint leaves are a REAL EntityMintConfig.

    Same shape as tests/server/test_entity_mint_authz_gate.py::_mock_service: a
    bare AsyncMock leaf would be refused by the fail-closed resolver for the
    wrong reason.
    """
    service = AsyncMock()
    service.config.entity_mint = EntityMintConfig(**entity_mint_kwargs)
    service.split_entity = AsyncMock(return_value={
        'status': 'split', 'entity_uuid': _ENTITY, 'new_entity_uuid': 'uuid-new',
        'new_entity_name': NEW_NAME, 'moved_edges': [], 'failed_edges': [],
    })
    return service


async def _call_split(server, **overrides) -> dict:
    return await server._tool_manager.call_tool('split_entity', {
        'entity_uuid': _ENTITY,
        'new_name': NEW_NAME,
        'edge_uuids': [_EDGE_1, _EDGE_2],
        'project_id': _TOOL_PROJECT,
        'agent_id': _CURATOR,
        **overrides,
    })


class TestSplitEntityTool:
    @pytest.mark.asyncio
    async def test_is_registered_and_delegates_to_the_service(self):
        service = _tool_service()
        server = create_mcp_server(service)
        assert 'split_entity' in [tool.name for tool in await server.list_tools()]

        result = await _call_split(
            server, project_id='Dark_Factory', metadata={'_causation_id': 'cause-1'},
        )

        assert result['status'] == 'split'
        service.split_entity.assert_awaited_once()
        kwargs = service.split_entity.await_args.kwargs
        assert kwargs['entity_uuid'] == _ENTITY
        assert kwargs['new_name'] == NEW_NAME
        assert kwargs['edge_uuids'] == [_EDGE_1, _EDGE_2]
        assert kwargs['project_id'] == _TOOL_PROJECT
        assert kwargs['agent_id'] == _CURATOR
        assert kwargs['causation_id'] == 'cause-1'
        assert '_source' in kwargs

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('mint_config', 'overrides', 'error_type'), [
        pytest.param({}, {'agent_id': 'claude-interactive'}, 'EntityMintNotAuthorized', id='not-allowlisted'),
        pytest.param({'enabled': False}, {}, 'EntityMintToolDisabled', id='kill-switch'),
        pytest.param({}, {'new_name': 'task #3222'}, 'EntityMintNonCanonicalName', id='non-canonical-name'),
    ])
    async def test_shares_ensure_entity_nodes_mint_gate(self, mint_config, overrides, error_type):
        service = _tool_service(**mint_config)

        result = await _call_split(create_mcp_server(service), **overrides)

        assert result['status'] == 'refused'
        assert result['error_type'] == error_type
        service.split_entity.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('overrides', [
        pytest.param({'entity_uuid': _ENTITY[:8]}, id='entity-prefix'),
        pytest.param({'edge_uuids': [_EDGE_1, _EDGE_2[:8]]}, id='edge-prefix'),
        pytest.param({'edge_uuids': []}, id='no-edges'),
    ])
    async def test_requires_full_uuids_and_at_least_one_edge(self, overrides):
        service = _tool_service()

        result = await _call_split(create_mcp_server(service), **overrides)

        assert result['error_type'] == 'ValidationError'
        service.split_entity.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_boundary_guard_does_not_expand_an_edge_prefix(self):
        service = _tool_service()
        server = create_mcp_server(service)
        graph_reads = FakeGraphiti(edges={_EDGE_2: 'fact'})
        install_boundary_guards(
            server,
            known_projects={_TOOL_PROJECT: '/df'},
            prefix_resolver=per_use_prefix_resolver(service, make_resolver(graphiti=graph_reads)),
        )

        result = await _call_split(server, edge_uuids=[_EDGE_2[:8]])

        assert graph_reads.calls == []
        assert result['error_type'] == 'ValidationError'
        service.split_entity.assert_not_awaited()


class TestSplitEntityStageClassification:
    """split_entity mints and moves edges: Stage 3 denied, Stage 1 kept, like ensure_entity_node."""

    def test_is_a_memory_write_denied_to_stage_3_and_kept_for_stage_1(self):
        tool = 'mcp__fused-memory__split_entity'

        assert tool in DISALLOW_MEMORY_WRITES
        assert tool in STAGE3_DISALLOWED
        assert tool not in STAGE1_DISALLOWED
