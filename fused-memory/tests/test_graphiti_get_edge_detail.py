"""GraphitiBackend.get_edge_detail: one edge by uuid, with its topology endpoints and validity (task 5451).

An edge missing from get_entity is most often retired, not a sign of a
duplicate node. This read is the sound check: it returns the edge whether
active or retired, with ``active`` meaning exactly what get_entity filters on.
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from _graph_access_fake import FakeGraphAccess
from graphiti_core.errors import EdgeNotFoundError

from fused_memory.backends.edge_detail import EdgeDetail, EdgeEndpoint, EdgeUuidNotUniqueError

_EDGE = '71416f6c-0908-45ef-9e93-56bc86fca820'


class _ReadOnlyGraph:
    """Records every ro_query; any write path fails the test."""

    def __init__(self, rows: list[list[Any]]) -> None:
        self.rows = rows
        self.ro_calls: list[tuple[str, dict[str, Any]]] = []

    async def ro_query(self, cypher: str, params: dict[str, Any] | None = None) -> Any:
        self.ro_calls.append((cypher, params or {}))
        return SimpleNamespace(result_set=self.rows)

    async def query(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError('get_edge_detail is read-only: graph.query must not be called')


def _backend(make_backend, mock_config, rows: list[list[Any]]):
    graph = _ReadOnlyGraph(rows)
    backend = make_backend(mock_config, graph_access=FakeGraphAccess({'test': graph}))
    return backend, graph


def _row(
    uuid: str = _EDGE, *, name: str = 'DEPENDS_ON', fact: str = 'Task 99 depends on Task 98',
    source: tuple[str, str] = ('src-uuid', 'Task 99'),
    target: tuple[str, str] = ('tgt-uuid', 'Task 98'),
    valid_at: str | None = '2026-08-01T00:00:00+00:00', invalid_at: str | None = None,
    active: bool = True,
) -> list[Any]:
    return [uuid, name, fact, *source, *target, valid_at, invalid_at, active]


class TestGetEdgeDetail:
    @pytest.mark.asyncio
    async def test_a_row_comes_back_as_an_edge_detail(self, make_backend, mock_config) -> None:
        backend, _ = _backend(make_backend, mock_config, [_row()])

        detail = await backend.get_edge_detail(_EDGE, group_id='test')

        assert detail == EdgeDetail(
            uuid=_EDGE, name='DEPENDS_ON', fact='Task 99 depends on Task 98',
            source=EdgeEndpoint(uuid='src-uuid', name='Task 99'),
            target=EdgeEndpoint(uuid='tgt-uuid', name='Task 98'),
            valid_at='2026-08-01T00:00:00+00:00', invalid_at=None, active=True,
        )

    @pytest.mark.asyncio
    async def test_a_retired_edge_is_returned_marked_inactive(self, make_backend, mock_config) -> None:
        backend, _ = _backend(make_backend, mock_config, [
            _row(invalid_at='2026-08-24T00:00:00+00:00', active=False),
        ])

        detail = await backend.get_edge_detail(_EDGE, group_id='test')

        assert detail.active is False
        assert detail.invalid_at == '2026-08-24T00:00:00+00:00'

    @pytest.mark.asyncio
    async def test_the_uuid_is_a_parameter_never_interpolated(self, make_backend, mock_config) -> None:
        backend, graph = _backend(make_backend, mock_config, [_row()])

        await backend.get_edge_detail(_EDGE, group_id='test')

        ((cypher, params),) = graph.ro_calls
        assert params == {'uuid': _EDGE}
        assert '$uuid' in cypher
        assert _EDGE not in cypher

    @pytest.mark.asyncio
    async def test_no_row_raises_edge_not_found_naming_the_uuid(self, make_backend, mock_config) -> None:
        backend, _ = _backend(make_backend, mock_config, [])

        with pytest.raises(EdgeNotFoundError) as raised:
            await backend.get_edge_detail(_EDGE, group_id='test')

        assert str(raised.value) == f'edge {_EDGE} not found'

    @pytest.mark.asyncio
    async def test_two_rows_for_one_uuid_raise(self, make_backend, mock_config) -> None:
        backend, _ = _backend(make_backend, mock_config, [_row(), _row(fact='twin')])

        with pytest.raises(EdgeUuidNotUniqueError) as raised:
            await backend.get_edge_detail(_EDGE, group_id='test')

        assert _EDGE in str(raised.value)
        assert '2 rows' in str(raised.value)

    @pytest.mark.asyncio
    async def test_null_strings_become_empty_and_null_timestamps_stay_none(
        self, make_backend, mock_config,
    ) -> None:
        backend, _ = _backend(make_backend, mock_config, [
            [_EDGE, None, None, 'src-uuid', None, 'tgt-uuid', None, None, None, True],
        ])

        detail = await backend.get_edge_detail(_EDGE, group_id='test')

        assert detail == EdgeDetail(
            uuid=_EDGE, name='', fact='',
            source=EdgeEndpoint(uuid='src-uuid', name=''),
            target=EdgeEndpoint(uuid='tgt-uuid', name=''),
            valid_at=None, invalid_at=None, active=True,
        )
