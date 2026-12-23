"""Tests for shared.memory_hints — which ``metadata.memory_hints.queries`` get executed.

Task 3254. Three readers agree on one prefix: reconciliation's context
assembler runs it, audit-trail rotation never sheds it, and the dispatched-agent
briefing relays it. These tests pin that prefix through the public surface.
"""
from __future__ import annotations

import pytest

from shared.memory_hints import HINT_QUERIES_EXECUTED, executed_hint_queries, hint_query_list


def _metadata(queries: object) -> dict[str, object]:
    return {'memory_hints': {'entities': ['Task 7', 'briefing.py'], 'queries': queries}}


class TestExecutedHintQueries:
    def test_takes_the_leading_executed_prefix_as_a_tuple(self):
        queries = [f'hint query {n}' for n in range(1, 6)]

        executed = executed_hint_queries(_metadata(queries))

        assert isinstance(executed, tuple)
        assert len(executed) == HINT_QUERIES_EXECUTED
        assert executed == tuple(queries[:HINT_QUERIES_EXECUTED])

    def test_fewer_queries_than_the_cap_are_all_kept_in_order(self):
        queries = ['most specific', 'next most specific']
        assert len(queries) < HINT_QUERIES_EXECUTED

        assert executed_hint_queries(_metadata(queries)) == tuple(queries)

    def test_raw_prefix_is_sliced_before_blank_and_non_string_entries_drop(self):
        # The prefix rotation protects is positional
        # (fused-memory/src/fused_memory/recon_state/audit_trail_rotation.py::_bounded_query_indexes),
        # so a bad entry inside it is dropped, never back-filled from a later position.
        queries = ['ok', '', 7, 'fourth']
        assert HINT_QUERIES_EXECUTED == 3

        assert executed_hint_queries(_metadata(queries)) == ('ok',)

    def test_whitespace_only_query_is_dropped(self):
        assert executed_hint_queries(_metadata(['   ', 'real'])) == ('real',)

    @pytest.mark.parametrize(
        'metadata',
        [
            pytest.param(None, id='none'),
            pytest.param('memory_hints', id='non-mapping'),
            pytest.param({'files': ['a.py']}, id='no-memory-hints'),
            pytest.param(
                {'memory_hints': [{'entity': 'Task 7', 'query': 'legacy list shape'}]},
                id='legacy-list-shape',
            ),
            pytest.param({'memory_hints': {'queries': 'not a list'}}, id='queries-not-a-list'),
            pytest.param({'memory_hints': {'entities': ['Task 7']}}, id='no-queries-key'),
        ],
    )
    def test_shapes_without_a_queries_list_yield_nothing(self, metadata):
        assert executed_hint_queries(metadata) == ()


class TestHintQueryList:
    """The one shape parse execution and rotation both start from."""

    def test_returns_the_raw_list_entries_unchecked(self):
        queries = ['ok', '', 7, 'fourth']

        assert hint_query_list(_metadata(queries)) == queries

    @pytest.mark.parametrize(
        'metadata',
        [
            pytest.param(None, id='none'),
            pytest.param({'files': ['a.py']}, id='no-memory-hints'),
            pytest.param(
                {'memory_hints': [{'entity': 'Task 7', 'query': 'legacy list shape'}]},
                id='legacy-list-shape',
            ),
            pytest.param({'memory_hints': {'queries': 'not a list'}}, id='queries-not-a-list'),
        ],
    )
    def test_shapes_without_a_queries_list_are_none(self, metadata):
        assert hint_query_list(metadata) is None
