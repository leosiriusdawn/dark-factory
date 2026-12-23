"""Tests for shared.mcp_tool_catalogue: the checked list of every fused-memory/escalation tool.

Contract: ``plans/tool-surface-slimming-prd.md`` §4.2 and §5 contract 2. The
catalogue validates itself at construction, answers the ids it holds, reports
drift against a server's served names, and finds the ids no dispatched surface
places (neither visible to a role nor recorded operator-only).

Equality with the live servers is checked in
``orchestrator/tests/test_mcp_tool_catalogue_servers.py``: shared tests import no
other workspace member.
"""
from __future__ import annotations

import pytest

from shared.mcp_tool_catalogue import (
    MCP_TOOL_CATALOGUE,
    OPERATOR_ONLY,
    CatalogueDrift,
    McpServer,
    ToolCatalogue,
    mcp_tool_id,
)

FM = McpServer.FUSED_MEMORY
ESC = McpServer.ESCALATION


def _fixture(operator_only: dict[str, str] | None = None) -> ToolCatalogue:
    return ToolCatalogue(
        tools={
            FM: ('add_memory', 'reload_config', 'search'),
            ESC: ('escalate_info', 'reload_config'),
        },
        operator_only={} if operator_only is None else operator_only,
    )


class TestMcpToolId:
    def test_fused_memory_prefix(self) -> None:
        assert mcp_tool_id(McpServer.FUSED_MEMORY, 'search') == 'mcp__fused-memory__search'

    def test_escalation_prefix(self) -> None:
        assert (
            mcp_tool_id(McpServer.ESCALATION, 'resolve_issue')
            == 'mcp__escalation__resolve_issue'
        )


class TestValidation:
    def test_unsorted_tuple_names_server_and_names(self) -> None:
        with pytest.raises(ValueError) as exc:
            ToolCatalogue(tools={FM: ('search', 'add_memory')}, operator_only={})
        msg = str(exc.value)
        assert 'fused-memory' in msg
        assert 'search' in msg and 'add_memory' in msg

    def test_duplicate_name_names_server_and_name(self) -> None:
        with pytest.raises(ValueError) as exc:
            ToolCatalogue(tools={ESC: ('escalate_info', 'escalate_info')}, operator_only={})
        msg = str(exc.value)
        assert 'escalation' in msg
        assert 'escalate_info' in msg

    def test_operator_only_key_outside_catalogue_names_it(self) -> None:
        with pytest.raises(ValueError) as exc:
            _fixture({'mcp__fused-memory__not_a_tool': 'some reason'})
        assert 'mcp__fused-memory__not_a_tool' in str(exc.value)

    def test_operator_only_bare_name_key_is_rejected(self) -> None:
        with pytest.raises(ValueError) as exc:
            _fixture({'search': 'some reason'})
        assert "'search'" in str(exc.value)

    @pytest.mark.parametrize('reason', ['', '   ', '\n'])
    def test_blank_reason_names_the_id(self, reason: str) -> None:
        with pytest.raises(ValueError) as exc:
            _fixture({'mcp__fused-memory__add_memory': reason})
        assert 'mcp__fused-memory__add_memory' in str(exc.value)


class TestToolIds:
    def test_fused_memory_first_then_escalation_each_in_name_order(self) -> None:
        assert _fixture().tool_ids == (
            'mcp__fused-memory__add_memory',
            'mcp__fused-memory__reload_config',
            'mcp__fused-memory__search',
            'mcp__escalation__escalate_info',
            'mcp__escalation__reload_config',
        )

    def test_a_name_on_both_servers_gives_two_ids(self) -> None:
        ids = _fixture().tool_ids
        assert 'mcp__fused-memory__reload_config' in ids
        assert 'mcp__escalation__reload_config' in ids
        assert len(set(ids)) == len(ids)


class TestDrift:
    def test_equal_served_names_is_no_drift(self) -> None:
        assert _fixture().drift(FM, {'search', 'add_memory', 'reload_config'}) is None

    def test_drift_names_unlisted_and_stale_and_module(self) -> None:
        drift = _fixture().drift(FM, {'add_memory', 'search', 'probe_extra_tool'})
        assert isinstance(drift, CatalogueDrift)
        assert drift.server is FM
        assert drift.unlisted == ('probe_extra_tool',)
        assert drift.stale == ('reload_config',)
        text = str(drift)
        assert 'probe_extra_tool' in text
        assert 'reload_config' in text
        assert 'shared/src/shared/mcp_tool_catalogue.py' in text


class TestPlacement:
    def test_unhomed_lists_ids_in_no_set_and_not_operator_only(self) -> None:
        catalogue = _fixture({'mcp__escalation__reload_config': 'operator lever'})
        visible_sets = [
            {'mcp__fused-memory__search', 'Read'},
            {'mcp__escalation__escalate_info'},
        ]
        assert catalogue.unhomed(visible_sets) == (
            'mcp__fused-memory__add_memory',
            'mcp__fused-memory__reload_config',
        )

    def test_server_wildcard_covers_every_tool_of_that_server(self) -> None:
        catalogue = _fixture()
        assert catalogue.unhomed([{'mcp__fused-memory__*'}]) == (
            'mcp__escalation__escalate_info',
            'mcp__escalation__reload_config',
        )

    def test_operator_only_but_visible(self) -> None:
        catalogue = _fixture({
            'mcp__escalation__reload_config': 'operator lever',
            'mcp__fused-memory__add_memory': 'curation',
        })
        assert catalogue.operator_only_but_visible([
            {'mcp__escalation__reload_config'},
            {'mcp__fused-memory__search'},
        ]) == ('mcp__escalation__reload_config',)
        assert catalogue.operator_only_but_visible([{'mcp__fused-memory__*'}]) == (
            'mcp__fused-memory__add_memory',
        )
        assert catalogue.operator_only_but_visible([{'mcp__fused-memory__search'}]) == ()


class TestShippedCatalogue:
    def test_operator_only_is_the_module_mapping(self) -> None:
        assert MCP_TOOL_CATALOGUE.operator_only == OPERATOR_ONLY

    def test_every_operator_only_reason_is_a_non_empty_string(self) -> None:
        assert OPERATOR_ONLY
        for tool_id, reason in OPERATOR_ONLY.items():
            assert isinstance(reason, str) and reason.strip(), tool_id

    def test_serves_both_servers(self) -> None:
        assert set(MCP_TOOL_CATALOGUE.tools) == {FM, ESC}

    def test_get_pin_queue_is_recorded_as_a_read_not_a_lever(self) -> None:
        reason = OPERATOR_ONLY['mcp__fused-memory__get_pin_queue']
        assert 'lever' not in reason
        assert 'reads' in reason
        assert 'lever' in OPERATOR_ONLY['mcp__fused-memory__reorder_pin_queue']
