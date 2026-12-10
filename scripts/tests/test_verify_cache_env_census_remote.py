"""Tests for scripts/verify_cache_env_census_remote.py: one full verify of a commit on one remote verify host,
admitted by the running orchestrator's pool (plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.20 leaf C2)."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping

import pytest
import verify_cache_env_census_remote as remote
from shared.mcp_session import McpCallError, McpFailureKind

Cause = remote.UnreachedCause


def _host(name: str, *, slot_state: str | None = 'free', quarantined: bool = False, quarantine_class: str | None = None) -> dict[str, object]:
    return {
        'name': name,
        'is_local': False,
        'slot_state': slot_state,
        'quarantined': quarantined,
        'quarantine_class': quarantine_class,
        'streak': None,
        'reason': None,
    }


def _tool_body(payload: object, *, is_error: bool = False) -> dict[str, object]:
    """A JSON-RPC body carrying *payload* as an MCP tool result's text block, as the escalation server answers."""
    text = payload if isinstance(payload, str) else json.dumps(payload)
    return {
        'jsonrpc': '2.0',
        'id': 1,
        'result': {'content': [{'type': 'text', 'text': text}], 'isError': is_error},
    }


class _FakeCallTool:
    def __init__(self, answer: dict[str, object] | None = None, raises: Exception | None = None) -> None:
        self.answer = answer
        self.raises = raises
        self.calls: list[tuple[str, Mapping[str, object]]] = []

    async def __call__(self, name: str, arguments: Mapping[str, object]) -> dict:
        self.calls.append((name, arguments))
        if self.raises is not None:
            raise self.raises
        assert self.answer is not None
        return self.answer


def _read(call_tool: _FakeCallTool) -> remote.PoolReading:
    return asyncio.run(remote.EscalationPool(call_tool=call_tool).read())


def _reading(*hosts: tuple[str, remote.HostState]) -> Mapping[str, remote.HostState]:
    return dict(hosts)


FREE = remote.HostState(quarantined=False, quarantine_class=None, slot_state='free')


class TestAdmission:
    @pytest.mark.parametrize('slot_state', ['free', 'busy'])
    def test_a_listed_host_not_quarantined_is_admitted_free_or_busy(self, slot_state: str) -> None:
        state = remote.HostState(quarantined=False, quarantine_class=None, slot_state=slot_state)
        assert remote.admission(_reading(('box', state)), 'box') is None

    def test_a_quarantined_host_is_refused_naming_its_class(self) -> None:
        state = remote.HostState(quarantined=True, quarantine_class='ru', slot_state='free')
        refused = remote.admission(_reading(('box', state)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.QUARANTINED
        assert 'ru' in refused.reason

    def test_a_parked_slot_is_refused(self) -> None:
        state = remote.HostState(quarantined=False, quarantine_class=None, slot_state='parked')
        refused = remote.admission(_reading(('box', state)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.PARKED

    def test_a_host_the_pool_does_not_list_is_refused(self) -> None:
        refused = remote.admission(_reading(('spare', FREE)), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.NOT_IN_POOL
        assert 'box' in refused.reason

    def test_a_pool_listing_no_host_says_the_allocator_is_not_built(self) -> None:
        refused = remote.admission(_reading(), 'box')
        assert isinstance(refused, remote.Unreached)
        assert refused.cause is Cause.NOT_IN_POOL
        assert 'no host' in refused.reason
        assert 'allocator' in refused.reason

    def test_an_unreadable_pool_is_refused_with_its_reason(self) -> None:
        refused = remote.admission(remote.PoolUnreadable('the merge worker is not available'), 'box')
        assert refused == remote.Unreached(Cause.POOL_UNREADABLE, 'the merge worker is not available')


class TestEscalationPool:
    def test_it_asks_get_merge_queue_once_with_no_arguments(self) -> None:
        call_tool = _FakeCallTool(_tool_body({'hosts': []}))
        _read(call_tool)
        assert call_tool.calls == [('get_merge_queue', {})]

    def test_a_snapshot_becomes_one_host_state_per_listed_host(self) -> None:
        call_tool = _FakeCallTool(_tool_body({
            'entries': [],
            'hosts': [
                _host('box', slot_state='busy'),
                _host('spare', slot_state=None, quarantined=True, quarantine_class='skew'),
            ],
        }))
        assert _read(call_tool) == {
            'box': remote.HostState(quarantined=False, quarantine_class=None, slot_state='busy'),
            'spare': remote.HostState(quarantined=True, quarantine_class='skew', slot_state=None),
        }

    def test_an_error_snapshot_is_unreadable_carrying_its_text(self) -> None:
        call_tool = _FakeCallTool(_tool_body({'error': 'Merge queue not available — orchestrator not running'}))
        reading = _read(call_tool)
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'orchestrator not running' in reading.reason

    def test_an_is_error_envelope_is_unreadable_carrying_its_text(self) -> None:
        call_tool = _FakeCallTool(_tool_body('tool get_merge_queue raised: boom', is_error=True))
        reading = _read(call_tool)
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'boom' in reading.reason

    def test_a_call_that_raises_is_unreadable_carrying_its_text(self) -> None:
        call_tool = _FakeCallTool(raises=McpCallError(McpFailureKind.TRANSPORT, 'connection refused'))
        reading = _read(call_tool)
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'connection refused' in reading.reason

    def test_a_body_with_no_tool_result_is_unreadable(self) -> None:
        reading = _read(_FakeCallTool(_tool_body('not json at all')))
        assert isinstance(reading, remote.PoolUnreadable)

    @pytest.mark.parametrize(
        ('entry', 'field'),
        [
            ({k: v for k, v in _host('box').items() if k != 'quarantined'}, 'quarantined'),
            ({**_host('box'), 'quarantined': 'no'}, 'quarantined'),
            ({**_host('box'), 'name': 7}, 'name'),
            ({**_host('box'), 'slot_state': 3}, 'slot_state'),
            ({**_host('box'), 'quarantine_class': ['ru']}, 'quarantine_class'),
            ({k: v for k, v in _host('box').items() if k != 'slot_state'}, 'slot_state'),
        ],
    )
    def test_a_malformed_hosts_entry_is_unreadable_naming_the_field(self, entry: dict[str, object], field: str) -> None:
        reading = _read(_FakeCallTool(_tool_body({'hosts': [_host('spare'), entry]})))
        assert isinstance(reading, remote.PoolUnreadable)
        assert field in reading.reason

    @pytest.mark.parametrize('snapshot', [{}, {'hosts': 'box'}, {'hosts': ['box']}])
    def test_a_snapshot_with_no_hosts_list_is_unreadable(self, snapshot: dict[str, object]) -> None:
        reading = _read(_FakeCallTool(_tool_body(snapshot)))
        assert isinstance(reading, remote.PoolUnreadable)
        assert 'hosts' in reading.reason
