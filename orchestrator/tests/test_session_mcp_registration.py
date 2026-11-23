"""Tests for orchestrator.session_mcp_registration: which per-invocation MCP
servers a session's transcript shows the CLI registered."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path

import pytest

from orchestrator.agents.roles import (
    ARCHITECT,
    DEBUGGER,
    DEEP_REVIEWER,
    IMPLEMENTER,
    JUDGE,
    MERGER,
    SIMPLE_TASK,
    STEWARD,
)
from orchestrator.session_mcp_registration import (
    PER_INVOCATION_MCP_SERVERS,
    PLAN_TOOLS_MCP_SERVER,
    VERDICT_TOOLS_MCP_SERVER,
    registered_mcp_servers,
    required_session_servers,
    unregistered_session_servers,
)


def _delta(added=(), readded=(), removed=()) -> dict:
    return {
        'type': 'attachment',
        'attachment': {
            'type': 'deferred_tools_delta',
            'addedNames': list(added),
            'removedNames': list(removed),
            'readdedNames': list(readded),
            'pendingMcpServers': [],
            'needsAuthMcpServers': [],
        },
    }


_USER = {'type': 'user', 'message': {'role': 'user', 'content': 'go'}}
_ASSISTANT = {'type': 'assistant', 'message': {'role': 'assistant', 'content': []}}


class TestRegisteredMcpServers:
    def test_collects_every_server_named_by_an_mcp_tool(self):
        records = [
            _USER,
            _delta(added=[
                'Bash', 'Read', 'WebSearch',
                'mcp__fused-memory__search',
                'mcp__escalation__escalate_info',
                'mcp__plan-tools__create_plan',
            ]),
            _ASSISTANT,
        ]
        assert registered_mcp_servers(records) == frozenset(
            {'fused-memory', 'escalation', 'plan-tools'}
        )

    def test_task_3403_failure_shape_lacks_plan_tools(self):
        records = [
            _USER,
            _delta(added=[
                'Bash',
                'mcp__fused-memory__search',
                'mcp__fused-memory__add_memory',
                'mcp__escalation__escalate_blocker',
            ]),
            _ASSISTANT,
        ]
        servers = registered_mcp_servers(records)
        assert servers == frozenset({'fused-memory', 'escalation'})
        assert 'plan-tools' not in servers

    def test_unions_late_registration_and_readded_names(self):
        records = [
            _delta(added=['mcp__fused-memory__search']),
            _ASSISTANT,
            _delta(added=['mcp__plan-tools__confirm_plan']),
            _delta(readded=['mcp__verdict-tools__submit_review_verdict']),
        ]
        assert registered_mcp_servers(records) == frozenset(
            {'fused-memory', 'plan-tools', 'verdict-tools'}
        )

    def test_no_delta_record_is_unknown(self):
        assert registered_mcp_servers([_USER, _ASSISTANT]) is None
        assert registered_mcp_servers([]) is None

    def test_deltas_naming_only_builtins_are_unknown(self):
        records = [_delta(added=['Bash', 'Read']), _delta(readded=['Grep'])]
        assert registered_mcp_servers(records) is None

    def test_malformed_input_is_skipped_without_raising(self):
        records = [
            'not a dict',
            None,
            42,
            {'type': 'attachment'},
            {'type': 'attachment', 'attachment': 'not a dict'},
            {'type': 'attachment', 'attachment': {'type': 'deferred_tools_delta', 'addedNames': 'x'}},
            {'type': 'attachment', 'attachment': {'type': 'deferred_tools_delta', 'addedNames': [7, None]}},
            _delta(added=['mcp__', 'mcp____tool', 'mcp__verdict-tools__submit_review_verdict']),
        ]
        assert registered_mcp_servers(records) == frozenset({'verdict-tools'})

    def test_other_attachment_types_are_ignored(self):
        records = [
            {
                'type': 'attachment',
                'attachment': {'type': 'something_else', 'addedNames': ['mcp__plan-tools__create_plan']},
            },
        ]
        assert registered_mcp_servers(records) is None


_ZERO_GRANT_PLAN_TOOLS_ROLE = dataclasses.replace(
    IMPLEMENTER,
    allowed_tools=[t for t in IMPLEMENTER.allowed_tools if not t.startswith('mcp__plan-tools__')],
)


class TestRequiredSessionServers:
    @pytest.mark.parametrize('role', [ARCHITECT, IMPLEMENTER, DEBUGGER, SIMPLE_TASK])
    def test_plan_tools_roles_require_plan_tools(self, role):
        assert required_session_servers(role) == frozenset({PLAN_TOOLS_MCP_SERVER})

    @pytest.mark.parametrize('role', [JUDGE, MERGER])
    def test_verdict_tools_roles_require_verdict_tools(self, role):
        assert required_session_servers(role) == frozenset({VERDICT_TOOLS_MCP_SERVER})

    @pytest.mark.parametrize('role', [STEWARD, DEEP_REVIEWER])
    def test_orchestrator_only_roles_require_nothing(self, role):
        assert required_session_servers(role) == frozenset()

    def test_plan_tools_family_without_a_grant_requires_nothing(self):
        assert 'plan_tools' in _ZERO_GRANT_PLAN_TOOLS_ROLE.mcp_families
        assert required_session_servers(_ZERO_GRANT_PLAN_TOOLS_ROLE) == frozenset()

    def test_per_invocation_servers_are_the_two_family_servers(self):
        assert frozenset(
            {PLAN_TOOLS_MCP_SERVER, VERDICT_TOOLS_MCP_SERVER}
        ) == PER_INVOCATION_MCP_SERVERS


_SID = 'sess-0001'
_WITHOUT_PLAN_TOOLS = ['Bash', 'mcp__fused-memory__search', 'mcp__escalation__escalate_info']
_WITH_PLAN_TOOLS = [*_WITHOUT_PLAN_TOOLS, 'mcp__plan-tools__create_plan']


def _write_transcript(config_dir: Path, session_id: str, records: list[dict]) -> None:
    path = config_dir / 'projects' / '-encoded-cwd' / f'{session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(''.join(json.dumps(r) + '\n' for r in records))


@pytest.mark.asyncio
class TestUnregisteredSessionServers:
    async def test_architect_missing_plan_tools(self, tmp_path):
        _write_transcript(tmp_path, _SID, [_USER, _delta(added=_WITHOUT_PLAN_TOOLS), _ASSISTANT])
        assert await unregistered_session_servers(ARCHITECT, tmp_path, _SID) == frozenset(
            {'plan-tools'}
        )

    async def test_architect_with_plan_tools_misses_nothing(self, tmp_path):
        _write_transcript(tmp_path, _SID, [_delta(added=_WITH_PLAN_TOOLS)])
        assert await unregistered_session_servers(ARCHITECT, tmp_path, _SID) == frozenset()

    async def test_absent_transcript_misses_nothing(self, tmp_path):
        assert await unregistered_session_servers(ARCHITECT, tmp_path, _SID) == frozenset()

    async def test_transcript_without_delta_misses_nothing(self, tmp_path):
        _write_transcript(tmp_path, _SID, [_USER, _ASSISTANT])
        assert await unregistered_session_servers(ARCHITECT, tmp_path, _SID) == frozenset()

    async def test_no_config_dir_misses_nothing(self):
        assert await unregistered_session_servers(ARCHITECT, None, _SID) == frozenset()

    async def test_empty_session_id_misses_nothing(self, tmp_path):
        _write_transcript(tmp_path, '', [_delta(added=_WITHOUT_PLAN_TOOLS)])
        assert await unregistered_session_servers(ARCHITECT, tmp_path, '') == frozenset()

    async def test_role_requiring_nothing_needs_no_transcript(self, tmp_path):
        _write_transcript(tmp_path, _SID, [_delta(added=['mcp__fused-memory__search'])])
        assert await unregistered_session_servers(STEWARD, tmp_path, _SID) == frozenset()
        assert await unregistered_session_servers(STEWARD, None, '') == frozenset()

    async def test_zero_grant_plan_tools_role_is_not_flagged(self, tmp_path):
        _write_transcript(tmp_path, _SID, [_delta(added=_WITHOUT_PLAN_TOOLS)])
        assert (
            await unregistered_session_servers(_ZERO_GRANT_PLAN_TOOLS_ROLE, tmp_path, _SID)
            == frozenset()
        )
