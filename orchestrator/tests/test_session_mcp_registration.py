"""Tests for orchestrator.session_mcp_registration: which per-invocation MCP
servers a session's transcript shows the CLI registered."""

from __future__ import annotations

from orchestrator.session_mcp_registration import registered_mcp_servers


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
