"""Tests for orchestrator.session_mcp_registration: which per-invocation MCP
servers a session required, whether it lost one, and how the workflow recovers it."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _transcript_records import (
    ASSISTANT,
    USER,
    WITH_PLAN_TOOLS,
    WITHOUT_PLAN_TOOLS,
    assistant_tool_use,
    deferred_tools_delta,
    failed_entry,
    to_jsonl,
)
from escalation.models import Escalation
from shared.cli_result import AgentResult
from shared.mcp_connect_status import FailedMcpServer

from orchestrator.agents.roles import (
    ARCHITECT,
    DEBUGGER,
    DEEP_REVIEWER,
    IMPLEMENTER,
    JUDGE,
    MERGER,
    ROLES,
    SIMPLE_TASK,
    STEWARD,
)
from orchestrator.mcp_lifecycle import (
    PLAN_TOOLS_MCP_SERVER,
    VERDICT_TOOLS_MCP_SERVER,
    compose_invocation_mcp_config,
)
from orchestrator.session_mcp_registration import (
    PER_INVOCATION_MCP_SERVERS,
    McpLossPath,
    SessionMcpLoss,
    escalations_about_lost_servers,
    mcp_reconnect_resume_prompt,
    registered_mcp_servers,
    required_session_servers,
    session_mcp_loss,
)


class TestRegisteredMcpServers:
    def test_collects_every_server_named_by_an_mcp_tool(self):
        records = [
            USER,
            deferred_tools_delta(added=[
                'Bash', 'Read', 'WebSearch',
                'mcp__fused-memory__search',
                'mcp__escalation__escalate_info',
                'mcp__plan-tools__create_plan',
            ]),
            ASSISTANT,
        ]
        assert registered_mcp_servers(records) == frozenset(
            {'fused-memory', 'escalation', 'plan-tools'}
        )

    def test_task_3403_failure_shape_lacks_plan_tools(self):
        records = [
            USER,
            deferred_tools_delta(added=[
                'Bash',
                'mcp__fused-memory__search',
                'mcp__fused-memory__add_memory',
                'mcp__escalation__escalate_blocker',
            ]),
            ASSISTANT,
        ]
        assert registered_mcp_servers(records) == frozenset({'fused-memory', 'escalation'})

    def test_unions_late_registration_and_readded_names(self):
        records = [
            deferred_tools_delta(added=['mcp__fused-memory__search']),
            ASSISTANT,
            deferred_tools_delta(added=['mcp__plan-tools__confirm_plan']),
            deferred_tools_delta(readded=['mcp__verdict-tools__submit_review_verdict']),
        ]
        assert registered_mcp_servers(records) == frozenset(
            {'fused-memory', 'plan-tools', 'verdict-tools'}
        )

    def test_no_delta_record_is_unknown(self):
        assert registered_mcp_servers([USER, ASSISTANT]) is None
        assert registered_mcp_servers([]) is None

    def test_deltas_naming_only_builtins_are_unknown(self):
        records = [deferred_tools_delta(added=['Bash', 'Read']), deferred_tools_delta(readded=['Grep'])]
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
            deferred_tools_delta(added=['mcp__', 'mcp____tool', 'mcp__verdict-tools__submit_review_verdict']),
        ]
        assert registered_mcp_servers(records) == frozenset({'verdict-tools'})

    def test_a_called_mcp_tool_proves_its_server_registered(self):
        records = [
            USER,
            deferred_tools_delta(added=WITHOUT_PLAN_TOOLS),
            assistant_tool_use('mcp__plan-tools__create_plan'),
        ]
        assert registered_mcp_servers(records) == frozenset(
            {'fused-memory', 'escalation', 'plan-tools'}
        )

    def test_calls_without_an_mcp_listing_stay_unknown(self):
        records = [
            deferred_tools_delta(added=['Bash']),
            assistant_tool_use('mcp__fused-memory__search'),
            assistant_tool_use('Read'),
        ]
        assert registered_mcp_servers(records) is None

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

    @pytest.mark.parametrize('role', list(ROLES.values()), ids=list(ROLES))
    def test_required_servers_are_ones_the_composer_injects(self, role, tmp_path):
        mcp_config = compose_invocation_mcp_config(
            role, mcp=None, escalation_url=None, escalation_identity=None,
            cwd=tmp_path, task_root=tmp_path,
            strict_mcp_config=False, sandboxed=role.sandboxed,
        )
        injected = frozenset((mcp_config or {}).get('mcpServers', {}))
        assert required_session_servers(role) <= injected <= PER_INVOCATION_MCP_SERVERS

    def test_per_invocation_servers_are_the_two_family_servers(self):
        assert frozenset(
            {PLAN_TOOLS_MCP_SERVER, VERDICT_TOOLS_MCP_SERVER}
        ) == PER_INVOCATION_MCP_SERVERS


_SID = 'sess-0001'


def _write_transcript(config_dir: Path, session_id: str, records: list[dict]) -> None:
    path = config_dir / 'projects' / '-encoded-cwd' / f'{session_id}.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(to_jsonl(records))


_OK = AgentResult(success=True, output='done')


async def _loss(role, config_dir, session_id, result=_OK):
    return await session_mcp_loss(role, result, config_dir=config_dir, session_id=session_id)


@pytest.mark.asyncio
class TestSessionMcpLossStartupPoll:
    async def test_a_watchdog_kill_is_a_startup_loss_without_a_transcript_read(self):
        killed = AgentResult(
            success=False,
            output='',
            failed_mcp_servers=(FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),),
        )

        loss = await _loss(SIMPLE_TASK, None, _SID, result=killed)

        assert loss == SessionMcpLoss(
            path=McpLossPath.STARTUP_POLL,
            session_id=_SID,
            servers=frozenset({'plan-tools'}),
            error_codes={'plan-tools': 'CONNECT_TIMEOUT'},
        )


@pytest.mark.asyncio
class TestSessionMcpLossPostSession:
    async def test_architect_missing_plan_tools_names_its_error_code(self, tmp_path):
        _write_transcript(tmp_path, _SID, [
            USER,
            deferred_tools_delta(
                added=WITHOUT_PLAN_TOOLS, failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')],
            ),
            ASSISTANT,
        ])

        loss = await _loss(ARCHITECT, tmp_path, _SID)

        assert loss == SessionMcpLoss(
            path=McpLossPath.POST_SESSION,
            session_id=_SID,
            servers=frozenset({'plan-tools'}),
            error_codes={'plan-tools': 'CONNECT_TIMEOUT'},
        )

    async def test_a_missing_server_without_a_failure_entry_has_no_code(self, tmp_path):
        _write_transcript(tmp_path, _SID, [USER, deferred_tools_delta(added=WITHOUT_PLAN_TOOLS), ASSISTANT])

        loss = await _loss(ARCHITECT, tmp_path, _SID)

        assert loss is not None
        assert loss.error_codes == {'plan-tools': None}

    async def test_a_resume_that_registered_the_server_loses_nothing(self, tmp_path):
        _write_transcript(tmp_path, _SID, [
            USER,
            deferred_tools_delta(
                added=WITHOUT_PLAN_TOOLS, failed=[failed_entry('plan-tools', 'CONNECT_TIMEOUT')],
            ),
            ASSISTANT,
            USER,
            deferred_tools_delta(added=['mcp__plan-tools__create_plan']),
            ASSISTANT,
        ])

        assert await _loss(ARCHITECT, tmp_path, _SID) is None

    async def test_architect_with_plan_tools_loses_nothing(self, tmp_path):
        _write_transcript(tmp_path, _SID, [deferred_tools_delta(added=WITH_PLAN_TOOLS)])
        assert await _loss(ARCHITECT, tmp_path, _SID) is None

    async def test_absent_transcript_loses_nothing(self, tmp_path):
        assert await _loss(ARCHITECT, tmp_path, _SID) is None

    async def test_transcript_without_delta_loses_nothing(self, tmp_path):
        _write_transcript(tmp_path, _SID, [USER, ASSISTANT])
        assert await _loss(ARCHITECT, tmp_path, _SID) is None

    async def test_no_config_dir_loses_nothing(self):
        assert await _loss(ARCHITECT, None, _SID) is None

    async def test_empty_session_id_loses_nothing(self, tmp_path):
        _write_transcript(tmp_path, '', [deferred_tools_delta(added=WITHOUT_PLAN_TOOLS)])
        assert await _loss(ARCHITECT, tmp_path, '') is None

    async def test_role_requiring_nothing_needs_no_transcript(self, tmp_path):
        _write_transcript(tmp_path, _SID, [deferred_tools_delta(added=['mcp__fused-memory__search'])])
        assert await _loss(STEWARD, tmp_path, _SID) is None
        assert await _loss(STEWARD, None, '') is None

    async def test_zero_grant_plan_tools_role_is_not_flagged(self, tmp_path):
        _write_transcript(tmp_path, _SID, [deferred_tools_delta(added=WITHOUT_PLAN_TOOLS)])
        assert await _loss(_ZERO_GRANT_PLAN_TOOLS_ROLE, tmp_path, _SID) is None


class TestSessionMcpLossInvariants:
    def test_a_loss_names_at_least_one_server(self):
        with pytest.raises(ValueError, match='servers'):
            SessionMcpLoss(McpLossPath.POST_SESSION, _SID, frozenset(), {})

    def test_error_codes_cover_exactly_the_lost_servers(self):
        with pytest.raises(ValueError, match='error_codes.*servers|servers.*error_codes'):
            SessionMcpLoss(
                McpLossPath.POST_SESSION, _SID, frozenset({'plan-tools'}), {'verdict-tools': None},
            )


def test_the_reconnect_prompt_names_the_lost_servers():
    prompt = mcp_reconnect_resume_prompt(frozenset({'plan-tools'}))

    assert 'plan-tools' in prompt
    assert prompt.strip()


_SINCE = datetime(2026, 12, 15, 12, 0, 0, tzinfo=UTC)


def _escalation(**overrides) -> Escalation:
    fields: dict = {
        'id': 'esc-42-1',
        'task_id': '42',
        'agent_role': 'simple_task',
        'severity': 'blocking',
        'category': 'infra_issue',
        'summary': 'plan-tools MCP unreachable: mark_step_done missing',
        'timestamp': (_SINCE + timedelta(seconds=30)).isoformat(),
        **overrides,
    }
    return Escalation(**fields)


def _select(pending: list[Escalation]) -> list[Escalation]:
    return escalations_about_lost_servers(
        pending, role_name='simple_task', servers=frozenset({'plan-tools'}), since=_SINCE,
    )


class TestEscalationsAboutLostServers:
    def test_selects_the_roles_pending_l0_infra_issue_naming_a_lost_server(self):
        matching = _escalation()

        assert _select([matching]) == [matching]

    def test_a_server_named_only_in_the_detail_is_selected(self):
        matching = _escalation(summary='tools missing', detail='the plan-tools server never answered')

        assert _select([matching]) == [matching]

    @pytest.mark.parametrize(
        'overrides',
        [
            pytest.param({'agent_role': 'architect'}, id='another-role'),
            pytest.param({'category': 'design_concern'}, id='another-category'),
            pytest.param({'level': 1}, id='level-1'),
            pytest.param({'timestamp': (_SINCE - timedelta(seconds=1)).isoformat()}, id='before-since'),
            pytest.param({'summary': 'fused-memory is down', 'detail': ''}, id='names-no-lost-server'),
            pytest.param({'status': 'resolved'}, id='not-pending'),
            pytest.param({'timestamp': 'not-a-time'}, id='unparseable-timestamp'),
        ],
    )
    def test_excludes(self, overrides):
        assert _select([_escalation(**overrides)]) == []


