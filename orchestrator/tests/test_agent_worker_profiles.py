"""What a worker may be sent, run with and return for a role (plans/remote-agent-workers-prd.md §2, §5)."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest
from _agent_worker_peer import NO_INPUTS, review_spec
from shared.backends import Backend
from shared.billing_mode import BillingMode
from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_protocol import InputEntry, InputKind, InputManifest, OutputKind
from orchestrator.agent_tool_policies import relayed_tools
from orchestrator.agent_worker_profiles import (
    ProfileRefused,
    WorkerProfile,
    profile_for,
    profile_named,
    profile_of_role,
)
from orchestrator.agents.roles import IMPLEMENTER, REVIEWER_COMPREHENSIVE, AgentRole

_PROMPT = 'Review the diff of the secret project.'


def _refusal(**overrides: Any) -> str:
    with pytest.raises(ProfileRefused) as refused:
        profile_for(review_spec(prompt=_PROMPT, **overrides))
    return str(refused.value)


def test_a_review_as_the_workflow_sends_it_gets_the_reviewer_profile() -> None:
    profile = profile_for(review_spec())

    assert profile.name == 'reviewer'
    assert profile.role == REVIEWER_COMPREHENSIVE
    assert profile.inputs == {InputKind.PLAN, InputKind.ITERATIONS}
    assert profile.outputs == {
        OutputKind.TRANSCRIPT, OutputKind.VERDICT, OutputKind.MARKUP_OUTBOX, OutputKind.PYTEST_RECORD}


@pytest.mark.parametrize(('overrides', 'named'), [
    ({'profile': 'implementer'}, 'profile'),
    ({'role': 'implementer'}, 'role'),
    *(({'backend': backend}, 'backend') for backend in Backend if backend is not Backend.CLAUDE),
    ({'billing': BillingMode.API}, 'billing'),
    ({'billing': None}, 'billing'),
    ({'sandboxed': False}, 'sandboxed'),
    ({'strict_mcp_config': False}, 'strict_mcp_config'),
    ({'allowed_tools': (*REVIEWER_COMPREHENSIVE.allowed_tools, 'Edit')}, 'allowed_tools'),
    ({'allowed_tools': None}, 'allowed_tools'),
    ({'disallowed_tools': tuple(REVIEWER_COMPREHENSIVE.disallowed_tools)[1:]}, 'disallowed_tools'),
    ({'required_mcp_servers': frozenset()}, 'required_mcp_servers'),
    ({'required_mcp_servers': frozenset({'verdict-tools', 'fused-memory'})}, 'required_mcp_servers'),
    ({'session_id': None}, 'session_id'),
    ({'session_id': None, 'resume_session_id': 'an-earlier-session'}, 'resume_session_id'),
], ids=lambda part: '-'.join(part) if isinstance(part, dict) else None)
def test_one_wrong_field_is_enough_to_be_refused_by_name(overrides: dict[str, Any], named: str) -> None:
    reason = _refusal(**overrides)

    assert reason.startswith(f'{named} ')
    assert _PROMPT not in reason


def test_a_profile_is_found_by_the_name_a_spec_pins() -> None:
    assert profile_named('reviewer') == profile_for(review_spec())
    with pytest.raises(ProfileRefused, match='profile writer is unknown'):
        profile_named('writer')


def test_only_the_files_the_profile_reads_may_be_sent() -> None:
    profile = profile_for(review_spec())
    everything = InputManifest(entries=tuple(InputEntry(kind=kind, size=1, sha256='1' * 64) for kind in InputKind))
    plan_only = WorkerProfile(
        name='plan-only', role=REVIEWER_COMPREHENSIVE, inputs=frozenset({InputKind.PLAN}), outputs=frozenset())

    profile.check_inputs(NO_INPUTS)
    profile.check_inputs(everything)
    with pytest.raises(ProfileRefused, match='iterations.jsonl'):
        plan_only.check_inputs(everything)


def _writer(role: AgentRole) -> WorkerProfile:
    return WorkerProfile(name='writer', role=role, inputs=frozenset(), outputs=frozenset())


def test_a_profile_relays_the_central_tools_of_its_role() -> None:
    profile = _writer(IMPLEMENTER)
    spec = review_spec(role='implementer', profile='writer', role_policy=IMPLEMENTER)

    profile.check(spec)
    assert profile.relayed == relayed_tools(IMPLEMENTER)
    assert set(profile.relayed) == set(McpServer)
    assert profile_named('reviewer').relayed == {}


def test_a_role_with_a_tool_nobody_wrote_a_policy_for_runs_on_no_worker() -> None:
    unpoliced = 'mcp__fused-memory__get_tasks'
    role = dataclasses.replace(
        IMPLEMENTER, ungranted_visible_tools=IMPLEMENTER.ungranted_visible_tools | {unpoliced})
    profile = _writer(role)

    with pytest.raises(ProfileRefused, match=unpoliced):
        profile.check(review_spec(role='implementer', profile='writer', role_policy=role))


def test_a_role_has_the_profile_that_runs_it_or_none() -> None:
    assert profile_of_role('reviewer_comprehensive') is profile_named('reviewer')
    assert profile_of_role('implementer') is None
