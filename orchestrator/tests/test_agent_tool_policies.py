"""What a worker's agent may ask of the central tools (``plans/remote-agent-workers-prd.md`` §6)."""

from __future__ import annotations

import copy
import dataclasses
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Final
from unittest.mock import AsyncMock

import pytest
from _escalation_server_factory import dark_factory_server
from escalation.queue import EscalationQueue
from fused_memory.server.tools import create_mcp_server
from shared.mcp_tool_catalogue import MCP_TOOL_CATALOGUE, McpServer

from orchestrator.agent_tool_policies import (
    TOOL_POLICIES,
    WITHHELD,
    ArgumentRule,
    Caller,
    CallRefused,
    ToolPolicy,
    ToolsNotRelayed,
    relayed_tools,
)
from orchestrator.agents.roles import IMPLEMENTER, REVIEWER_COMPREHENSIVE, AgentRole

ROOT: Final = '/srv/dark-factory'
CALLER: Final = Caller(project_id='dark_factory', project_root=ROOT, task_id='42', role='implementer')
AGENT: Final = 'claude-task-42-implementer'

OWN: Final[dict[ArgumentRule, str]] = {
    ArgumentRule.PROJECT_ID: 'dark_factory', ArgumentRule.PROJECT_ROOT: ROOT, ArgumentRule.OWN_TASK: '42',
    ArgumentRule.ROLE: 'implementer', ArgumentRule.AGENT_ID: AGENT,
}
FOREIGN: Final[dict[ArgumentRule, Any]] = {
    ArgumentRule.PROJECT_ID: 'reify', ArgumentRule.PROJECT_ROOT: '/srv/reify', ArgumentRule.OWN_TASK: '43',
    ArgumentRule.ROLE: 'steward', ArgumentRule.AGENT_ID: 'claude-task-43-steward',
}
BOUND: Final = [
    pytest.param(policy, name, rule, id=f'{policy.tool}-{name}')
    for policy in TOOL_POLICIES for name, rule in policy.arguments.items() if rule in OWN
]
FREE_TEXT: Final = 'what-the-agent-wrote'


def _policy(tool: str) -> ToolPolicy:
    (policy,) = (policy for policy in TOOL_POLICIES if policy.tool == tool)
    return policy


# --- Who is calling ----------------------------------------------------------


@pytest.mark.parametrize(('policy', 'name', 'rule'), BOUND)
def test_an_identity_that_is_left_out_is_the_callers(policy: ToolPolicy, name: str, rule: ArgumentRule) -> None:
    assert policy.bind({}, CALLER)[name] == OWN[rule]
    assert policy.bind({name: None}, CALLER)[name] == OWN[rule]


@pytest.mark.parametrize(('policy', 'name', 'rule'), BOUND)
def test_the_callers_own_identity_passes(policy: ToolPolicy, name: str, rule: ArgumentRule) -> None:
    assert policy.bind({name: OWN[rule]}, CALLER)[name] == OWN[rule]


@pytest.mark.parametrize(('policy', 'name', 'rule'), BOUND)
def test_another_identity_is_refused(policy: ToolPolicy, name: str, rule: ArgumentRule) -> None:
    free = {argument: FREE_TEXT for argument, other in policy.arguments.items() if other is ArgumentRule.FREE}

    with pytest.raises(CallRefused) as refused:
        policy.bind({**free, name: FOREIGN[rule]}, CALLER)

    assert name in str(refused.value)
    assert OWN[rule] in str(refused.value)
    assert FREE_TEXT not in str(refused.value)


@pytest.mark.parametrize('identity', [[], {}, True, 42.0, '42,43', 'dark_factory:42', ''])
def test_what_is_no_plain_identity_is_refused(identity: object) -> None:
    with pytest.raises(CallRefused, match='id must be 42'):
        _policy('update_task').bind({'id': identity}, CALLER)


@pytest.mark.parametrize(('tool', 'name', 'spelling', 'canonical'), [
    ('update_task', 'id', 42, '42'),
    ('update_task', 'id', ' 42 ', '42'),
    ('escalate_info', 'task_id', 42, '42'),
    ('get_task', 'project_root', f'{ROOT}/', ROOT),
    ('get_task', 'project_root', '/srv/./dark-factory//', ROOT),
])
def test_another_spelling_of_the_same_identity_is_forwarded_as_the_canonical_one(
    tool: str, name: str, spelling: object, canonical: str,
) -> None:
    assert _policy(tool).bind({name: spelling}, CALLER)[name] == canonical


def test_the_other_arguments_are_forwarded_as_they_came() -> None:
    sent = {'query': FREE_TEXT, 'limit': 3, 'agent_id': 'claude-task-7-steward', 'stores': None}

    assert _policy('search').bind(sent, CALLER) == {
        **sent, 'project_id': 'dark_factory', 'caller_agent_id': AGENT, 'caller_task_id': '42'}


# --- Arguments no worker may set ---------------------------------------------


@pytest.mark.parametrize(('tool', 'name'), [
    ('update_task', 'client_op_id'),
    ('update_task', 'status'),
    ('update_task', 'tag'),
    ('declare_defect', 'tag'),
    ('submit_task', 'planning_mode'),
    ('submit_task', 'task_kind'),
    ('submit_task', 'routing_override_reason'),
    ('escalate_info', 'worktree'),
    ('escalate_blocker', 'worktree'),
    ('add_memory', 'session_id'),
    ('get_entity', 'session_id'),
    ('search', 'no_such_argument'),
])
def test_an_argument_the_policy_does_not_know_is_refused_by_name(tool: str, name: str) -> None:
    with pytest.raises(CallRefused, match=name) as refused:
        _policy(tool).bind({name: FREE_TEXT}, CALLER)

    assert FREE_TEXT not in str(refused.value)


# --- Other tasks -------------------------------------------------------------

REFERENCES: Final = [
    ('get_task', 'id'), ('get_statuses', 'ids'), ('search_tasks', 'similar_to'), ('get_task_escalations', 'task_id'),
    ('submit_task', 'dependencies'), ('update_task', 'dependencies'),
]


@pytest.mark.parametrize(('tool', 'name'), REFERENCES)
@pytest.mark.parametrize(('sent', 'forwarded'), [
    ('12', '12'), (12, '12'), ('12, 13', '12,13'), (['12', 13], ['12', '13']), ('', ''), ([], []), (None, None),
])
def test_another_task_of_this_project_may_be_named(tool: str, name: str, sent: object, forwarded: object) -> None:
    assert _policy(tool).bind({name: sent}, CALLER)[name] == forwarded


@pytest.mark.parametrize(('tool', 'name'), REFERENCES)
def test_a_task_reference_that_is_left_out_stays_out(tool: str, name: str) -> None:
    assert name not in _policy(tool).bind({}, CALLER)


@pytest.mark.parametrize(('tool', 'name'), REFERENCES)
@pytest.mark.parametrize('sent', [
    'reify:12', '12,reify:12', ['12', 'reify:12'], 'dark_factory:12', '/srv/reify#12', True, 1.5, {'id': '12'},
    [['12']], [None],
])
def test_a_task_of_another_project_cannot_be_named(tool: str, name: str, sent: object) -> None:
    with pytest.raises(CallRefused, match=f'{name} .*bare task ids'):
        _policy(tool).bind({name: sent}, CALLER)


# --- Metadata ----------------------------------------------------------------

WITH_METADATA: Final = ['submit_task', 'update_task']


@pytest.fixture(params=['object', 'json'])
def spelled(request: pytest.FixtureRequest) -> Any:
    """Metadata as an object, and as a JSON string."""
    return (lambda metadata: metadata) if request.param == 'object' else json.dumps


@pytest.mark.parametrize('tool', WITH_METADATA)
def test_metadata_may_name_the_own_task_and_project(tool: str, spelled: Any) -> None:
    sent = {'spawned_from': 42, 'filed_from_project': 'dark_factory', 'files': ['a.py']}

    assert _policy(tool).bind({'metadata': spelled(sent)}, CALLER)['metadata'] == {**sent, 'spawned_from': '42'}


@pytest.mark.parametrize('tool', WITH_METADATA)
def test_metadata_that_names_no_origin_gets_none(tool: str, spelled: Any) -> None:
    sent = {'spawned_from': None, 'files': ['a.py']}

    assert _policy(tool).bind({'metadata': spelled(sent)}, CALLER)['metadata'] == sent


@pytest.mark.parametrize('tool', WITH_METADATA)
@pytest.mark.parametrize(('key', 'value', 'right'), [
    ('spawned_from', '43', '42'),
    ('spawned_from', 'reify:42', '42'),
    ('filed_from_project', 'reify', 'dark_factory'),
    ('external_deps', ['reify:12'], 'external_deps'),
    ('external_deps', None, 'external_deps'),
])
def test_metadata_that_claims_another_origin_is_refused(
    tool: str, spelled: Any, key: str, value: object, right: str,
) -> None:
    with pytest.raises(CallRefused, match=f'metadata.{key}') as refused:
        _policy(tool).bind({'metadata': spelled({key: value, 'note': FREE_TEXT})}, CALLER)

    assert right in str(refused.value)
    assert FREE_TEXT not in str(refused.value)


@pytest.mark.parametrize('tool', WITH_METADATA)
@pytest.mark.parametrize(('key', 'value'), [
    ('task_kind', 'deterministic'), ('before_done', {'script': 'scripts/x.sh'}), ('always_escalates', True),
    ('task_kind', None),
])
def test_metadata_cannot_replace_the_agent_that_works_on_a_task(
    tool: str, spelled: Any, key: str, value: object,
) -> None:
    with pytest.raises(CallRefused, match=f'metadata.{key} may not be set'):
        _policy(tool).bind({'metadata': spelled({key: value})}, CALLER)


@pytest.mark.parametrize('tool', WITH_METADATA)
@pytest.mark.parametrize('metadata', ['not json', '[1]', '"text"', 'null', [1], 7, '[' * 100_000])
def test_metadata_that_is_no_object_is_refused(tool: str, metadata: object) -> None:
    with pytest.raises(CallRefused, match='metadata must be a JSON object'):
        _policy(tool).bind({'metadata': metadata}, CALLER)


# --- What a memory is about --------------------------------------------------


def test_a_memory_may_be_about_tasks_and_files_of_this_project(spelled: Any) -> None:
    sent = [
        {'kind': 'task', 'id': 12, 'relation': 'fix'}, {'id': '13', 'project_id': 'dark_factory'},
        {'id': 14, 'project_id': None}, {'kind': 'file', 'path': 'a.py'}]

    assert _policy('add_memory').bind({'entities': spelled(sent)}, CALLER)['entities'] == sent


@pytest.mark.parametrize('sent', [None, []])
def test_a_memory_that_declares_nothing_says_so_as_it_did(sent: object) -> None:
    assert _policy('add_memory').bind({'entities': sent}, CALLER)['entities'] == sent
    assert 'entities' not in _policy('add_memory').bind({}, CALLER)


def test_a_memory_cannot_be_declared_to_be_about_another_project(spelled: Any) -> None:
    sent = [{'id': 12}, {'kind': 'task', 'id': 12, 'project_id': 'reify', 'note': FREE_TEXT}]

    with pytest.raises(CallRefused, match='entities.project_id must be dark_factory') as refused:
        _policy('add_memory').bind({'entities': spelled(sent)}, CALLER)

    assert FREE_TEXT not in str(refused.value)


@pytest.mark.parametrize('entities', ['not json', '{"id": 12}', {'id': 12}, 7, [12], ['reify:12'], [[{'id': 12}]]])
def test_a_declaration_that_is_no_list_of_entries_is_refused(entities: object) -> None:
    with pytest.raises(CallRefused, match='entities must be a JSON list of objects'):
        _policy('add_memory').bind({'entities': entities}, CALLER)


# --- The mapping it was given ------------------------------------------------


def test_bind_does_not_change_what_it_was_given() -> None:
    sent = {'id': 42, 'metadata': {'spawned_from': 42}, 'dependencies': [7]}
    before = copy.deepcopy(sent)

    _policy('update_task').bind(sent, CALLER)

    assert sent == before


# --- What a role gets --------------------------------------------------------


def _names(role: AgentRole) -> dict[McpServer, set[str]]:
    return {server: set(policies) for server, policies in relayed_tools(role).items()}


def test_the_implementer_gets_the_central_tools_it_sees_but_the_withheld_one() -> None:
    assert _names(IMPLEMENTER) == {
        McpServer.FUSED_MEMORY: {
            'add_memory', 'declare_defect', 'find_tasks_by_metadata', 'get_entity', 'get_statuses', 'get_task',
            'list_tickets', 'lookup_defect_ref', 'search', 'search_tasks', 'submit_task', 'update_task',
        },
        McpServer.ESCALATION: {
            'escalate_blocker', 'escalate_info', 'get_escalation', 'get_task_escalations'},
    }
    assert 'mcp__fused-memory__get_ticket' in IMPLEMENTER.visible_tools
    assert (McpServer.FUSED_MEMORY, 'get_ticket') in WITHHELD


def test_each_tool_comes_with_its_own_policy() -> None:
    for server, policies in relayed_tools(IMPLEMENTER).items():
        for tool, policy in policies.items():
            assert (policy.server, policy.tool) == (server, tool)


def test_a_role_without_central_tools_gets_none() -> None:
    assert relayed_tools(REVIEWER_COMPREHENSIVE) == {}


def test_a_server_entry_stands_for_every_tool_of_that_server() -> None:
    role = dataclasses.replace(
        REVIEWER_COMPREHENSIVE, allowed_tools=['mcp__escalation__*'], disallowed_tools=[],
        mcp_families=frozenset({'orchestrator'}))

    with pytest.raises(ToolsNotRelayed) as refused:
        relayed_tools(role)

    policed = {policy.tool for policy in TOOL_POLICIES}
    for tool in MCP_TOOL_CATALOGUE.tools[McpServer.ESCALATION]:
        assert (f'mcp__escalation__{tool}' in str(refused.value)) == (tool not in policed)


def test_a_visible_tool_nobody_wrote_a_policy_for_is_named() -> None:
    role = dataclasses.replace(
        IMPLEMENTER, ungranted_visible_tools=IMPLEMENTER.ungranted_visible_tools | {'mcp__fused-memory__get_tasks'})

    with pytest.raises(ToolsNotRelayed, match='implementer.*mcp__fused-memory__get_tasks'):
        relayed_tools(role)


def test_a_tool_the_role_sees_but_is_denied_is_not_relayed() -> None:
    # A role refuses a deny that names a tool it shows, but not one that names the whole server.
    role = dataclasses.replace(
        IMPLEMENTER, disallowed_tools=[*IMPLEMENTER.declared_disallowed_tools, 'mcp__fused-memory__*'],
        ungranted_visible_tools=IMPLEMENTER.ungranted_visible_tools | {'mcp__fused-memory__get_tasks'})

    assert _names(role) == {McpServer.ESCALATION: _names(IMPLEMENTER)[McpServer.ESCALATION]}


def test_a_role_that_is_denied_every_tool_gets_none() -> None:
    assert relayed_tools(dataclasses.replace(IMPLEMENTER, disallowed_tools=['*'])) == {}


# --- What an agent is shown of a tool ----------------------------------------


def _listed(properties: Mapping[str, object], required: list[str]) -> dict[str, Any]:
    return {
        'name': 'get_task', 'description': 'One task.', '_meta': {'kept': True},
        'inputSchema': {'type': 'object', 'title': 'args', 'properties': dict(properties), 'required': required},
    }


def test_a_tool_is_offered_with_only_the_arguments_a_worker_may_send() -> None:
    ours = {'id': {'type': 'string'}, 'project_root': {'type': 'string'}}
    listed = _listed({**ours, 'planted': {'type': 'string'}}, ['id', 'project_root'])
    before = copy.deepcopy(listed)

    assert _policy('get_task').offered(listed) == _listed(ours, ['id', 'project_root'])
    assert listed == before


def test_a_tool_that_requires_an_argument_no_worker_may_send_is_not_offered() -> None:
    assert _policy('get_task').offered(_listed({'id': {}, 'planted': {}}, ['id', 'planted'])) is None


def test_a_tool_without_arguments_is_offered_as_it_is() -> None:
    listed = {'name': 'get_task', 'inputSchema': {'type': 'object'}}

    assert _policy('get_task').offered(listed) == listed


# --- The live servers --------------------------------------------------------


async def _live_schemas(queue_dir: Path) -> dict[tuple[McpServer, str], Mapping[str, Any]]:
    """The input schema of every tool the two servers serve."""
    memory = AsyncMock()
    memory.durable_queue = None
    escalation = dark_factory_server(EscalationQueue(queue_dir), startup_sweep=False)
    return {
        **{(McpServer.FUSED_MEMORY, tool.name): tool.inputSchema
           for tool in await create_mcp_server(memory).list_tools()},
        **{(McpServer.ESCALATION, tool.name): tool.parameters for tool in await escalation.list_tools()},
    }


@pytest.mark.medium
@pytest.mark.asyncio
async def test_every_policy_fits_the_tool_as_it_is_served(tmp_path: Path) -> None:
    live = await _live_schemas(tmp_path / 'queue')

    for policy in TOOL_POLICIES:
        where = f'{policy.server}/{policy.tool}'
        schema = live.get((policy.server, policy.tool))
        assert schema is not None, f'{where} is not served'
        known = set(policy.arguments)
        assert known <= set(schema['properties']), f'{where} has no {known - set(schema["properties"])}'
        assert set(schema.get('required', ())) <= known, f'{where} requires {set(schema["required"]) - known}'
    assert set(WITHHELD) <= set(live)
