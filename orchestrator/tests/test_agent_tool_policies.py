"""What a worker's agent may ask of the central tools (``plans/remote-agent-workers-prd.md`` §6)."""

from __future__ import annotations

import copy
import json
from typing import Any, Final

import pytest

from orchestrator.agent_tool_policies import TOOL_POLICIES, ArgumentRule, Caller, CallRefused, ToolPolicy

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
@pytest.mark.parametrize('metadata', ['not json', '[1]', '"text"', 'null', [1], 7, '[' * 100_000])
def test_metadata_that_is_no_object_is_refused(tool: str, metadata: object) -> None:
    with pytest.raises(CallRefused, match='metadata must be a JSON object'):
        _policy(tool).bind({'metadata': metadata}, CALLER)


# --- The mapping it was given ------------------------------------------------


def test_bind_does_not_change_what_it_was_given() -> None:
    sent = {'id': 42, 'metadata': {'spawned_from': 42}, 'dependencies': [7]}
    before = copy.deepcopy(sent)

    _policy('update_task').bind(sent, CALLER)

    assert sent == before
