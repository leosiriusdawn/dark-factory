"""Which central tools a worker's agent may call, and what it may say in a call.

An agent on a worker speaks for one attempt of one task, but the central tools
take the project, the task and the role as plain arguments. A ``ToolPolicy``
holds each of them to the attempt's own, and knows every argument a worker may
send. Nothing here does any IO: ``agent_broker.py`` applies the policies, on
the workstation, because an agent can go around whatever its worker checks.

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import json
import posixpath
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from shared.mcp_tool_catalogue import MCP_TOOL_CATALOGUE, McpServer, id_visible_in, mcp_tool_id

from orchestrator.agents.briefing import caller_agent_id
from orchestrator.agents.roles import AgentRole

__all__ = [
    'TOOL_POLICIES', 'WITHHELD', 'ArgumentRule', 'Caller', 'CallRefused', 'Consequence', 'ToolPolicy',
    'ToolsNotRelayed', 'relayed_tools', 'shown',
]

_BARE_TASK_ID: Final = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]*', re.ASCII)
_MOST_CHARACTERS_SHOWN: Final = 100
_MOST_NAMES_SHOWN: Final = 5


def shown(name: str) -> str:
    """*name*, which an agent chose, as a log line or an answer may hold it: quoted, short and on one line."""
    return repr(name if len(name) <= _MOST_CHARACTERS_SHOWN else f'{name[:_MOST_CHARACTERS_SHOWN]}…')


def _all_shown(names: Sequence[str]) -> str:
    more = len(names) - _MOST_NAMES_SHOWN
    return ', '.join(map(shown, names[:_MOST_NAMES_SHOWN])) + (f' and {more} more' if more > 0 else '')


class CallRefused(Exception):
    """This call may not be made. The reason names arguments and the right identity, and says nothing else of the call."""


class ToolsNotRelayed(Exception):
    """A role sees central tools that nobody wrote a policy for, so no worker can run it."""


@dataclass(frozen=True, kw_only=True)
class Caller:
    """Who an attempt's agent is to the central servers."""

    project_id: str
    project_root: str
    """The canonical main checkout on the workstation."""
    task_id: str
    role: str

    @property
    def agent_id(self) -> str:
        return caller_agent_id(self.task_id, self.role)


class ArgumentRule(StrEnum):
    """What an argument may hold."""

    FREE = 'free'
    PROJECT_ID = 'project_id'
    PROJECT_ROOT = 'project_root'
    OWN_TASK = 'own_task'
    ROLE = 'role'
    AGENT_ID = 'agent_id'
    PROJECT_TASKS = 'project_tasks'
    """Any tasks of this project, by bare id: one, several in a list, or several behind commas."""
    ABOUT = 'about'
    """What a memory is declared to be about: entries, of which none names another project."""
    NEVER = 'never'


class Consequence(StrEnum):
    """What a call does to state that others share."""

    NONE = 'none'
    KEYED = 'keyed'
    """It changes something, and the server applies calls with one ``client_op_id`` once."""
    ONCE = 'once'
    """It changes something, and a repeat changes it again."""


@dataclass(frozen=True, kw_only=True)
class ToolPolicy:
    """One central tool: what it does, and every argument a worker may send it."""

    server: McpServer
    tool: str
    consequence: Consequence
    arguments: Mapping[str, ArgumentRule]
    metadata: Mapping[str, ArgumentRule]
    """What certain keys of the ``metadata`` argument may hold; any other key is free."""

    def bind(self, arguments: Mapping[str, Any], caller: Caller) -> dict[str, Any]:
        """*arguments* as they are forwarded for *caller*, or ``CallRefused`` when they claim to be somebody else's."""
        if unknown := sorted(arguments.keys() - self.arguments.keys()):
            raise CallRefused(f'{self.tool} takes no {_all_shown(unknown)} from a worker')
        bound = {name: _held_to(rule, name, arguments.get(name), caller)
                 for name, rule in self.arguments.items() if name in arguments or rule in _IDENTITIES}
        if self.metadata and bound.get('metadata') is not None:
            bound['metadata'] = self._bind_metadata(bound['metadata'], caller)
        return bound

    def offered(self, listed: Mapping[str, Any]) -> dict[str, Any] | None:
        """*listed*, this tool as its server lists it, with only the arguments a worker may send.

        None when the server requires one that no worker may send, so that no
        call could succeed.
        """
        schema = listed.get('inputSchema', {})
        if not self.arguments.keys() >= set(schema.get('required', ())):
            return None
        if 'properties' not in schema:
            return dict(listed)
        ours = {name: about for name, about in schema['properties'].items() if name in self.arguments}
        return {**listed, 'inputSchema': {**schema, 'properties': ours}}

    def _bind_metadata(self, metadata: object, caller: Caller) -> dict[str, Any]:
        """*metadata* as an object, so that the server reads the very keys that were checked here."""
        held = _as_object(metadata)
        return {key: _claim_held_to(self.metadata.get(key, ArgumentRule.FREE), f'metadata.{key}', value, caller)
                for key, value in held.items()}


def _as_object(metadata: object) -> Mapping[str, Any]:
    metadata = _decoded(metadata)
    if not isinstance(metadata, Mapping):
        raise CallRefused('metadata must be a JSON object')
    return metadata


def _decoded(value: object) -> object:
    """*value*, or what it spells when it is JSON text, which the servers decode as well; None when it is no JSON."""
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (ValueError, RecursionError):
        return None


def _claim_held_to(rule: ArgumentRule, name: str, value: object, caller: Caller) -> object:
    """Like ``_held_to``, but a claim that is not made stays unmade: only the server knows what follows from that."""
    if value is None and rule is not ArgumentRule.NEVER:
        return None
    return _held_to(rule, name, value, caller)


_IDENTITIES: Final[Mapping[ArgumentRule, str]] = MappingProxyType({
    ArgumentRule.PROJECT_ID: 'project_id', ArgumentRule.PROJECT_ROOT: 'project_root',
    ArgumentRule.OWN_TASK: 'task_id', ArgumentRule.ROLE: 'role', ArgumentRule.AGENT_ID: 'agent_id',
})
"""The field of a ``Caller`` that an argument under each of these rules has to equal."""


def _held_to(rule: ArgumentRule, name: str, value: object, caller: Caller) -> object:
    match rule:
        case ArgumentRule.FREE:
            return value
        case ArgumentRule.NEVER:
            raise CallRefused(f'{name} may not be set from a worker')
        case ArgumentRule.PROJECT_TASKS:
            return _bare_ids(name, value)
        case ArgumentRule.ABOUT:
            return _entries_of_own_project(name, value, caller)
    own = getattr(caller, _IDENTITIES[rule])
    if value is not None and _spelled_plainly(rule, value) != own:
        raise CallRefused(f'{name} must be {own}, this attempt\'s own')
    return own


def _spelled_plainly(rule: ArgumentRule, value: object) -> str | None:
    """*value* in the spelling a ``Caller`` has; None when it is no identity at all."""
    text = _as_text(value)
    if text is None:
        return None
    return posixpath.normpath(text) if rule is ArgumentRule.PROJECT_ROOT else text


def _as_text(value: object) -> str | None:
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return value.strip() if isinstance(value, str) else None


def _bare_ids(name: str, value: object) -> object:
    """*value*, in its own shape, if it names tasks by bare id only."""
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return [_bare_id(name, item) for item in value]
    text = _as_text(value)
    if text is None:
        raise _no_bare_ids(name)
    return ','.join(_bare_id(name, part) for part in text.split(',') if part.strip())


def _bare_id(name: str, value: object) -> str:
    text = _as_text(value)
    if text is None or not _BARE_TASK_ID.fullmatch(text):
        raise _no_bare_ids(name)
    return text


def _no_bare_ids(name: str) -> CallRefused:
    return CallRefused(f'{name} takes bare task ids of this project only')


def _entries_of_own_project(name: str, value: object, caller: Caller) -> object:
    """*value*, the entries of a declaration, if they name no other project than the caller's."""
    if value is None:
        return None
    entries = _decoded(value)
    if not isinstance(entries, list) or not all(isinstance(entry, Mapping) for entry in entries):
        raise CallRefused(f'{name} must be a JSON list of objects')
    return [
        {key: _claim_held_to(ArgumentRule.PROJECT_ID, f'{name}.{key}', said, caller) if key == 'project_id' else said
         for key, said in entry.items()}
        for entry in entries]


# --- The policies ------------------------------------------------------------

_TASK_METADATA: Final = MappingProxyType({
    'spawned_from': ArgumentRule.OWN_TASK, 'filed_from_project': ArgumentRule.PROJECT_ID,
    'external_deps': ArgumentRule.NEVER,
    'task_kind': ArgumentRule.NEVER, 'before_done': ArgumentRule.NEVER, 'always_escalates': ArgumentRule.NEVER,
})
"""The keys of a task's metadata that name where it came from or tasks of other projects, or that
have the workstation run a script or ask a person where an agent would work on the task.

The other keys that shape a run (``delivered_checks``, whose checks can be scripts too,
``model_overrides``, ``milestone`` and ``execution_class``) are left free on purpose, because an
agent files follow-up work with them.
"""


def _policy(
    server: McpServer, tool: str, consequence: Consequence, free: str, *,
    metadata: Mapping[str, ArgumentRule] = MappingProxyType({}), **bound: ArgumentRule,
) -> ToolPolicy:
    """The policy of *tool*, whose arguments are the names in *free* and those that *bound* holds to a rule."""
    arguments = {**bound, **dict.fromkeys(free.split(), ArgumentRule.FREE)}
    return ToolPolicy(
        server=server, tool=tool, consequence=consequence, arguments=MappingProxyType(arguments), metadata=metadata)


_FM, _ESC = McpServer.FUSED_MEMORY, McpServer.ESCALATION
_READ, _KEYED, _ONCE = Consequence.NONE, Consequence.KEYED, Consequence.ONCE
_PROJECT_ID, _ROOT, _OWN = ArgumentRule.PROJECT_ID, ArgumentRule.PROJECT_ROOT, ArgumentRule.OWN_TASK
_ROLE, _AGENT, _TASKS = ArgumentRule.ROLE, ArgumentRule.AGENT_ID, ArgumentRule.PROJECT_TASKS

# One row per tool, whatever roles see it. ``search``'s ``agent_id`` and ``session_id`` and
# ``get_task_escalations``' ``agent_role`` are filters, and say nothing about the caller. ``tag`` is
# missing where the task has to be the caller's own: under another tag its id is another task's.
TOOL_POLICIES: Final[tuple[ToolPolicy, ...]] = (
    _policy(_FM, 'search', _READ, 'query categories stores limit agent_id session_id include_planned',
            project_id=_PROJECT_ID, caller_agent_id=_AGENT, caller_task_id=_OWN),
    _policy(_FM, 'get_entity', _READ, 'name edge_limit', project_id=_PROJECT_ID, agent_id=_AGENT),
    _policy(_FM, 'get_task', _READ, 'tag', project_root=_ROOT, id=_TASKS),
    _policy(_FM, 'get_statuses', _READ, 'tag page_size offset auto_paginate', project_root=_ROOT, ids=_TASKS),
    _policy(_FM, 'find_tasks_by_metadata', _READ,
            'key value statuses limit offset tag include_value include_rows', project_root=_ROOT),
    _policy(_FM, 'search_tasks', _READ, 'query limit score_threshold',
            project_root=_ROOT, similar_to=_TASKS, caller_agent_id=_AGENT, caller_task_id=_OWN),
    _policy(_FM, 'list_tickets', _READ, 'status since limit', project_root=_ROOT),
    _policy(_FM, 'lookup_defect_ref', _READ, 'ref tag', project_root=_ROOT),
    _policy(_ESC, 'get_escalation', _READ, 'escalation_id', project_root=_ROOT),
    _policy(_ESC, 'get_task_escalations', _READ, 'status level agent_role compact',
            project_root=_ROOT, task_id=_TASKS),

    _policy(_FM, 'add_memory', _ONCE, 'content category metadata dual_write',
            project_id=_PROJECT_ID, agent_id=_AGENT, entities=ArgumentRule.ABOUT),
    _policy(_FM, 'declare_defect', _ONCE, 'event', project_root=_ROOT, task_id=_OWN, agent_id=_AGENT),
    _policy(_FM, 'submit_task', _ONCE, 'prompt title description details priority metadata tag',
            project_root=_ROOT, dependencies=_TASKS, agent_id=_AGENT, metadata=_TASK_METADATA),
    _policy(_ESC, 'escalate_info', _ONCE,
            'category summary severity detail suggested_action workflow_state evidence terminal_state_is_the_bug '
            'note_to_file hypothesis failure_signature',
            project_root=_ROOT, task_id=_OWN, agent_role=_ROLE),
    _policy(_ESC, 'escalate_blocker', _ONCE,
            'category summary severity detail suggested_action workflow_state evidence terminal_state_is_the_bug '
            'level hypothesis failure_signature',
            project_root=_ROOT, task_id=_OWN, agent_role=_ROLE),

    _policy(_FM, 'update_task', _KEYED,
            'prompt metadata append metadata_mode text_mode title description details priority expected_text_fp',
            project_root=_ROOT, id=_OWN, dependencies=_TASKS, agent_id=_AGENT, metadata=_TASK_METADATA),
)

WITHHELD: Final[Mapping[tuple[McpServer, str], str]] = MappingProxyType({
    (_FM, 'get_ticket'):
        'it takes a ticket of any project and names the project only in its reply; '
        'list_tickets shows the tickets of this one',
})
"""The tools a role may see on the workstation that no worker gets, each with the reason."""

_BY_TOOL_ID: Final = MappingProxyType({
    mcp_tool_id(policy.server, policy.tool): policy for policy in TOOL_POLICIES})
_WITHHELD_IDS: Final = frozenset(mcp_tool_id(server, tool) for server, tool in WITHHELD)


def relayed_tools(role: AgentRole) -> Mapping[McpServer, Mapping[str, ToolPolicy]]:
    """The central tools a worker relays for *role*, by server and name.

    They are what the role sees on the workstation and is not denied, without
    the withheld ones. Raises ``ToolsNotRelayed`` for one that has no policy.
    """
    if role.denies_every_tool:
        return {}
    wanted = [
        tool_id for tool_id in MCP_TOOL_CATALOGUE.tool_ids
        if id_visible_in(tool_id, role.visible_tools) and not id_visible_in(tool_id, role.disallowed_tools)
        and tool_id not in _WITHHELD_IDS]
    if unknown := [tool_id for tool_id in wanted if tool_id not in _BY_TOOL_ID]:
        raise ToolsNotRelayed(f'role {role.name} sees {", ".join(unknown)}, which no policy lets a worker call')
    relayed: dict[McpServer, dict[str, ToolPolicy]] = {}
    for policy in map(_BY_TOOL_ID.__getitem__, wanted):
        relayed.setdefault(policy.server, {})[policy.tool] = policy
    return relayed
