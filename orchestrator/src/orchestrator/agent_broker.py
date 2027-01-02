"""The workstation's answers to the tool calls of one remote attempt's agent.

An agent on a worker has the same central tools as on the workstation, and
reaches them only through here. At every call the broker asks the role's
policies what may be said (``agent_tool_policies.py``) and the journal whether
the attempt may still act. Only then does it ask a central server
(``agent_tool_upstream.py``). It keeps no decision from one call to the next.

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from typing import Any

from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_attempt_decision import RecoveryStep
from orchestrator.agent_attempt_state import AttemptState, LeaseRefused
from orchestrator.agent_channel import ToolAnswer
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
from orchestrator.agent_protocol import RequestRef, ToolCall
from orchestrator.agent_tool_policies import Caller, CallRefused, Consequence, ToolPolicy
from orchestrator.agent_tool_upstream import AnswerLost, CentralServer, NeverDelivered

__all__ = ['AgentToolBroker']

logger = logging.getLogger(__name__)


class _Refused(Exception):
    """The call gets an error for an answer. The reason quotes neither its arguments nor a result."""


@dataclass(frozen=True, kw_only=True)
class AgentToolBroker:
    """The ``ToolService`` of the attempt *ref*."""

    ledger: AgentLedger
    ref: RequestRef
    caller: Caller
    relayed: Mapping[McpServer, Mapping[str, ToolPolicy]]
    """The tools its role is granted (``agent_tool_policies.py::relayed_tools``)."""
    servers: Mapping[McpServer, CentralServer]
    """Where each server of ``relayed`` is reached."""
    revoked_hosts: Callable[[], Collection[str]]
    """The hosts the operator no longer trusts now."""

    async def answer(self, call: ToolCall) -> ToolAnswer:
        """``ToolService.answer``: what the central server says, or an error that says why it was not asked."""
        try:
            answer = await self._answer(call)
        except _Refused as refused:
            logger.warning('tool call %s to %s was refused: %s', call.call_id, _target(call), refused)
            return ToolAnswer(str(refused), is_error=True)
        logger.info(
            'tool call %s to %s was answered%s', call.call_id, _target(call), ' with an error' if answer.is_error else '')
        return answer

    async def _answer(self, call: ToolCall) -> ToolAnswer:
        server = next((server for server in self.relayed if server.value == call.server), None)
        if server is None:
            raise _Refused(f'{call.server} is not granted to this role on a worker')
        policies = self.relayed[server]
        if call.tool is None:
            return await self._list(server, policies)
        policy = policies.get(call.tool)
        if policy is None:
            raise _Refused(f'{call.server}/{call.tool} is not granted to this role on a worker')
        try:
            arguments = policy.bind(call.arguments, self.caller)
        except CallRefused as refused:
            raise _Refused(str(refused)) from None
        if policy.consequence is not Consequence.NONE:
            raise _Refused(f'{policy.tool} changes shared state, which a worker cannot do yet')
        return await self._read(policy, arguments)

    async def _list(self, server: McpServer, policies: Mapping[str, ToolPolicy]) -> ToolAnswer:
        """The granted tools of *server* as it serves them now, each without what no worker may send."""
        await self._require_live()
        try:
            listed = await self.servers[server].list_tools(within_secs=self._call_secs)
        except (NeverDelivered, AnswerLost) as silent:
            raise _Refused(f'{server} did not list its tools: {silent}') from None
        granted = [(tool['name'], policies[tool['name']].offered(tool)) for tool in listed if tool['name'] in policies]
        if unusable := [name for name, offered in granted if offered is None]:
            logger.warning(
                'attempt %s is not shown %s of %s: they require arguments no worker may send',
                self.ref.request_id, ', '.join(unusable), server)
        return ToolAnswer({'tools': [offered for _, offered in granted if offered is not None]}, is_error=False)

    async def _read(self, policy: ToolPolicy, arguments: Mapping[str, Any]) -> ToolAnswer:
        await self._require_live()
        try:
            answered = await self.servers[policy.server].call(
                policy.tool, arguments, consequence=policy.consequence, within_secs=self._call_secs)
        except (NeverDelivered, AnswerLost) as silent:
            raise _Refused(f'{policy.server}/{policy.tool} gave no answer: {silent}') from None
        return ToolAnswer(answered.result, is_error=bool(answered.result.get('isError')))

    @property
    def _call_secs(self) -> float:
        return self.ledger.policy.tool_call_secs

    async def _require_live(self) -> None:
        """Refuse unless the agent runs, and its workflow is alive, in time and on a host that is still trusted."""
        try:
            record = await self.ledger.attempt(self.ref)
        except (LeaseRefused, LedgerUnavailable) as unknown:
            raise _Refused(f'nothing says that this attempt may still act: {unknown}') from None
        if record.state is not AttemptState.RUNNING:
            raise _Refused(f'this attempt may not act any more: it is {record.state}')
        decision = self.ledger.judge(
            record, live_claimants=(record.identity.claimant,), revoked_hosts=self.revoked_hosts())
        if decision.step is not RecoveryStep.WAIT:
            raise _Refused(f'this attempt may not act any more: {decision.detail}')


def _target(call: ToolCall) -> str:
    return f'{call.server}/{call.tool or call.method.value}'
