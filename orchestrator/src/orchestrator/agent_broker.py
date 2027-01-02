"""The workstation's answers to the tool calls of one remote attempt's agent.

An agent on a worker has the same central tools as on the workstation, and
reaches them only through here. At every call the broker asks the role's
policies what may be said (``agent_tool_policies.py``) and the journal whether
the attempt may still act. Only then does it ask a central server
(``agent_tool_upstream.py``). It keeps no decision from one call to the next.

A call that changes shared state is an effect. Its intent is in the journal
before the server is asked, and its outcome after. An effect runs to its end
even when nobody waits for the answer any more. After an effect whose outcome
is unknown, the journal refuses every further one.

Contract: ``plans/remote-agent-workers-prd.md`` §6.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import uuid
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from typing import Any, Final

from shared.mcp_tool_catalogue import McpServer

from orchestrator.agent_attempt_decision import RecoveryStep
from orchestrator.agent_attempt_state import (
    AttemptState,
    Effect,
    EffectBegun,
    EffectOutcome,
    EffectReported,
    LeaseRefused,
    Owner,
)
from orchestrator.agent_channel import ToolAnswer
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
from orchestrator.agent_protocol import RequestRef, ToolCall
from orchestrator.agent_tool_policies import Caller, CallRefused, Consequence, ToolPolicy, shown
from orchestrator.agent_tool_upstream import Answered, AnswerLost, CentralServer, NeverDelivered

__all__ = ['AgentToolBroker']

logger = logging.getLogger(__name__)

_CALL_ID: Final = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,99}', re.ASCII)
"""An agent can choose its call ids, and an operator may have to type one (``agent_recovery_escalations.py``)."""


class _Refused(Exception):
    """The call gets an error for an answer. The reason quotes neither its arguments nor a result."""


@dataclass(frozen=True)
class _Running:
    """An effect this process is making."""

    arguments_digest: str
    answer: asyncio.Task[ToolAnswer]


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
    _running: dict[str, _Running] = field(default_factory=dict, init=False, repr=False)
    """By call id."""

    async def answer(self, call: ToolCall) -> ToolAnswer:
        """``ToolService.answer``: what the central server says, or an error that says why it was not asked."""
        try:
            answer = await self._answer(call)
        except _Refused as refused:
            logger.warning('tool call %s to %s was refused: %s', shown(call.call_id), _target(call), refused)
            return ToolAnswer(str(refused), is_error=True)
        logger.info(
            'tool call %s to %s was answered%s', call.call_id, _target(call), ' with an error' if answer.is_error else '')
        return answer

    async def wait_for_effects(self) -> None:
        """Return once every effect that was begun here has its outcome in the journal, or never gets one."""
        while self._running:
            await asyncio.wait([effect.answer for effect in self._running.values()])

    async def _answer(self, call: ToolCall) -> ToolAnswer:
        if not _CALL_ID.fullmatch(call.call_id):
            raise _Refused('the call id is not up to 100 letters, digits, dots, dashes and underscores')
        server = next((server for server in self.relayed if server.value == call.server), None)
        if server is None:
            raise _Refused(f'{shown(call.server)} is not granted to this role on a worker')
        policies = self.relayed[server]
        if call.tool is None:
            return await self._list(server, policies)
        policy = policies.get(call.tool)
        if policy is None:
            raise _Refused(f'{_target(call)} is not granted to this role on a worker')
        try:
            arguments = policy.bind(call.arguments, self.caller)
        except CallRefused as refused:
            raise _Refused(str(refused)) from None
        if policy.consequence is Consequence.NONE:
            return await self._read(policy, arguments)
        return await self._change(call.call_id, policy, arguments)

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
        return _passed_on(answered)

    async def _change(self, call_id: str, policy: ToolPolicy, arguments: Mapping[str, Any]) -> ToolAnswer:
        """The answer of the one effect *call_id* has, which goes on if this is cancelled."""
        begun = EffectBegun(
            call_id=call_id, server=policy.server, tool=policy.tool,
            arguments_digest=_digest_of(policy, arguments),
            idempotency_key=(
                str(uuid.uuid5(self.ref.request_id, call_id)) if policy.consequence is Consequence.KEYED else None))
        running = self._running.get(call_id)
        if running is None:
            running = _Running(
                begun.arguments_digest, asyncio.create_task(self._effect(begun, policy, arguments)))
            self._running[call_id] = running
            running.answer.add_done_callback(lambda ended: self._has_ended(begun, ended))
        elif running.arguments_digest != begun.arguments_digest:
            raise _Refused(f'call {call_id} was begun with other arguments')
        return await asyncio.shield(running.answer)

    def _has_ended(self, begun: EffectBegun, ended: asyncio.Task[ToolAnswer]) -> None:
        del self._running[begun.call_id]
        failure = None if ended.cancelled() else ended.exception()
        if failure is not None and not isinstance(failure, _Refused):
            logger.error(
                'the effect of tool call %s to %s/%s failed: %s',
                begun.call_id, begun.server, begun.tool, type(failure).__name__)

    async def _effect(self, begun: EffectBegun, policy: ToolPolicy, arguments: Mapping[str, Any]) -> ToolAnswer:
        """Make the change *begun* announces, unless the journal already knows of it."""
        await self._require_live()
        try:
            applied = await self.ledger.apply(self.ref, begun, by=Owner.WORKFLOW)
        except (LeaseRefused, LedgerUnavailable) as refused:
            raise _Refused(f'nothing was changed, because the journal does not take the call: {refused}') from None
        if not applied.changed:
            return _answer_on_record(applied.record.effect(begun.call_id))
        outcome, answer = await self._forward(begun, policy, arguments)
        reported = EffectReported(
            call_id=begun.call_id, outcome=outcome, response={'result': answer.result, 'is_error': answer.is_error})
        try:
            await self.ledger.apply(self.ref, reported, by=Owner.WORKFLOW)
        except (LeaseRefused, LedgerUnavailable) as unrecorded:
            logger.error(
                'tool call %s to %s/%s is %s, which could not be recorded: %s',
                begun.call_id, begun.server, begun.tool, outcome, unrecorded)
            raise _Refused(
                f'{begun.server}/{begun.tool} was called, but its outcome ({outcome}) could not be recorded') from None
        return answer

    async def _forward(
        self, begun: EffectBegun, policy: ToolPolicy, arguments: Mapping[str, Any],
    ) -> tuple[EffectOutcome, ToolAnswer]:
        """What the server did, as far as anybody can say, and what the agent is told of it."""
        key = {} if begun.idempotency_key is None else {'client_op_id': begun.idempotency_key}
        target = f'{begun.server}/{begun.tool}'
        try:
            answered = await self.servers[policy.server].call(
                policy.tool, {**arguments, **key}, consequence=policy.consequence, within_secs=self._call_secs)
        except NeverDelivered as undelivered:
            return EffectOutcome.NOT_APPLIED, ToolAnswer(
                f'{target} could not be reached, so nothing was changed: {undelivered}', is_error=True)
        except AnswerLost as lost:
            return EffectOutcome.UNKNOWN, ToolAnswer(
                f'the answer of {target} was lost ({lost}), so whether it changed anything is unknown. '
                'This session can change nothing shared any more.', is_error=True)
        outcome = EffectOutcome.APPLIED if answered.failure is None else EffectOutcome.NOT_APPLIED
        return outcome, _passed_on(answered)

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
    return shown(f'{call.server}/{call.tool or call.method.value}')


def _passed_on(answered: Answered) -> ToolAnswer:
    return ToolAnswer(answered.result, is_error=bool(answered.result.get('isError')))


def _digest_of(policy: ToolPolicy, arguments: Mapping[str, Any]) -> str:
    """Names a call by what the server is asked, however the agent spelled it."""
    called = json.dumps([policy.server, policy.tool, arguments], sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(called.encode()).hexdigest()


def _answer_on_record(effect: Effect | None) -> ToolAnswer:
    """What the agent was, or would have been, told of an effect that is in the journal."""
    if effect is None or effect.is_open or not isinstance(effect.response, dict):
        raise _Refused('this call was made before, and what it did is unknown, so it is not made again')
    return ToolAnswer(effect.response['result'], is_error=bool(effect.response['is_error']))
