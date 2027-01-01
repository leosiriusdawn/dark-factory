"""Carry one operator request about a remote attempt to whoever owns the project now.

The project lock says who that is, so it is tried rather than asked about.
While it is free, this process holds it for the whole request and recovers or
abandons the attempt itself. While it is taken, the orchestrator that has it
is asked through the loopback MCP server it runs, and nothing is changed here.

Contract: ``plans/remote-agent-workers-prd.md`` §7.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
from typing import Final, TypeAlias

from escalation.queue import EscalationQueue
from shared.mcp_session import McpCallError, SyncMcpSession
from shared.project_layout import agent_attempts_db, escalation_queue_dir

from orchestrator.agent_attempt_state import LeasePolicy, LeaseRefused
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery import AbandonOrder, AgentRecovery, RecoveryReport
from orchestrator.agent_recovery_escalations import AttemptEscalations
from orchestrator.agent_recovery_requests import abandon_arguments
from orchestrator.agent_transport import AgentTransport
from orchestrator.config import EscalationConfig, OrchestratorConfig
from orchestrator.mcp_lifecycle import escalation_mcp_url
from orchestrator.project_lock import ProjectLocked, hold_project_lock

__all__ = ['AbandonRequest', 'RecoverRequest', 'RequestRefused', 'carry_out']

_ANSWER_TIMEOUT_SECS: Final = LeasePolicy().delivery_secs + 60.0
"""Longer than a request can take there, which may fetch and store a whole result."""


@dataclass(frozen=True)
class RecoverRequest:
    ref: RequestRef
    operator: str
    reason: str


@dataclass(frozen=True)
class AbandonRequest:
    ref: RequestRef
    order: AbandonOrder


RecoveryRequest: TypeAlias = RecoverRequest | AbandonRequest


class RequestRefused(Exception):
    """The request was not carried out, and the message says why."""


def carry_out(request: RecoveryRequest, config: OrchestratorConfig) -> RecoveryReport:
    """Where the attempt stands once its project's owner has carried out *request*; raises ``RequestRefused``."""
    try:
        with hold_project_lock(config.project_root):
            return asyncio.run(_act(request, config.project_root))
    except ProjectLocked as locked:
        return _ask(request, config.escalation, locked)


async def _act(request: RecoveryRequest, project_root: Path) -> RecoveryReport:
    recovery = _recovery_of_a_stopped_project(project_root)
    try:
        match request:
            case RecoverRequest(ref=ref, operator=operator, reason=reason):
                return await recovery.recover(ref, operator=operator, reason=reason)
            case AbandonRequest(ref=ref, order=order):
                return await recovery.abandon(ref, order)
    except (LeaseRefused, LedgerUnavailable) as refused:
        raise RequestRefused(str(refused)) from refused


def _recovery_of_a_stopped_project(project_root: Path) -> AgentRecovery:
    """Recovery without a live workflow, a roster, a task store or a way to launch anything.

    A blocked task is left blocked: the next start puts one without an open
    escalation back to pending.
    """
    ledger, queue = AgentLedger(agent_attempts_db(project_root)), EscalationQueue(escalation_queue_dir(project_root))

    async def no_task_store(task_id: str) -> None:
        return None

    return AgentRecovery(
        ledger=ledger,
        transport=AgentTransport.for_project(project_root, ledger=ledger, deployed_sha=None, code_checkout=None),
        live_claimants=tuple, revoked_hosts=tuple,
        escalations=AttemptEscalations(
            queue=lambda: queue, task_status=no_task_store, block_task=no_task_store, filing_claimant=lambda: None))


def _ask(request: RecoveryRequest, escalation: EscalationConfig, locked: ProjectLocked) -> RecoveryReport:
    url = escalation_mcp_url(escalation)
    identity = {'request_id': str(request.ref.request_id), 'generation': request.ref.generation}
    match request:
        case RecoverRequest(operator=operator, reason=reason):
            tool, arguments = 'recover_agent_attempt', {'operator': operator, 'reason': reason}
        case AbandonRequest(order=order):
            tool, arguments = 'abandon_agent_attempt', abandon_arguments(order)
    server = url.removesuffix('/mcp')  # The session adds the path itself.
    try:
        with SyncMcpSession(server, client_name='orchestrator-agent-host', timeout=_ANSWER_TIMEOUT_SECS) as session:
            answer = session.call_tool(tool, {**identity, **arguments})
    except McpCallError as unanswered:
        raise RequestRefused(
            f'the project is owned by another process ({locked}), and its MCP server at {url} '
            f'did not carry the request out: {unanswered}') from unanswered
    if 'error' in answer:
        raise RequestRefused(f'{answer.get("code")}: {answer["error"]}')
    try:
        return RecoveryReport(**answer)
    except TypeError as unknown:
        raise RequestRefused(f'{url} answered {tool} with something else than a report: {unknown}') from unknown
