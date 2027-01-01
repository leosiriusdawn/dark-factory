"""What is known here of the agent hosts and of the attempts on them, without asking any host.

``agent_host_status`` joins the roster with the journal into frozen values.
Whether a host may take an attempt is ``agent_pool.py::refusal_on``'s answer,
and whether an attempt holds its task is the record's own. Only ``to_dict``
and ``render`` turn them into text, and neither shows a worker path, a host
key or what a tool call answered.

Contract: ``plans/remote-agent-workers-prd.md`` §7.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime

from orchestrator.agent_attempt_state import (
    AttemptRecord,
    AttemptState,
    FenceReason,
    HoldReason,
    Owner,
    RemoteCopy,
)
from orchestrator.agent_host_health import HostHealth
from orchestrator.agent_hosts import AgentHosts, AgentHostsError, AgentHostTarget
from orchestrator.agent_ledger import LedgerSnapshot, UnreadableAttempt
from orchestrator.agent_pool import NotPlaced, refusal_on, slots_taken
from orchestrator.agent_qualification import IsQualified
from orchestrator.agent_worker_profiles import profile_of_role, supported_roles

__all__ = ['AgentHostStatus', 'AttemptStatus', 'HostStatus', 'TrialStatus', 'agent_host_status']


@dataclass(frozen=True, kw_only=True)
class TrialStatus:
    """What the last trial of one worker profile on a host left."""

    profile: str
    qualified_at: datetime
    request_id: str
    cost_usd: float
    holds: bool
    """False once something it proved has changed."""


@dataclass(frozen=True, kw_only=True)
class HostStatus:
    name: str
    enabled: bool
    draining: bool
    """It gets nothing more, and an attempt there has not ended."""
    revoked: bool
    refusals: Mapping[str, NotPlaced | None]
    """For each role a worker runs, why the host gets no attempt of it now, or None when it may."""
    slots_held: int
    slots: int | None
    """None when the roster no longer grants it."""
    benched_at: datetime | None
    last_failure: str | None
    observed_at: datetime | None
    trials: tuple[TrialStatus, ...]


@dataclass(frozen=True, kw_only=True)
class AttemptStatus:
    """One attempt; only its names and ``error`` are known when its record cannot be read."""

    task_id: str
    request_id: str
    generation: int
    fenced: bool
    role: str | None = None
    host: str | None = None
    session_id: str | None = None
    state: AttemptState | None = None
    owner: Owner | None = None
    deadline: datetime | None = None
    overdue: bool = False
    fence_reason: FenceReason | None = None
    hold_reason: HoldReason | None = None
    next_action: str | None = None
    escalation_id: str | None = None
    last_answer: str | None = None
    open_calls: tuple[str, ...] = ()
    may_hold_only_copy: bool = True
    error: str | None = None


@dataclass(frozen=True, kw_only=True)
class AgentHostStatus:
    project_id: str
    taken_at: datetime
    roster_refusal: str | None
    hosts: tuple[HostStatus, ...]
    attempts: tuple[AttemptStatus, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            'project': self.project_id, 'taken_at': self.taken_at.isoformat(), 'roster_refusal': self.roster_refusal,
            'hosts': [_host_document(host) for host in self.hosts],
            'attempts': [_attempt_document(attempt) for attempt in self.attempts],
        }

    def render(self) -> str:
        lines = [f'agent hosts of {self.project_id} at {self.taken_at:%Y-%m-%d %H:%M:%S %Z}']
        if not self.hosts:
            lines.append('  no agent hosts')
        for host in self.hosts:
            lines += _host_lines(host)
        lines.append('attempts that are not done with')
        if not self.attempts:
            lines.append('  none')
        for attempt in self.attempts:
            lines += _attempt_lines(attempt)
        return '\n'.join(lines)


def agent_host_status(
    hosts: AgentHosts, snapshot: LedgerSnapshot, *, project_id: str, is_qualified: IsQualified,
    roster_refusal: str | None,
) -> AgentHostStatus:
    """*project_id*'s hosts and attempts by the roster *hosts* and the journal at *snapshot*."""
    attempts = [record for record in snapshot.attempts if record.identity.project_id == project_id]
    health = {known.host: known for known in snapshot.hosts}
    targets = {target.name: target for target in _targets(hosts, project_id)}
    names = sorted(targets.keys() | {record.host.name for record in attempts})
    unreadable = (lost for lost in snapshot.unreadable if lost.project_id == project_id)
    return AgentHostStatus(
        project_id=project_id, taken_at=snapshot.taken_at, roster_refusal=roster_refusal,
        hosts=tuple(
            _host_status(
                name, targets.get(name), [record for record in attempts if record.host.name == name],
                health.get(name, HostHealth(host=name)), snapshot, is_qualified)
            for name in names),
        attempts=(
            *(_attempt_status(record, snapshot.taken_at) for record in attempts),
            *(_unreadable_status(lost) for lost in unreadable)),
    )


def _targets(hosts: AgentHosts, project_id: str) -> Iterator[AgentHostTarget]:
    for name in hosts.hosts:
        try:
            yield hosts.target(name, project_id)
        except AgentHostsError:
            continue


def _host_status(
    name: str, target: AgentHostTarget | None, attempts: list[AttemptRecord], health: HostHealth,
    snapshot: LedgerSnapshot, is_qualified: IsQualified,
) -> HostStatus:
    enabled = target is not None and target.grant.enabled
    return HostStatus(
        name=name, enabled=enabled, draining=not enabled and any(record.is_active for record in attempts),
        revoked=target is not None and bool(target.grant.missing_trust),
        refusals={} if target is None else {
            role: refusal_on(target, snapshot, role, is_qualified) for role in supported_roles()},
        slots_held=sum(record.holds_slot for record in attempts) if target is None else slots_taken(target, snapshot),
        slots=None if target is None else target.grant.slots,
        benched_at=health.benched_at, last_failure=health.last_failure, observed_at=health.observed_at,
        trials=() if target is None else tuple(_trials(target, snapshot, is_qualified)))


def _trials(target: AgentHostTarget, snapshot: LedgerSnapshot, is_qualified: IsQualified) -> Iterator[TrialStatus]:
    machine = (target.project_id, target.host.machine_id, target.host.principal)
    for receipt in snapshot.trials:
        if (receipt.project_id, receipt.machine_id, receipt.principal) == machine:
            yield TrialStatus(
                profile=receipt.profile, qualified_at=receipt.qualified_at, request_id=str(receipt.request_id),
                cost_usd=receipt.cost_usd, holds=any(
                    (profile := profile_of_role(role)) is not None and profile.name == receipt.profile
                    and is_qualified(target, role) for role in supported_roles()))


def _attempt_status(record: AttemptRecord, now: datetime) -> AttemptStatus:
    hold, answer = record.hold, record.last_answer
    return AttemptStatus(
        task_id=record.identity.task_id, request_id=str(record.ref.request_id), generation=record.ref.generation,
        fenced=record.is_active, role=record.identity.role, host=record.host.name, session_id=record.session_id,
        state=record.state, owner=record.owner, deadline=record.deadline, overdue=record.is_overdue(now),
        fence_reason=None if record.fence is None else record.fence.event.reason,
        hold_reason=None if hold is None else hold.cause.reason,
        next_action=None if hold is None else hold.cause.next_action,
        escalation_id=None if hold is None else hold.escalation_id,
        last_answer=None if answer is None else f'{answer.event.process} at {answer.at.isoformat()}',
        open_calls=tuple(
            f'{effect.call.call_id} ({effect.call.server} {effect.call.tool})' for effect in record.open_effects),
        may_hold_only_copy=record.remote_copy is RemoteCopy.UNSTORED)


def _unreadable_status(lost: UnreadableAttempt) -> AttemptStatus:
    return AttemptStatus(
        task_id=lost.task_id, request_id=lost.request_id, generation=lost.generation, fenced=True, error=lost.detail)


# --- Text --------------------------------------------------------------------


def _when(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()


def _host_document(host: HostStatus) -> dict[str, object]:
    return {
        'name': host.name, 'enabled': host.enabled, 'draining': host.draining, 'revoked': host.revoked,
        'roles': {
            role: None if refusal is None else {'reason': refusal.reason.value, 'detail': refusal.detail}
            for role, refusal in host.refusals.items()},
        'slots_held': host.slots_held, 'slots': host.slots, 'benched_at': _when(host.benched_at),
        'last_failure': host.last_failure, 'observed_at': _when(host.observed_at),
        'trials': [{
            'profile': trial.profile, 'qualified_at': _when(trial.qualified_at), 'request_id': trial.request_id,
            'cost_usd': trial.cost_usd, 'holds': trial.holds,
        } for trial in host.trials],
    }


def _attempt_document(attempt: AttemptStatus) -> dict[str, object]:
    return {
        'task_id': attempt.task_id, 'role': attempt.role, 'request_id': attempt.request_id,
        'generation': attempt.generation, 'host': attempt.host, 'session_id': attempt.session_id,
        'state': attempt.state and attempt.state.value, 'owner': attempt.owner and attempt.owner.value,
        'deadline': _when(attempt.deadline), 'overdue': attempt.overdue, 'fenced': attempt.fenced,
        'fence_reason': attempt.fence_reason and attempt.fence_reason.value,
        'hold_reason': attempt.hold_reason and attempt.hold_reason.value, 'next_action': attempt.next_action,
        'escalation_id': attempt.escalation_id, 'last_answer': attempt.last_answer,
        'open_calls': list(attempt.open_calls), 'may_hold_only_copy': attempt.may_hold_only_copy,
        'error': attempt.error,
    }


def _host_lines(host: HostStatus) -> Iterator[str]:
    standing = ' '.join(word for word, holds in (
        ('enabled' if host.enabled else 'disabled', True), ('draining', host.draining), ('revoked', host.revoked),
        ('benched', host.benched_at is not None)) if holds)
    slots = 'no longer granted' if host.slots is None else f'{host.slots_held} of {host.slots} slots held'
    yield f'  {host.name}: {standing}; {slots}; last observed {_when(host.observed_at) or "never"}'
    if host.benched_at is not None:
        yield f'    benched since {_when(host.benched_at)}: {host.last_failure}'
    for role, refusal in host.refusals.items():
        yield f'    {role}: ' + ('eligible' if refusal is None else f'{refusal.reason} ({refusal.detail})')
    for trial in host.trials:
        lapsed = '' if trial.holds else '; it no longer holds, so the host needs another'
        yield (
            f'    trial of {trial.profile}: {_when(trial.qualified_at)}, request {trial.request_id}, '
            f'{trial.cost_usd:.2f} USD{lapsed}')


def _attempt_lines(attempt: AttemptStatus) -> Iterator[str]:
    fence = 'task is fenced' if attempt.fenced else 'task is free'
    yield f'  task {attempt.task_id}: request {attempt.request_id} generation {attempt.generation}; {fence}'
    if attempt.error is not None:
        yield f'    its record cannot be read: {attempt.error}'
        return
    overdue = ', overdue' if attempt.overdue else ''
    yield (
        f'    {attempt.role} on {attempt.host}, session {attempt.session_id}: {attempt.state}, '
        f'owned by {"its workflow" if attempt.owner is Owner.WORKFLOW else attempt.owner}, '
        f'deadline {_when(attempt.deadline) or "none"}{overdue}')
    facts = {
        'fenced as': attempt.fence_reason, 'held as': attempt.hold_reason, 'next action': attempt.next_action,
        'escalation': attempt.escalation_id, 'last answer': attempt.last_answer,
        'open calls': ', '.join(attempt.open_calls) or None,
        'only copy': f'{attempt.host} may hold it' if attempt.may_hold_only_copy else None,
    }
    yield from (f'    {name}: {fact}' for name, fact in facts.items() if fact is not None)
