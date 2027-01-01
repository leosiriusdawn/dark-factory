"""Which agent hosts this project may use now, and whether one of them may take an attempt.

``AgentPool`` keeps the operator's roster in force and answers with a host, a
lease on it, or the ``NotPlaced`` that says why there is none.

Contract: ``plans/remote-agent-workers-prd.md`` §2 and §4.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Final, TypeAlias

from orchestrator.agent_attempt_state import AttemptRecord, LeaseRefused, Refusal
from orchestrator.agent_execution import AgentAttemptSpec
from orchestrator.agent_host_ssh import host_binding
from orchestrator.agent_hosts import AgentHosts, AgentHostsError, AgentHostTarget
from orchestrator.agent_ledger import AgentLedger, LedgerSnapshot, LedgerUnavailable
from orchestrator.agent_worker_profiles import profile_of_role

__all__ = ['AgentPool', 'IsQualified', 'NotPlaced', 'NotPlacedReason', 'nothing_is_qualified', 'refusal_on']


class NotPlacedReason(StrEnum):
    """Why an attempt gets no host; the later members are nearer to getting one."""

    RECOVERY_HELD = 'recovery_held'
    """An earlier attempt may still act on the task."""
    DIRTY = 'dirty'
    """The checkout holds work that no commit carries to another machine."""
    DISABLED = 'disabled'
    UNSUPPORTED = 'unsupported'
    UNQUALIFIED = 'unqualified'
    """No trial has shown that the host runs this role as well as this machine does."""
    UNHEALTHY = 'unhealthy'
    BUSY = 'busy'


_NEARNESS: Final = tuple(NotPlacedReason)


@dataclass(frozen=True)
class NotPlaced:
    reason: NotPlacedReason
    detail: str

    @property
    def may_run_here(self) -> bool:
        """Whether the caller may run the attempt on this machine instead."""
        return self.reason is not NotPlacedReason.RECOVERY_HELD


IsQualified: TypeAlias = Callable[[AgentHostTarget, str], bool]
"""Whether a trial has qualified a host for a role."""


def nothing_is_qualified(target: AgentHostTarget, role: str) -> bool:
    return False


_NOTHING_READ: Final = AgentHosts(source=Path('the roster, which was not read yet'), hosts={})

_LEASE_REFUSALS: Final[Mapping[Refusal, NotPlacedReason]] = MappingProxyType({
    Refusal.OWNED: NotPlacedReason.RECOVERY_HELD,
    Refusal.STALE_GENERATION: NotPlacedReason.RECOVERY_HELD,
    Refusal.HOST_FULL: NotPlacedReason.BUSY,
    Refusal.HOST_BENCHED: NotPlacedReason.UNHEALTHY,
})
"""What can change between the placement and the lease. Every other refusal is its caller's mistake."""


def slots_taken(target: AgentHostTarget, snapshot: LedgerSnapshot) -> int:
    return sum(
        record.holds_slot and (record.identity.project_id, record.host.name) == (target.project_id, target.name)
        for record in snapshot.attempts)


def refusal_on(
    target: AgentHostTarget, snapshot: LedgerSnapshot, role: str, is_qualified: IsQualified,
) -> NotPlaced | None:
    """Why *target* may take no attempt of *role* now, or None when it may."""
    name, grant = target.name, target.grant
    if not grant.enabled:
        return NotPlaced(NotPlacedReason.DISABLED, f'{name}: the grant to {target.project_id} is not enabled')
    if (unsupported := _unsupported(role)) is not None:
        return unsupported
    if role not in grant.roles:
        return NotPlaced(NotPlacedReason.UNSUPPORTED, f'{name}: its grant lists {sorted(grant.roles)}, not {role}')
    if not is_qualified(target, role):
        return NotPlaced(NotPlacedReason.UNQUALIFIED, f'{name}: no trial has qualified it for {role}')
    for health in snapshot.hosts:
        if health.host == name and health.is_benched:
            return NotPlaced(
                NotPlacedReason.UNHEALTHY, f'{name}: benched since {health.benched_at}: {health.last_failure}')
    if (taken := slots_taken(target, snapshot)) >= grant.slots:
        return NotPlaced(NotPlacedReason.BUSY, f'{name}: {taken} of {grant.slots} slots are taken')
    return None


def _unsupported(role: str) -> NotPlaced | None:
    if profile_of_role(role) is None:
        return NotPlaced(NotPlacedReason.UNSUPPORTED, f'no worker runs role {role}')
    return None


class AgentPool:
    """This project's agent hosts, and the leases on them."""

    def __init__(
        self, ledger: AgentLedger, *, project_id: str, is_qualified: IsQualified = nothing_is_qualified,
        hosts: AgentHosts | None = None,
    ) -> None:
        self._ledger = ledger
        self._project_id = project_id
        self._is_qualified = is_qualified
        self.hosts = hosts or _NOTHING_READ
        """The roster in force."""

    async def place(self, *, role: str, task_id: str, dirty: bool) -> AgentHostTarget | NotPlaced:
        """The host an attempt of *task_id* may be leased on now; *dirty* says its checkout has uncommitted work."""
        try:
            snapshot = await self._ledger.snapshot()
        except LedgerUnavailable as unavailable:
            return NotPlaced(NotPlacedReason.RECOVERY_HELD, str(unavailable))
        if (held := _attempt_on(task_id, snapshot)) is not None:
            return NotPlaced(NotPlacedReason.RECOVERY_HELD, held)
        if dirty:
            return NotPlaced(NotPlacedReason.DIRTY, f'the checkout of task {task_id} has uncommitted changes')
        if (unsupported := _unsupported(role)) is not None:
            return unsupported
        return self._best_host(snapshot, role)

    async def lease(self, spec: AgentAttemptSpec, target: AgentHostTarget) -> AttemptRecord | NotPlaced:
        """Reserve *target*, which ``place`` chose, for *spec*; refused when something changed since."""
        granted = self._granted(target)
        if isinstance(granted, NotPlaced):
            return granted
        try:
            return await self._ledger.acquire(spec, host_binding(granted), slots=granted.grant.slots)
        except LedgerUnavailable as unavailable:
            return NotPlaced(NotPlacedReason.RECOVERY_HELD, str(unavailable))
        except LeaseRefused as refused:
            if refused.code not in _LEASE_REFUSALS:
                raise
            return NotPlaced(_LEASE_REFUSALS[refused.code], refused.detail)

    def _best_host(self, snapshot: LedgerSnapshot, role: str) -> AgentHostTarget | NotPlaced:
        refusals = [self._disabled(f'{self.hosts.source} names no agent host')]
        eligible: list[AgentHostTarget] = []
        for name in self.hosts.hosts:
            try:
                target = self.hosts.target(name, self._project_id)
            except AgentHostsError as ungranted:
                refusals.append(self._disabled(str(ungranted)))
                continue
            refusal = refusal_on(target, snapshot, role, self._is_qualified)
            if refusal is None:
                eligible.append(target)
            else:
                refusals.append(refusal)
        if eligible:
            return min(eligible, key=lambda target: (slots_taken(target, snapshot) / target.grant.slots, target.name))
        # The last of equals, so that a host's own refusal replaces the general one.
        return max(reversed(refusals), key=lambda refusal: _NEARNESS.index(refusal.reason))

    def _granted(self, target: AgentHostTarget) -> AgentHostTarget | NotPlaced:
        """*target* as the roster in force grants it, which has to be the same machine, login and repository."""
        try:
            granted = self.hosts.target(target.name, self._project_id)
        except AgentHostsError as ungranted:
            return self._disabled(str(ungranted))
        if not granted.grant.enabled or host_binding(granted) != host_binding(target):
            return self._disabled(f'{target.name}: the roster no longer grants what was chosen')
        return granted

    def _disabled(self, detail: str) -> NotPlaced:
        return NotPlaced(NotPlacedReason.DISABLED, detail)


def _attempt_on(task_id: str, snapshot: LedgerSnapshot) -> str | None:
    """The attempt that may still act on *task_id*, in words."""
    for record in snapshot.attempts:
        if record.identity.task_id == task_id and record.is_active:
            return f'task {task_id} has attempt {record.ref.request_id}, which is {record.state}'
    for unreadable in snapshot.unreadable:
        if unreadable.task_id == task_id:
            return f'task {task_id} has an attempt nobody can read: {unreadable.detail}'
    return None
