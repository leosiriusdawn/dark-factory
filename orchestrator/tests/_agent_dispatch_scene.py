"""A production ``AgentDispatch`` over the reviewed task of ``_agent_review_scene.py``, its host, and what runs here."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _agent_review_scene import ReviewScene
from _agent_roster_fakes import FULL_TRUST
from _agent_transport_rig import WORKER_IDENTITY, TransportRig
from shared.cli_result import AgentResult
from shared.run_events import EventType

from orchestrator.agent_attempt_state import AttemptRecord, ChargeBasis
from orchestrator.agent_dispatch import AgentDispatch, SessionDispatch
from orchestrator.agent_execution import AgentAttemptSpec, AttemptContext
from orchestrator.agent_hosts import AgentHost, AgentHosts, AgentHostTarget
from orchestrator.agent_pool import AgentPool, NotPlaced

__all__ = ['DispatchScene', 'RunsHere', 'dispatching']


@dataclass
class RunsHere:
    """This workstation's executor, which remembers what it was given."""

    runs: list[tuple[AgentAttemptSpec, AttemptContext]] = field(default_factory=list)
    result: AgentResult = field(default_factory=lambda: AgentResult(success=True, output='run here'))

    async def execute(self, spec: AgentAttemptSpec, context: AttemptContext) -> AgentResult:
        self.runs.append((spec, context))
        return self.result


class _WatchedPool(AgentPool):
    """The real pool, which tells the rig's worker what it will be asked about."""

    rig: TransportRig
    before_leasing: list[Callable[[], Any]]
    """What happens between a placement and its lease, one for each lease; a coroutine function."""

    async def lease(
        self, spec: AgentAttemptSpec, target: AgentHostTarget, *, charge: ChargeBasis | None = None,
    ) -> AttemptRecord | NotPlaced:
        if self.before_leasing:
            await self.before_leasing.pop(0)()
        self.rig.spec, self.rig.connections = spec, 0
        return await super().lease(spec, target, charge=charge)


@dataclass
class DispatchScene:
    reviews: ReviewScene
    here: RunsHere = field(default_factory=RunsHere)
    events: list[tuple[EventType, str, str, dict[str, Any]]] = field(default_factory=list)
    before_leasing: list[Callable[[], Any]] = field(default_factory=list)

    @property
    def rig(self) -> TransportRig:
        return self.reviews.scene.rig

    def roster(self, **grant: Any) -> AgentHosts:
        """The rig's host, whose grant *grant* changes."""
        entry = self.rig.target.host.model_dump(mode='json')
        entry['projects']['dark_factory'].update({'trust': dict(FULL_TRUST), 'enabled': True, **grant})
        return AgentHosts(source=Path('/etc/agent-hosts.yaml'), hosts={'box': AgentHost.model_validate(entry)})

    def pool(self, hosts: AgentHosts | None = None, *, qualified: bool = True) -> AgentPool:
        pool = _WatchedPool(
            self.rig.ledger, project_id='dark_factory', judge_trials=lambda trials: lambda target, role: qualified,
            hosts=hosts or self.roster())
        pool.rig, pool.before_leasing = self.rig, self.before_leasing
        return pool

    def _emit(self, event_type: EventType, *, task_id: str, role: str, data: dict[str, Any]) -> None:
        self.events.append((event_type, task_id, role, data))

    def session(self, **overrides: Any) -> SessionDispatch:
        """One session of the reviewed task, as after a restart."""
        dispatch = AgentDispatch(**{
            'ledger': self.rig.ledger, 'hosts': self.pool(), 'transport': self.rig.transport(),
            'publisher': self.reviews.publisher(), 'factory_sha': WORKER_IDENTITY.factory_sha, 'emit': self._emit,
            **overrides})
        return dispatch.session(self.here, self.reviews.site())

    def told(self, kind: EventType) -> list[dict[str, Any]]:
        return [data for event_type, _, _, data in self.events if event_type is kind]

    async def record(self) -> AttemptRecord:
        return await self.rig.record()


@pytest.fixture
def dispatching(reviews: ReviewScene) -> DispatchScene:
    return DispatchScene(reviews)
