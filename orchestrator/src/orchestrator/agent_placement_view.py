"""Where a task's remote attempt is, for whoever watches the task.

The journal is the only source, so what is shown is what it last learned and
no host is asked. A reading that failed is shown as that, never as no attempt.

Contract: ``plans/remote-agent-workers-prd.md`` §7.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import TypeAlias

from orchestrator.agent_attempt_state import AttemptRecord, AttemptState, Owner
from orchestrator.agent_ledger import AgentLedger, LedgerUnavailable

__all__ = ['AgentPlacement', 'AgentPlacementLookup', 'PlacementUnreadable', 'agent_placement_lookup']


@dataclass(frozen=True, kw_only=True)
class AgentPlacement:
    """The attempt that holds a task now, and the machine it was given."""

    host: str
    role: str
    state: AttemptState
    owner: Owner
    request_id: str
    generation: int
    session_id: str | None
    observed_at: datetime
    """When the journal last learned anything of it."""
    why: str | None
    """What fenced or holds it, or None while its workflow has it."""


@dataclass(frozen=True)
class PlacementUnreadable:
    """The task may have an attempt, and nobody can say where."""

    reason: str


AgentPlacementLookup: TypeAlias = Callable[[str], AgentPlacement | PlacementUnreadable | None]
"""A task's placement by its id as a string, or None without an active attempt."""


def agent_placement_lookup(ledger: AgentLedger) -> AgentPlacementLookup:
    """Answer for any task from one reading of *ledger*, which blocks while it is taken."""
    try:
        snapshot = ledger.snapshot_now()
    except LedgerUnavailable as unavailable:
        everywhere = PlacementUnreadable(str(unavailable))
        return lambda task_id: everywhere
    placements: dict[str, AgentPlacement | PlacementUnreadable] = {
        record.identity.task_id: _placement_of(record) for record in snapshot.attempts if record.is_active}
    placements |= {lost.task_id: PlacementUnreadable(lost.detail) for lost in snapshot.unreadable}
    return placements.get


def _placement_of(record: AttemptRecord) -> AgentPlacement:
    return AgentPlacement(
        host=record.host.name, role=record.identity.role, state=record.state, owner=record.owner,
        request_id=str(record.ref.request_id), generation=record.ref.generation, session_id=record.session_id,
        observed_at=record.updated_at, why=_why(record))


def _why(record: AttemptRecord) -> str | None:
    if record.state is AttemptState.HELD:
        cause = record.require_hold().cause
        return f'{cause.reason}: {cause.detail}'
    return None if record.fence is None else f'{record.fence.event.reason}: {record.fence.event.detail}'
