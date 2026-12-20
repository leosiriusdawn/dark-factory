"""Detects level-0 escalations left pending past a strand threshold.

Shared by the startup strand sweep and the mid-run surfacing sweep.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from escalation.models import Escalation
from shared.timestamps import parse_timestamp_or_warn

from orchestrator.escalation_router import router_owns
from orchestrator.event_store import EventStore, EventType

__all__ = [
    'StaleL0Strand',
    'StaleL0SurfaceSweep',
    'SurfacedL0Strand',
    'find_stale_l0_strands',
]

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class StaleL0Strand:
    escalation_id: str
    task_id: str
    pending_secs: int
    severity: str
    category: str
    agent_role: str

    @property
    def workflow_blocked(self) -> bool:
        return self.severity != 'info'

    def event_data(self) -> dict[str, Any]:
        return {
            'escalation_id': self.escalation_id,
            'pending_secs': self.pending_secs,
            'severity': self.severity,
            'workflow_blocked': self.workflow_blocked,
            'category': self.category,
            'agent_role': self.agent_role,
        }


def find_stale_l0_strands(
    pending: Iterable[Escalation],
    *,
    now: datetime,
    threshold_secs: float,
    router_enabled: bool,
) -> list[StaleL0Strand]:
    strands: list[StaleL0Strand] = []
    for esc in pending:
        if esc.level != 0 or router_owns(esc, enabled=router_enabled):
            continue
        # fallback=datetime.max: an unparseable timestamp is never mistaken
        # for a maximally stale strand.
        parsed, ok = parse_timestamp_or_warn(
            esc.timestamp,
            fallback=datetime.max.replace(tzinfo=UTC),
            context=f'stale-l0-strand:{esc.id}',
        )
        if not ok:
            continue
        age_secs = (now - parsed.astimezone(UTC)).total_seconds()
        if age_secs < threshold_secs:
            continue
        strands.append(StaleL0Strand(
            escalation_id=esc.id,
            task_id=esc.task_id,
            pending_secs=round(age_secs),
            severity=esc.severity,
            category=esc.category,
            agent_role=esc.agent_role,
        ))
    return strands


@dataclass(frozen=True)
class SurfacedL0Strand:
    strand: StaleL0Strand
    attended: bool

    def event_data(self, threshold_secs: float) -> dict[str, Any]:
        return {
            **self.strand.event_data(),
            'attended': self.attended,
            'threshold_secs': threshold_secs,
        }


class StaleL0SurfaceSweep:
    """Surfaces each long-pending level-0 once, and never touches the record."""

    def __init__(self) -> None:
        self._surfaced: frozenset[str] = frozenset()

    def run_pass(
        self,
        pending: Iterable[Escalation],
        *,
        now: datetime,
        threshold_secs: float,
        router_enabled: bool,
        attended: Callable[[str], bool],
        event_store: EventStore | None,
    ) -> tuple[SurfacedL0Strand, ...]:
        strands = find_stale_l0_strands(
            pending, now=now, threshold_secs=threshold_secs,
            router_enabled=router_enabled,
        )
        surfaced = tuple(
            SurfacedL0Strand(strand, attended(strand.task_id))
            for strand in strands
            if strand.escalation_id not in self._surfaced
        )
        for item in surfaced:
            _surface(item, threshold_secs=threshold_secs, event_store=event_store)
        self._surfaced = frozenset(s.escalation_id for s in strands)
        return surfaced


def _surface(
    item: SurfacedL0Strand, *, threshold_secs: float, event_store: EventStore | None,
) -> None:
    strand = item.strand
    if event_store is not None:
        event_store.emit(
            EventType.stale_l0_strand_surfaced,
            task_id=strand.task_id,
            data=item.event_data(threshold_secs),
        )
    logger.warning(
        f'Stale L0 strand {strand.escalation_id} (task {strand.task_id}) has been '
        f'pending {strand.pending_secs}s, past the {threshold_secs:g}s surface '
        f'threshold (attended={item.attended}); left pending because nothing '
        f'has answered it'
    )
