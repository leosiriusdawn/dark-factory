"""Detects level-0 escalations left pending past a strand threshold.

Shared by the startup strand sweep and the mid-run surfacing sweep.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from escalation.models import Escalation
from shared.timestamps import parse_timestamp_or_warn

from orchestrator.escalation_router import router_owns

__all__ = ['StaleL0Strand', 'find_stale_l0_strands']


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
