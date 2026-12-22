"""Detects level-0 escalations left pending past a strand threshold.

Shared by the startup strand sweep and the mid-run surfacing sweep, and files
the mid-run surface sweep's level-1 record.  StaleL0Strand.detail_line is the
one home of the per-strand line both sweeps' level-1 records list.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from escalation.models import Escalation
from shared.timestamps import parse_timestamp_or_warn

from orchestrator.escalation_router import router_owns
from orchestrator.event_store import EventStore, EventType
from orchestrator.stale_l0_strand_identity import (
    STALE_L0_SURFACE_ROLE,
    STALE_L0_SURFACE_SENTINEL,
)
from orchestrator.triage_text import clip_summary

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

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

    def detail_line(self, *, attended: bool | None = None) -> str:
        """The strand's line in a level-1 record; ``attended`` only when the sweep knows it."""
        attended_field = '' if attended is None else f'attended={attended}, '
        return (
            f'  - {self.escalation_id} (task {self.task_id}): pending '
            f'{self.pending_secs}s, {attended_field}severity={self.severity}, '
            f'workflow_blocked={self.workflow_blocked}, category={self.category}, '
            f'agent_role={self.agent_role}'
        )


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

    def detail_line(self) -> str:
        return self.strand.detail_line(attended=self.attended)


class StaleL0SurfaceSweep:
    """Surfaces each long-pending level-0 once, and never touches the record.

    Each pass that surfaces new strands files ONE level-1 record listing only
    those strands, under STALE_L0_SURFACE_SENTINEL, for the auto-watcher to
    route.  The listed L0s themselves are never resolved, dismissed or
    promoted.  An earlier surface record that is still open never suppresses a
    new one: each strand is listed once per process, so a suppressed filing
    would leave it with no reader.
    """

    def __init__(self) -> None:
        self._surfaced: frozenset[str] = frozenset()

    def run_pass(
        self,
        queue: EscalationQueue,
        *,
        now: datetime,
        threshold_secs: float,
        router_enabled: bool,
        attended: Callable[[str], bool],
        event_store: EventStore | None,
        filing_claimant_run_id: str | None,
    ) -> tuple[SurfacedL0Strand, ...]:
        pending = list(queue.get_pending())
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
        filed = not surfaced or _file_surface_record(
            queue, surfaced, threshold_secs=threshold_secs,
            filing_claimant_run_id=filing_claimant_run_id,
        )
        # An unfiled strand stays out of _surfaced, so the next pass files it.
        # A listed id is kept until it leaves level 0, not merely this pass's
        # strands: one hidden for a pass (router_owns after a hot-reload of
        # info_l0_router_enabled) must not be listed again when it returns.
        unfiled = set() if filed else {item.strand.escalation_id for item in surfaced}
        listed = self._surfaced | {s.escalation_id for s in strands}
        pending_l0 = {e.id for e in pending if e.level == 0}
        self._surfaced = frozenset(listed - unfiled) & pending_l0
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


def _file_surface_record(
    queue: EscalationQueue,
    surfaced: tuple[SurfacedL0Strand, ...],
    *,
    threshold_secs: float,
    filing_claimant_run_id: str | None,
) -> bool:
    """File the pass's one surface record; never raises, False when it failed."""
    try:
        _submit_surface_record(
            queue, surfaced, threshold_secs=threshold_secs,
            filing_claimant_run_id=filing_claimant_run_id,
        )
    except Exception:
        logger.warning(
            'stale-l0-surface: failed to file the L1 surface record for %s; '
            'the next pass retries',
            ', '.join(item.strand.escalation_id for item in surfaced),
            exc_info=True,
        )
        return False
    return True


def _submit_surface_record(
    queue: EscalationQueue,
    surfaced: tuple[SurfacedL0Strand, ...],
    *,
    threshold_secs: float,
    filing_claimant_run_id: str | None,
) -> None:
    attended_count = sum(1 for item in surfaced if item.attended)
    max_pending = max(item.strand.pending_secs for item in surfaced)
    summary = clip_summary(
        f'{len(surfaced)} L0 escalation(s) pending past the {threshold_secs:g}s '
        f'surface threshold mid-run ({attended_count} attended, max pending '
        f'{max_pending}s)'
    )
    lines = '\n'.join(item.detail_line() for item in surfaced)
    detail = (
        'The mid-run stale-L0 surface sweep left each level-0 escalation listed '
        'below pending and unchanged; this record only reports them.\n\n'
        f'{lines}\n\n'
        'attended=True: a workflow is dispatched for or holds the task, so the '
        'orphan-L0 reaper defers on the record.  A steward resolves or '
        're-escalates a blocking L0 it handles, so one pending this long '
        'suggests the workflow or its steward is wedged.\n'
        'attended=False: no workflow attends the task, yet the orphan-L0 reaper '
        'has not promoted the record.\n\n'
        'Re-read each listed id with get_escalation before acting.'
    )
    esc = Escalation(
        id=queue.make_id(STALE_L0_SURFACE_SENTINEL),
        task_id=STALE_L0_SURFACE_SENTINEL,
        agent_role=STALE_L0_SURFACE_ROLE,
        severity='blocking',
        category='risk_identified',
        level=1,
        summary=summary,
        detail=detail,
        suggested_action='investigate_stranded_escalation',
        filing_claimant_run_id=filing_claimant_run_id,
    )
    queue.submit(esc)
    # INFO, not WARNING: each strand already logged its own WARNING in _surface.
    logger.info(
        'stale-l0-surface: filed L1 %s for %d strand(s)', esc.id, len(surfaced),
    )
