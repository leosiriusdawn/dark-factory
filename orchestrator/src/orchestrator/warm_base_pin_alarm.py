"""A warm-base pin that keeps failing is escalated as one L1, kept current.

A failed pin skips the promote
(``orchestrator/src/orchestrator/warm_base_promote.py::promote_if_due``), so a
persistent ref fault ages the warm base without bound. It costs throughput
only: nothing stale is promoted.

Its feeders are the merge lane's two promote sites: the landing and the drift
check's local leg.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.filing import (
    EscalationDraft,
    EscalationFiler,
    FilingOutcome,
    FilingPolicy,
    SentinelSubject,
)
from escalation.models import Sentinel

from orchestrator import warm_base_promote
from orchestrator.streaks import StreakCounter
from orchestrator.warm_base_promote import MERGE_VERIFY_BUILT_AT_REF, PromoteDecision, PromoteReason

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

WARM_BASE_PIN_FAILED_SENTINEL: Final = Sentinel.WARM_BASE_PIN_FAILED.value
_AGENT_ROLE: Final = 'orchestrator-warm-base-promote'
#: One pending level-1 alarm, refreshed in place on every later failure.
_POLICY = FilingPolicy.refresh_open(level=1)
_SUGGESTED_ACTION: Final = (
    f"Look for a stale '{MERGE_VERIFY_BUILT_AT_REF}.lock' in the project's git dir: "
    f'`git rev-parse --git-path {MERGE_VERIFY_BUILT_AT_REF}.lock`, run in the project root, '
    'prints its path. A crashed git leaves it behind. Remove it once no git process holds it, '
    'then resolve this escalation.'
)


class WarmBasePinAlarm:
    """Counts consecutive failed pins; once they persist, files or refreshes one L1, and never raises."""

    CONSECUTIVE_FAILURES_TO_ESCALATE = 2

    def __init__(self, escalation_queue: EscalationQueue | None) -> None:
        self._filer = None if escalation_queue is None else EscalationFiler(escalation_queue)
        self._failures: StreakCounter[None] = StreakCounter()

    async def observe(self, decision: PromoteDecision | None, built_commit: str | None) -> FilingOutcome | None:
        """Count *decision*; the outcome of the L1 filing this call made, or None when it made none."""
        if decision is None:
            return None
        if decision.reason is not PromoteReason.PIN_FAILED:
            self._failures.clear(None)
            return None
        count = self._failures.bump(None)
        if count < self.CONSECUTIVE_FAILURES_TO_ESCALATE:
            return None
        return await self._escalate(count, built_commit)

    async def _escalate(self, consecutive: int, built_commit: str | None) -> FilingOutcome | None:
        if self._filer is None:
            return None
        try:
            outcome = await self._filer.file(_draft(consecutive, built_commit), _POLICY)
        except Exception:
            logger.warning(
                'warm-base pin failed %d consecutive times: filing its L1 escalation failed',
                consecutive, exc_info=True,
            )
            return None
        logger.warning('warm-base pin failed %d consecutive times: escalation %r', consecutive, outcome)
        return outcome


def _draft(consecutive: int, built_commit: str | None) -> EscalationDraft:
    return EscalationDraft(
        subject=SentinelSubject(Sentinel.WARM_BASE_PIN_FAILED),
        agent_role=_AGENT_ROLE,
        severity='blocking',
        category=EscalationCategory.WARM_BASE_PIN_FAILED,
        summary=_summary(consecutive),
        detail=_detail(consecutive, built_commit),
        suggested_action=_SUGGESTED_ACTION,
    )


def _summary(consecutive: int) -> str:
    return (
        f'Warm-base pin failed on {consecutive} consecutive promote offers: '
        'the warm base is not being promoted'
    )


def _detail(consecutive: int, built_commit: str | None) -> str:
    return '\n'.join((
        f'consecutive failed pins: {consecutive} '
        f'(escalated at {WarmBasePinAlarm.CONSECUTIVE_FAILURES_TO_ESCALATE})',
        f'ref: {MERGE_VERIFY_BUILT_AT_REF}',
        f'latest offered build: {built_commit}',
        'effect: every failed pin skips the promote, so warm lanes get colder; '
        'nothing stale is promoted',
        f"git's reason: each failed pin logs git's rc and stderr as a WARNING on the "
        f'{warm_base_promote.logger.name} logger',
        'this record is refreshed in place on each later failure; a resolved record '
        'is refiled while pins keep failing',
    ))
