"""The ``api_degraded`` escalation lifecycle over the provider-health gate.

Source contract: ``plans/server-side-api-error-handling-prd.md`` C4 and its
resolved open question 4 (an L1, promoted to L2 at the escape), task 3328.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel

from orchestrator.sentinel_alarm_wrappers import discharge_sentinel_wrappers

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

    from orchestrator.api_health_policy import ProviderOutage
    from orchestrator.event_store import EventStore

__all__ = [
    'API_DEGRADED_ROLE',
    'API_DEGRADED_SENTINEL',
    'ApiDegradedLifecycle',
    'api_degraded_l1',
]

logger = logging.getLogger(__name__)

API_DEGRADED_SENTINEL: Final = Sentinel.API_DEGRADED.value
API_DEGRADED_ROLE: Final = 'orchestrator-api-health'
"""In the harness sentinel namespace, so the born-at-L2 promotion may be filed under it."""

_SUMMARY_LIMIT = 200

_RECOVERED = (
    'provider recovered: the api_health gate closed on consecutive successful '
    'invocations, or api_health.enabled was set false'
)


def _stats_phrase(outage: ProviderOutage) -> str:
    stats = outage.stats
    return (
        f'{stats.failures}/{stats.completions} invocations 5xx ({stats.failure_rate:.0%}) '
        f'across {stats.distinct_tasks} tasks'
    )


def api_degraded_l1(
    *, escalation_id: str, outage: ProviderOutage, filing_claimant_run_id: str | None,
) -> Escalation:
    """The L1 a trip files: what tripped, when it resolves itself, and when it pages a human."""
    stats = outage.stats
    detail = '\n'.join([
        f'The provider-health gate (api_health) tripped at {outage.since.isoformat()}: '
        f'{stats.failures} of {stats.completions} invocations in the last '
        f'{stats.window_secs:.0f}s failed with a 5xx, across {stats.distinct_tasks} distinct tasks.',
        'Dispatch is throttled to one probe, and the stewards of 5xx blocks are deferred.',
        '',
        'This record resolves itself when the gate closes on two consecutive successful '
        'invocations, or when api_health.enabled is set false.',
        f'If the provider is still degraded at {outage.escape_at.isoformat()} '
        '(api_health.max_open_before_l2_hours after the trip), a born-at-L2 that pages a '
        'human supersedes it.',
        'No action is needed before then.',
    ])
    return Escalation(
        id=escalation_id,
        task_id=API_DEGRADED_SENTINEL,
        agent_role=API_DEGRADED_ROLE,
        severity='blocking',
        category=EscalationCategory.API_DEGRADED,
        summary=f'Provider degraded: {_stats_phrase(outage)}; dispatch throttled'[:_SUMMARY_LIMIT],
        detail=detail,
        suggested_action='wait_for_gate_close',
        level=1,
        filing_claimant_run_id=filing_claimant_run_id,
    )


class ApiDegradedLifecycle:
    """One process's ``api_degraded`` record, driven by each report's outage.

    Its whole state is whether this process has a record open for the current
    outage.  Queue I/O happens only on a transition, and a failed transition
    leaves that state as it was, so the next report retries it.
    """

    def __init__(self) -> None:
        self._open = False

    def observe(
        self,
        outage: ProviderOutage | None,
        *,
        queue: EscalationQueue,
        event_store: EventStore | None,
        filing_claimant_run_id: str | None,
    ) -> None:
        """Act on the outage one report left, or on its absence.  Never raises."""
        if outage is None and not self._open:
            return
        try:
            if outage is None:
                _resolve_all_own(queue, _RECOVERED)
                self._open = False
                return
            if not self._open:
                self._file_l1(queue, outage, filing_claimant_run_id)
                self._open = True
        except Exception:
            logger.warning(
                'api_degraded lifecycle could not reach the escalation queue; '
                'retrying at the next report', exc_info=True,
            )

    @staticmethod
    def _file_l1(
        queue: EscalationQueue, outage: ProviderOutage, filing_claimant_run_id: str | None,
    ) -> None:
        if queue.has_open(API_DEGRADED_SENTINEL, level=None, agent_role=API_DEGRADED_ROLE):
            return
        l1 = api_degraded_l1(
            escalation_id=queue.make_id(API_DEGRADED_SENTINEL),
            outage=outage,
            filing_claimant_run_id=filing_claimant_run_id,
        )
        queue.submit(l1)
        logger.warning('api_degraded L1 %s filed: %s', l1.id, l1.summary)


def _resolve_all_own(queue: EscalationQueue, resolution: str) -> None:
    """Resolve every pending record the lifecycle filed, benign, then its watcher wrappers."""
    for record in queue.get_by_task(
        API_DEGRADED_SENTINEL, status='pending', agent_role=API_DEGRADED_ROLE,
    ):
        queue.resolve(
            record.id, resolution, resolved_by=API_DEGRADED_ROLE, resolution_class='benign',
        )
    discharge_sentinel_wrappers(
        queue, queue.get_pending(),
        alarm_role=API_DEGRADED_ROLE, sentinel=API_DEGRADED_SENTINEL, resolution=resolution,
    )
