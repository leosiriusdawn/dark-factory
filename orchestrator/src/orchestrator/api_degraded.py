"""The ``api_degraded`` escalation lifecycle over the provider-health gate.

Source contract: ``plans/server-side-api-error-handling-prd.md`` C4 and its
resolved open question 4 (an L1, promoted to L2 at the escape), task 3328.

Each orchestrator process keeps one record for the provider outage, under the
``__api_degraded__`` sentinel in its own queue, in place of a per-task L1
storm.  The gate's trip files an L1 that needs no action.  Once the outage
outlives ``api_health.max_open_before_l2_hours``, the same escape clock at
which steward suppression ends
(``orchestrator/src/orchestrator/api_health_policy.py::ApiHealthPolicy``), a
born-at-L2 that pages a human supersedes it.  When the gate closes, or the
breaker is disabled, every record it filed resolves benign, together with any
watcher wrapper of them.  The gate lives in memory and restarts Closed, so at
startup :meth:`ApiDegradedLifecycle.resolve_prior_run` resolves what an
earlier process left open.  The lifecycle is driven only by the outage each
report hands it, so it never promotes on stale evidence.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Final

from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel

from orchestrator.born_at_l2 import BornAtL2Alarm, file_deduped_born_at_l2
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
    'api_degraded_l2_text',
]

logger = logging.getLogger(__name__)

API_DEGRADED_SENTINEL: Final = Sentinel.API_DEGRADED.value
API_DEGRADED_ROLE: Final = 'orchestrator-api-health'
"""In the harness sentinel namespace, so the born-at-L2 promotion may be filed under it."""

_SUMMARY_LIMIT = 200

_L2_ALARM = BornAtL2Alarm(
    root_cause=API_DEGRADED_SENTINEL,
    task_id=API_DEGRADED_SENTINEL,
    role=API_DEGRADED_ROLE,
    category=EscalationCategory.API_DEGRADED,
    suggested_action='check_provider_status',
    created_reason='api_degraded_open_past_l2_bound',
)

_RECOVERED = (
    'provider recovered: the api_health gate closed on consecutive successful '
    'invocations, or api_health.enabled was set false'
)
_RESTARTED = (
    'orchestrator restarted: its in-memory api_health gate restarted closed, so this '
    'record would never see the gate close; a renewed outage files a fresh record'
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


def api_degraded_l2_text(outage: ProviderOutage) -> tuple[str, str]:
    """The born-at-L2's summary and detail once the outage has outlived its escape."""
    summary = (
        f'Provider degraded past the L2 bound since {outage.since.isoformat()}: '
        f'{_stats_phrase(outage)}'
    )
    detail = '\n'.join([
        f'The provider-health gate (api_health) has stayed degraded since '
        f'{outage.since.isoformat()}, past {outage.escape_at.isoformat()} '
        '(api_health.max_open_before_l2_hours after the trip).',
        f'Evidence at the gate\'s most recent 5xx: {_stats_phrase(outage)} over the '
        f'{outage.stats.window_secs:.0f}s window ending then.',
        '',
        'Steward suppression has ended: the stewards of 5xx blocks now start. Dispatch stays '
        'throttled to one probe while the gate is degraded.',
        'This record resolves itself when the gate closes on two consecutive successful '
        'invocations.',
        'Operator kill switch: set api_health.enabled false (green tier, hot-reloadable) to '
        'turn the breaker and every open-state effect off; the next invocation then resolves '
        'this record.',
    ])
    return summary, detail


class ApiDegradedLifecycle:
    """One process's ``api_degraded`` record, driven by each report's outage.

    Its whole state is whether this process has a record open for the current
    outage, and whether that record has been promoted.  Queue I/O happens only
    on a transition, and a failed transition leaves that state as it was, so
    the next report retries it.
    """

    def __init__(self) -> None:
        self._open = False
        self._promoted = False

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
                self._open = self._promoted = False
                return
            if not self._open:
                self._file_l1(queue, outage, filing_claimant_run_id)
                self._open = True
            if outage.escape_reached and not self._promoted:
                self._promoted = self._promote(queue, outage, event_store, filing_claimant_run_id)
        except Exception:
            logger.warning(
                'api_degraded lifecycle could not reach the escalation queue; '
                'retrying at the next report', exc_info=True,
            )

    def resolve_prior_run(self, queue: EscalationQueue) -> None:
        """Resolve every record an earlier process left pending.  Never raises."""
        try:
            _resolve_all_own(queue, _RESTARTED)
        except Exception:
            logger.warning(
                'api_degraded records of a prior run could not be resolved', exc_info=True,
            )
            return
        self._open = self._promoted = False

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

    @staticmethod
    def _promote(
        queue: EscalationQueue,
        outage: ProviderOutage,
        event_store: EventStore | None,
        filing_claimant_run_id: str | None,
    ) -> bool:
        """Take or file the born-at-L2, then supersede the L1 with it; whether it is in place."""
        l2_id = queue.find_pending_l2_by_root_cause(API_DEGRADED_SENTINEL)
        if l2_id is None:
            summary, detail = api_degraded_l2_text(outage)
            filed = file_deduped_born_at_l2(
                queue, _L2_ALARM, summary=summary, detail=detail,
                event_store=event_store, filing_claimant_run_id=filing_claimant_run_id,
            )
            l2_id = None if filed is None else filed.id
        if l2_id is None:
            return False
        for record in queue.get_by_task(
            API_DEGRADED_SENTINEL, status='pending', level=1, agent_role=API_DEGRADED_ROLE,
        ):
            queue.resolve(
                record.id,
                f'superseded by {l2_id}: the provider is still degraded at the escape',
                resolved_by=API_DEGRADED_ROLE, resolution_class='benign',
            )
        return True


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
