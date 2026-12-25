"""The harness's one FailureStreakPort (background_service.py::FailureStreakPort).

It files a per-service sentinel L1 when a BackgroundService reports a failure
streak, and resolves that L1 and its auto-watcher wrappers at the service's
next healthy pass, including one a predecessor process left open.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from escalation.categories import EscalationCategory
from escalation.filing import SentinelSubject
from escalation.models import Sentinel

from orchestrator.sentinel_alarm_wrappers import discharge_sentinel_wrappers
from orchestrator.sentinel_l1 import SentinelL1, file_sentinel_l1, resolve_sentinel_l1

if TYPE_CHECKING:
    from escalation.queue import EscalationQueue

logger = logging.getLogger(__name__)

BACKGROUND_SERVICE_ROLE: str = 'orchestrator-background-service'


def failing_sentinel(name: str) -> str:
    """The task id of the L1 filed while background service *name* keeps failing."""
    return SentinelSubject(Sentinel.BACKGROUND_SERVICE_FAILING, name).task_id


def _streak_l1(name: str, consecutive: int, exc: Exception) -> SentinelL1:
    return SentinelL1(
        sentinel=failing_sentinel(name),
        category=EscalationCategory.BACKGROUND_SERVICE_FAILING,
        agent_role=BACKGROUND_SERVICE_ROLE,
        summary=(
            f'Background service {name!r} failed {consecutive} consecutive passes: '
            f'{type(exc).__name__}: {exc}'
        ),
        detail=(
            f'Background service {name!r} has failed {consecutive} passes in a row. Further '
            'failures are retried on its backoff WITHOUT logging, so the work it owns is not '
            'advancing and nothing else will say so. This L1 resolves itself at its next '
            'successful pass.'
        ),
        suggested_action=(
            f"Read the orchestrator journal's '{name} pass failed' lines and fix the cause "
            '(often one record the pass cannot handle). The L1 clears at the next successful pass.'
        ),
    )


class BackgroundServiceAlarm:
    """Files and resolves the per-service failure-streak L1s; never raises.

    *queue_provider* is called on every report, because the harness creates its
    escalation queue after it builds the services that report here.
    """

    def __init__(self, queue_provider: Callable[[], EscalationQueue | None]) -> None:
        self._queue_provider = queue_provider
        self._open: set[str] | None = None

    def on_streak(self, name: str, consecutive: int, exc: Exception) -> None:
        l1 = _streak_l1(name, consecutive, exc)
        file_sentinel_l1(self._queue_provider(), l1)
        if self._open is not None:
            self._open.add(l1.sentinel)

    def on_recovered(self, name: str) -> None:
        queue = self._queue_provider()
        if queue is None:
            return
        sentinel = failing_sentinel(name)
        open_sentinels = self._open_sentinels(queue)
        if open_sentinels is not None and sentinel not in open_sentinels:
            return
        resolution = f'Background service {name!r} passed again; its failure streak is over.'
        resolve_sentinel_l1(queue, sentinel, resolution, agent_role=BACKGROUND_SERVICE_ROLE)
        try:
            discharge_sentinel_wrappers(
                queue, queue.get_pending(),
                alarm_role=BACKGROUND_SERVICE_ROLE, sentinel=sentinel, resolution=resolution,
            )
        except Exception as exc:
            logger.warning('%s: watcher wrappers not discharged: %s: %s', sentinel, type(exc).__name__, exc)
        if open_sentinels is not None:
            open_sentinels.discard(sentinel)

    def _open_sentinels(self, queue: EscalationQueue) -> set[str] | None:
        """The sentinels this role has a pending record under, or None while no scan has succeeded.

        The first successful scan of *queue* is kept for the process and then
        kept current. A failed scan is not kept, so the next recovery scans again.
        """
        if self._open is None:
            try:
                pending = queue.get_pending()
            except Exception as exc:
                logger.warning('open background-service alarms not listed: %s: %s', type(exc).__name__, exc)
                return None
            self._open = {esc.task_id for esc in pending if esc.agent_role == BACKGROUND_SERVICE_ROLE}
        return self._open
