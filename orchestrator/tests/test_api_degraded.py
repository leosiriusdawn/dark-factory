"""The api_degraded escalation lifecycle (task 3328) over a real escalation queue.

One record per orchestrator process under ``Sentinel.API_DEGRADED``: an L1 at
the trip, resolved benign when the gate closes.  Contract:
plans/server-side-api-error-handling-prd.md C4 and resolved open question 4.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.api_health import GateStats

from orchestrator.api_degraded import ApiDegradedLifecycle
from orchestrator.api_health_policy import ProviderOutage

_SINCE = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)
_BOUND_HOURS = 2.0


def _outage(
    *,
    failures: int = 8,
    completions: int = 10,
    distinct_tasks: int = 3,
    escape_reached: bool = False,
) -> ProviderOutage:
    return ProviderOutage(
        since=_SINCE,
        stats=GateStats(
            failures=failures,
            completions=completions,
            distinct_tasks=distinct_tasks,
            failure_rate=failures / completions,
            window_secs=600.0,
        ),
        escape_at=_SINCE + timedelta(hours=_BOUND_HOURS),
        escape_reached=escape_reached,
    )


def _records(queue: EscalationQueue, *, status: str | None = None) -> list[Escalation]:
    """Every record under the api_degraded sentinel, *status* filtering when given."""
    return queue.get_by_task(Sentinel.API_DEGRADED, status=status)


def _observe(lifecycle: ApiDegradedLifecycle, outage: ProviderOutage | None, queue: EscalationQueue) -> None:
    lifecycle.observe(outage, queue=queue, event_store=None, filing_claimant_run_id='run-1')


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


class _FailsFirstSubmit(EscalationQueue):
    """A queue whose first submit raises, as a full disk would."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self.failed = False

    def submit(self, escalation: Escalation) -> str:
        if not self.failed:
            self.failed = True
            raise OSError('disk full')
        return super().submit(escalation)


class TestOpenAndClose:
    def test_the_first_outage_files_one_l1(self, queue: EscalationQueue) -> None:
        outage = _outage(failures=8, completions=10, distinct_tasks=3)
        _observe(ApiDegradedLifecycle(), outage, queue)

        [l1] = _records(queue, status='pending')
        assert l1.task_id == Sentinel.API_DEGRADED
        assert l1.level == 1
        assert l1.category == EscalationCategory.API_DEGRADED
        assert l1.agent_role.startswith('orchestrator-')
        assert l1.severity == 'blocking'
        assert '8/10' in l1.summary
        assert '80%' in l1.summary
        assert '3 tasks' in l1.summary
        assert 'resolves itself' in l1.detail
        assert outage.escape_at.isoformat() in l1.detail
        assert 'no action is needed' in l1.detail.lower()

    def test_a_continuing_outage_files_nothing_more(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        [l1] = _records(queue)

        _observe(lifecycle, _outage(failures=9), queue)
        _observe(lifecycle, _outage(failures=12, completions=14), queue)

        assert [r.id for r in _records(queue)] == [l1.id]

    def test_recovery_resolves_the_l1_benign(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)

        _observe(lifecycle, None, queue)

        assert _records(queue, status='pending') == []
        [resolved] = _records(queue)
        assert resolved.status == 'resolved'
        assert resolved.resolution_class == 'benign'
        assert resolved.resolution is not None and 'recovered' in resolved.resolution

    def test_recovery_with_nothing_open_touches_nothing(self, queue: EscalationQueue) -> None:
        _observe(ApiDegradedLifecycle(), None, queue)
        assert _records(queue) == []
        assert queue.get_pending() == []

    def test_recovery_discharges_a_watcher_wrapper_of_the_l1(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        [l1] = _records(queue, status='pending')
        wrapper = Escalation(
            id=queue.make_id('cluster'), task_id='cluster', agent_role='escalation-watcher-auto',
            severity='blocking', category=EscalationCategory.INFRA_ISSUE,
            summary='wraps the provider outage', level=2, members=[l1.id],
        )
        queue.submit(wrapper)

        _observe(lifecycle, None, queue)

        discharged = queue.get(wrapper.id)
        assert discharged is not None
        assert discharged.status == 'resolved'
        assert queue.get_pending() == []

    def test_a_failed_filing_is_retried_at_the_next_report(self, tmp_path: Path) -> None:
        queue = _FailsFirstSubmit(tmp_path / 'escalations')
        lifecycle = ApiDegradedLifecycle()

        _observe(lifecycle, _outage(), queue)
        assert queue.failed
        assert _records(queue) == []

        _observe(lifecycle, _outage(), queue)

        [l1] = _records(queue, status='pending')
        assert l1.level == 1
