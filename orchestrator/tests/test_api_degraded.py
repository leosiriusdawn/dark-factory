"""The api_degraded escalation lifecycle (task 3328) over a real escalation queue.

One record per orchestrator process under ``Sentinel.API_DEGRADED``: an L1 at
the trip, resolved benign when the gate closes.  Contract:
plans/server-side-api-error-handling-prd.md C4 and resolved open question 4.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from escalation.categories import EscalationCategory
from escalation.models import Escalation, Sentinel
from escalation.queue import EscalationQueue
from shared.api_health import GateStats

from orchestrator.api_degraded import (
    API_DEGRADED_ROLE,
    ApiDegradedLifecycle,
    api_degraded_l1,
    api_degraded_l2_text,
)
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


def _by_level(records: list[Escalation], level: int) -> list[Escalation]:
    return [r for r in records if r.level == level]


class TestPromotionAtTheEscape:
    """Decision 12: the escape clock that ends steward suppression promotes the record to a born-at-L2."""

    def test_the_escape_files_one_born_at_l2(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        [l1] = _records(queue, status='pending')

        escaped = _outage(escape_reached=True)
        _observe(lifecycle, escaped, queue)

        [l2] = _records(queue, status='pending')
        assert l2.level == 2
        assert l2.severity == 'urgent'
        assert l2.category == EscalationCategory.API_DEGRADED
        assert l2.agent_role == l1.agent_role
        assert l2.root_cause == Sentinel.API_DEGRADED
        assert 'past' in l2.summary
        assert escaped.since.isoformat() in l2.summary
        assert 'steward suppression has ended' in l2.detail.lower()
        assert 'api_health.enabled' in l2.detail

    def test_the_escape_supersedes_the_l1(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        [l1] = _records(queue, status='pending')

        _observe(lifecycle, _outage(escape_reached=True), queue)

        [l2] = _records(queue, status='pending')
        superseded = queue.get(l1.id)
        assert superseded is not None
        assert superseded.status == 'resolved'
        assert superseded.resolution is not None
        assert f'superseded by {l2.id}' in superseded.resolution

    def test_a_second_escape_files_no_second_l2(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        _observe(lifecycle, _outage(escape_reached=True), queue)
        [l2] = _records(queue, status='pending')

        _observe(lifecycle, _outage(escape_reached=True, failures=9), queue)

        assert [r.id for r in _by_level(_records(queue), 2)] == [l2.id]

    def test_recovery_resolves_the_l2_benign(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        _observe(lifecycle, _outage(escape_reached=True), queue)
        [l2] = _records(queue, status='pending')

        _observe(lifecycle, None, queue)

        assert _records(queue, status='pending') == []
        resolved = queue.get(l2.id)
        assert resolved is not None
        assert resolved.status == 'resolved'
        assert resolved.resolution_class == 'benign'

    def test_an_outage_first_seen_past_its_escape_files_the_l1_then_the_l2(self, queue: EscalationQueue) -> None:
        _observe(ApiDegradedLifecycle(), _outage(escape_reached=True), queue)

        records = _records(queue)
        [l1] = _by_level(records, 1)
        [l2] = _by_level(records, 2)
        assert l1.status == 'resolved'
        assert l1.resolution is not None and f'superseded by {l2.id}' in l1.resolution
        assert l2.status == 'pending'

    def test_a_pending_l2_with_the_root_cause_is_taken_not_refiled(self, queue: EscalationQueue) -> None:
        lifecycle = ApiDegradedLifecycle()
        _observe(lifecycle, _outage(), queue)
        [l1] = _records(queue, status='pending')
        seeded = Escalation(
            id=queue.make_id(Sentinel.API_DEGRADED), task_id=Sentinel.API_DEGRADED,
            agent_role='orchestrator-api-health', severity='urgent',
            category=EscalationCategory.API_DEGRADED, summary='an earlier L2',
            level=2, root_cause=Sentinel.API_DEGRADED,
        )
        queue.submit(seeded)

        _observe(lifecycle, _outage(escape_reached=True), queue)

        assert [r.id for r in _by_level(_records(queue), 2)] == [seeded.id]
        superseded = queue.get(l1.id)
        assert superseded is not None
        assert superseded.status == 'resolved'
        assert superseded.resolution is not None and f'superseded by {seeded.id}' in superseded.resolution


def _seed_prior_run(queue: EscalationQueue) -> tuple[Escalation, Escalation]:
    """An L1 and a born-at-L2 as an earlier process of this orchestrator left them pending."""
    l1 = api_degraded_l1(
        escalation_id=queue.make_id(Sentinel.API_DEGRADED), outage=_outage(), filing_claimant_run_id='run-0',
    )
    queue.submit(l1)
    summary, detail = api_degraded_l2_text(_outage(escape_reached=True))
    l2 = Escalation(
        id=queue.make_id(Sentinel.API_DEGRADED), task_id=Sentinel.API_DEGRADED,
        agent_role=API_DEGRADED_ROLE, severity='urgent', category=EscalationCategory.API_DEGRADED,
        summary=summary, detail=detail, level=2, root_cause=Sentinel.API_DEGRADED,
    )
    queue.submit(l2)
    return l1, l2


class _GetByTaskRaises(EscalationQueue):
    def get_by_task(self, *args: object, **kwargs: object) -> list[Escalation]:
        raise OSError('queue directory unreadable')


class TestPriorRunSweep:
    """The gate restarts Closed, so what an earlier process left open never sees its close edge."""

    def test_a_prior_runs_records_are_resolved_benign_as_restarted(self, queue: EscalationQueue) -> None:
        l1, l2 = _seed_prior_run(queue)

        ApiDegradedLifecycle().resolve_prior_run(queue)

        assert _records(queue, status='pending') == []
        for seeded in (l1, l2):
            resolved = queue.get(seeded.id)
            assert resolved is not None
            assert resolved.status == 'resolved'
            assert resolved.resolution_class == 'benign'
            assert resolved.resolution is not None
            assert 'restarted' in resolved.resolution
            assert 'closed' in resolved.resolution
            assert 'fresh record' in resolved.resolution

    def test_a_watcher_wrapper_over_them_is_discharged(self, queue: EscalationQueue) -> None:
        l1, l2 = _seed_prior_run(queue)
        wrapper = Escalation(
            id=queue.make_id('cluster'), task_id='cluster', agent_role='escalation-watcher-auto',
            severity='blocking', category=EscalationCategory.INFRA_ISSUE,
            summary='wraps the provider outage', level=2, members=[l1.id, l2.id],
        )
        queue.submit(wrapper)

        ApiDegradedLifecycle().resolve_prior_run(queue)

        discharged = queue.get(wrapper.id)
        assert discharged is not None
        assert discharged.status == 'resolved'
        assert queue.get_pending() == []

    def test_another_sentinels_record_is_untouched(self, queue: EscalationQueue) -> None:
        _seed_prior_run(queue)
        park_stop = Escalation(
            id=queue.make_id(Sentinel.PARK_STOP), task_id=Sentinel.PARK_STOP,
            agent_role='orchestrator-park-stop', severity='blocking',
            category=EscalationCategory.PARK_STOP_EXCEEDED, summary='a park-stop trip', level=1,
        )
        queue.submit(park_stop)

        ApiDegradedLifecycle().resolve_prior_run(queue)

        assert [r.id for r in queue.get_pending()] == [park_stop.id]

    def test_a_renewed_outage_files_a_fresh_l1(self, queue: EscalationQueue) -> None:
        l1, l2 = _seed_prior_run(queue)
        lifecycle = ApiDegradedLifecycle()
        lifecycle.resolve_prior_run(queue)

        _observe(lifecycle, _outage(), queue)

        [fresh] = _records(queue, status='pending')
        assert fresh.level == 1
        assert fresh.id not in {l1.id, l2.id}

    def test_an_empty_queue_is_a_no_op(self, queue: EscalationQueue) -> None:
        ApiDegradedLifecycle().resolve_prior_run(queue)
        assert queue.get_pending() == []

    def test_an_unreadable_queue_is_logged_not_raised(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        queue = _GetByTaskRaises(tmp_path / 'escalations')
        with caplog.at_level(logging.WARNING, logger='orchestrator.api_degraded'):
            ApiDegradedLifecycle().resolve_prior_run(queue)
        assert any(
            r.name == 'orchestrator.api_degraded' and r.levelno == logging.WARNING
            for r in caplog.records
        )
