"""Tests for orchestrator.stale_l0_strands: the strand predicate and the surfacing sweep."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path

import pytest
from _l0_sweep_harness import pending_l0
from _recording_event_store import _RecordingEventStore
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.stale_l0_strand_identity import (
    STALE_L0_SURFACE_ROLE,
    STALE_L0_SURFACE_SENTINEL,
)
from orchestrator.stale_l0_strands import (
    StaleL0Strand,
    StaleL0SurfaceSweep,
    find_stale_l0_strands,
)

NOW = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
THRESHOLD_SECS = 3600.0
FILER = 'run-x/harness/pid=1'


def _escalation(
    esc_id: str,
    *,
    task_id: str = '5189',
    seconds_ago: float = 7200,
    level: int = 0,
    severity: str = 'blocking',
    timestamp: str | None = None,
) -> Escalation:
    return pending_l0(
        esc_id, task_id=task_id, pending_secs=seconds_ago, now=NOW,
        level=level, severity=severity, timestamp=timestamp,
    )


class TestFindStaleL0Strands:
    def test_blocking_l0_past_threshold_is_one_strand(self) -> None:
        esc = _escalation('esc-5189-7')

        strands = find_stale_l0_strands(
            [esc], now=NOW, threshold_secs=THRESHOLD_SECS, router_enabled=True,
        )

        assert strands == [
            StaleL0Strand(
                escalation_id='esc-5189-7',
                task_id='5189',
                pending_secs=7200,
                severity='blocking',
                category='design_concern',
                agent_role='implementer',
            ),
        ]
        assert isinstance(strands[0].pending_secs, int)
        assert strands[0].workflow_blocked is True

    def test_info_l0_is_a_strand_when_the_router_is_off(self) -> None:
        esc = _escalation('esc-5189-8', severity='info')

        strands = find_stale_l0_strands(
            [esc], now=NOW, threshold_secs=THRESHOLD_SECS, router_enabled=False,
        )

        assert [s.escalation_id for s in strands] == ['esc-5189-8']
        assert strands[0].workflow_blocked is False

    def test_info_l0_the_router_owns_is_not_a_strand(self) -> None:
        esc = _escalation('esc-5189-8', severity='info')

        strands = find_stale_l0_strands(
            [esc], now=NOW, threshold_secs=THRESHOLD_SECS, router_enabled=True,
        )

        assert strands == []

    def test_non_strands_are_excluded(self) -> None:
        pending = [
            _escalation('esc-5189-1', level=1),
            _escalation('esc-5189-2', seconds_ago=THRESHOLD_SECS - 1),
            _escalation('esc-5189-3', timestamp='not-a-time'),
        ]

        strands = find_stale_l0_strands(
            pending, now=NOW, threshold_secs=THRESHOLD_SECS, router_enabled=True,
        )

        assert strands == []

    def test_event_data_carries_every_fact_but_the_task_id(self) -> None:
        (strand,) = find_stale_l0_strands(
            [_escalation('esc-5189-7')],
            now=NOW, threshold_secs=THRESHOLD_SECS, router_enabled=True,
        )

        assert strand.event_data() == {
            'escalation_id': 'esc-5189-7',
            'pending_secs': 7200,
            'severity': 'blocking',
            'workflow_blocked': True,
            'category': 'design_concern',
            'agent_role': 'implementer',
        }


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'escalations')


def _submit(
    queue: EscalationQueue, task_id: str, *, seconds_ago: float = 7200,
    severity: str = 'blocking',
) -> Escalation:
    esc = _escalation(
        queue.make_id(task_id), task_id=task_id, seconds_ago=seconds_ago,
        severity=severity,
    )
    queue.submit(esc)
    return esc


def _only_5189_is_attended(task_id: str) -> bool:
    return task_id == '5189'


def _run(
    sweep: StaleL0SurfaceSweep,
    queue: EscalationQueue,
    *,
    attended=_only_5189_is_attended,
    event_store: _RecordingEventStore | None,
    router_enabled: bool = True,
):
    return sweep.run_pass(
        queue,
        now=NOW,
        threshold_secs=THRESHOLD_SECS,
        router_enabled=router_enabled,
        attended=attended,
        event_store=event_store,
        filing_claimant_run_id=FILER,
    )


class TestStaleL0SurfaceSweep:
    def test_an_aged_l0_is_surfaced_with_its_facts(self, queue: EscalationQueue) -> None:
        esc = _submit(queue, '5189')
        events = _RecordingEventStore()

        surfaced = _run(StaleL0SurfaceSweep(), queue, event_store=events)

        assert events.events == [(
            'stale_l0_strand_surfaced',
            {
                'task_id': '5189',
                'data': {
                    'escalation_id': esc.id,
                    'pending_secs': 7200,
                    'severity': 'blocking',
                    'workflow_blocked': True,
                    'category': 'design_concern',
                    'agent_role': 'implementer',
                    'attended': True,
                    'threshold_secs': 3600,
                },
            },
        )]
        assert [(s.strand.escalation_id, s.attended) for s in surfaced] == [(esc.id, True)]

    def test_an_unattended_l0_is_surfaced_as_unattended(self, queue: EscalationQueue) -> None:
        _submit(queue, '7001')
        events = _RecordingEventStore()

        (surfaced,) = _run(StaleL0SurfaceSweep(), queue, event_store=events)

        assert surfaced.attended is False
        assert events.events[0][1]['data']['attended'] is False

    def test_each_strand_is_surfaced_once(self, queue: EscalationQueue) -> None:
        _submit(queue, '5189')
        sweep = StaleL0SurfaceSweep()
        events = _RecordingEventStore()
        _run(sweep, queue, event_store=events)

        second = _run(sweep, queue, event_store=events)

        assert second == ()
        assert len(events.events) == 1

    def test_surfacing_leaves_the_record_untouched(self, queue: EscalationQueue) -> None:
        esc = _submit(queue, '5189')
        sweep = StaleL0SurfaceSweep()
        _run(sweep, queue, event_store=_RecordingEventStore())
        _run(sweep, queue, event_store=_RecordingEventStore())

        record = queue.get(esc.id)
        assert record is not None
        assert (record.status, record.level) == ('pending', 0)
        assert [e.id for e in queue.get_pending() if e.level == 0] == [esc.id]

    def test_a_young_l0_is_not_surfaced(self, queue: EscalationQueue) -> None:
        _submit(queue, '5189', seconds_ago=THRESHOLD_SECS - 60)
        events = _RecordingEventStore()

        surfaced = _run(StaleL0SurfaceSweep(), queue, event_store=events)

        assert surfaced == ()
        assert events.events == []

    def test_a_new_strand_is_surfaced_after_an_old_one_resolves(
        self, queue: EscalationQueue,
    ) -> None:
        first = _submit(queue, '5189')
        sweep = StaleL0SurfaceSweep()
        _run(sweep, queue, event_store=_RecordingEventStore())
        queue.resolve(first.id, 'answered', resolved_by='steward')
        second = _submit(queue, '5189')
        events = _RecordingEventStore()

        surfaced = _run(sweep, queue, event_store=events)

        assert [s.strand.escalation_id for s in surfaced] == [second.id]
        assert [e[1]['data']['escalation_id'] for e in events.events] == [second.id]

    def test_no_event_store_still_surfaces(self, queue: EscalationQueue) -> None:
        esc = _submit(queue, '5189')

        surfaced = _run(StaleL0SurfaceSweep(), queue, event_store=None)

        assert [s.strand.escalation_id for s in surfaced] == [esc.id]

    def test_each_surfaced_strand_logs_one_warning(
        self, queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
    ) -> None:
        esc = _submit(queue, '5189')
        sweep = StaleL0SurfaceSweep()

        with caplog.at_level(logging.WARNING, logger='orchestrator.stale_l0_strands'):
            _run(sweep, queue, event_store=None)
            _run(sweep, queue, event_store=None)

        warnings = [
            r.getMessage() for r in caplog.records
            if r.name == 'orchestrator.stale_l0_strands' and r.levelno == logging.WARNING
        ]
        assert len(warnings) == 1
        assert esc.id in warnings[0]
        assert '5189' in warnings[0]


def _surface_l1s(queue: EscalationQueue) -> list[Escalation]:
    return [
        e for e in queue.get_pending()
        if e.level == 1 and e.task_id == STALE_L0_SURFACE_SENTINEL
    ]


def _strand_line(esc: Escalation, *, attended: bool) -> str:
    return (
        f'  - {esc.id} (task {esc.task_id}): pending 7200s, attended={attended}, '
        f'severity=blocking, workflow_blocked=True, category=design_concern, '
        f'agent_role=implementer'
    )


class TestStaleL0SurfaceRecord:
    @pytest.mark.defect('explore:20261220T224439:1')
    def test_an_attended_strand_files_exactly_one_surface_l1_across_passes(
        self, queue: EscalationQueue,
    ) -> None:
        esc = _submit(queue, '5189')
        sweep = StaleL0SurfaceSweep()

        _run(sweep, queue, event_store=None)
        _run(sweep, queue, event_store=None)

        (record,) = _surface_l1s(queue)
        assert record.task_id == STALE_L0_SURFACE_SENTINEL
        assert record.agent_role == STALE_L0_SURFACE_ROLE
        assert record.level == 1
        assert record.severity == 'blocking'
        assert record.category == 'risk_identified'
        assert record.filing_claimant_run_id == FILER
        assert _strand_line(esc, attended=True) in record.detail
        l0 = queue.get(esc.id)
        assert l0 is not None
        assert (l0.status, l0.level) == ('pending', 0)

    def test_a_pass_with_no_new_strand_files_nothing(self, queue: EscalationQueue) -> None:
        _submit(queue, '5189', seconds_ago=THRESHOLD_SECS - 60)

        _run(StaleL0SurfaceSweep(), queue, event_store=None)

        assert _surface_l1s(queue) == []

    def test_one_pass_lists_every_new_strand_in_one_record(
        self, queue: EscalationQueue,
    ) -> None:
        attended = _submit(queue, '5189')
        unattended = _submit(queue, '7001')

        _run(StaleL0SurfaceSweep(), queue, event_store=None)

        (record,) = _surface_l1s(queue)
        assert _strand_line(attended, attended=True) in record.detail
        assert _strand_line(unattended, attended=False) in record.detail

    def test_an_open_earlier_record_does_not_suppress_a_new_strand(
        self, queue: EscalationQueue,
    ) -> None:
        first = _submit(queue, '5189')
        sweep = StaleL0SurfaceSweep()
        _run(sweep, queue, event_store=None)
        second = _submit(queue, '7001')

        _run(sweep, queue, event_store=None)

        records = _surface_l1s(queue)
        assert len(records) == 2
        (r1,) = [r for r in records if first.id in r.detail]
        (r2,) = [r for r in records if second.id in r.detail]
        assert second.id not in r1.detail
        assert first.id not in r2.detail

    def test_a_strand_hidden_for_a_pass_is_not_listed_again(
        self, queue: EscalationQueue,
    ) -> None:
        # A hot-reload of info_l0_router_enabled on and back off hides an info
        # L0 from one pass's strands while it stays pending at level 0.
        esc = _submit(queue, '5189', severity='info')
        sweep = StaleL0SurfaceSweep()

        _run(sweep, queue, event_store=None, router_enabled=False)
        assert _run(sweep, queue, event_store=None, router_enabled=True) == ()
        assert _run(sweep, queue, event_store=None, router_enabled=False) == ()

        (record,) = _surface_l1s(queue)
        assert esc.id in record.detail


class _FirstL1SubmitFails(EscalationQueue):
    """Raises on the first level-1 record it is given; delegates otherwise."""

    def __init__(self, queue_dir: Path) -> None:
        super().__init__(queue_dir)
        self._failed = False

    def submit(self, escalation: Escalation) -> str:
        if escalation.level == 1 and not self._failed:
            self._failed = True
            raise OSError('disk full')
        return super().submit(escalation)


class TestStaleL0SurfaceRecordFailure:
    def test_a_failed_filing_is_retried_on_the_next_pass(
        self, tmp_path: Path, queue: EscalationQueue, caplog: pytest.LogCaptureFixture,
    ) -> None:
        esc = _submit(queue, '5189')
        failing = _FirstL1SubmitFails(tmp_path / 'escalations')
        sweep = StaleL0SurfaceSweep()

        with caplog.at_level(logging.WARNING, logger='orchestrator.stale_l0_strands'):
            _run(sweep, failing, event_store=None)

        assert _surface_l1s(queue) == []
        assert any(
            r.name == 'orchestrator.stale_l0_strands'
            and r.levelno == logging.WARNING
            and r.exc_info is not None
            and esc.id in r.getMessage()
            for r in caplog.records
        )

        _run(sweep, failing, event_store=None)

        (record,) = _surface_l1s(queue)
        assert _strand_line(esc, attended=True) in record.detail
