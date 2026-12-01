"""Tests for orchestrator.stale_l0_strands: the strand predicate and the surfacing sweep."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _recording_event_store import _RecordingEventStore
from escalation.models import Escalation
from escalation.queue import EscalationQueue

from orchestrator.stale_l0_strands import (
    StaleL0Strand,
    StaleL0SurfaceSweep,
    find_stale_l0_strands,
)

NOW = datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC)
THRESHOLD_SECS = 3600.0


def _escalation(
    esc_id: str,
    *,
    task_id: str = '5189',
    seconds_ago: float = 7200,
    level: int = 0,
    severity: str = 'blocking',
    timestamp: str | None = None,
) -> Escalation:
    return Escalation(
        id=esc_id,
        task_id=task_id,
        agent_role='implementer',
        severity=severity,
        category='design_concern',
        summary='stuck',
        timestamp=timestamp or (NOW - timedelta(seconds=seconds_ago)).isoformat(),
        level=level,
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
) -> Escalation:
    esc = Escalation(
        id=queue.make_id(task_id),
        task_id=task_id,
        agent_role='implementer',
        severity='blocking',
        category='design_concern',
        summary='stuck',
        timestamp=(NOW - timedelta(seconds=seconds_ago)).isoformat(),
        level=0,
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
):
    return sweep.run_pass(
        queue.get_pending(),
        now=NOW,
        threshold_secs=THRESHOLD_SECS,
        router_enabled=True,
        attended=attended,
        event_store=event_store,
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
        assert [e.id for e in queue.get_pending()] == [esc.id]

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
