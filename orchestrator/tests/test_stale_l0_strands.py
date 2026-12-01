"""Tests for orchestrator.stale_l0_strands: the level-0 strand predicate."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from escalation.models import Escalation

from orchestrator.stale_l0_strands import StaleL0Strand, find_stale_l0_strands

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
