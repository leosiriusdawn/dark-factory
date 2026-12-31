"""The cadence rule of orchestrator.hold_report.HoldReportLimiter."""

from __future__ import annotations

import pytest

from orchestrator.hold_report import HoldReportLimiter

INTERVAL = 100.0


@pytest.fixture
def limiter() -> HoldReportLimiter:
    limiter = HoldReportLimiter()
    assert limiter.due('T', cause='a', now=0.0, interval=INTERVAL)
    return limiter


def test_an_unchanged_cause_is_due_once_per_interval(limiter: HoldReportLimiter):
    due_at = [
        now for now in range(1, 301)
        if limiter.due('T', cause='a', now=float(now), interval=INTERVAL)
    ]
    assert due_at == [100, 200, 300]


def test_a_changed_cause_is_due_at_once_and_restarts_the_interval(limiter: HoldReportLimiter):
    assert limiter.due('T', cause='b', now=60.0, interval=INTERVAL)
    assert not limiter.due('T', cause='b', now=159.0, interval=INTERVAL)
    assert limiter.due('T', cause='b', now=160.0, interval=INTERVAL)


def test_tasks_are_limited_separately(limiter: HoldReportLimiter):
    assert limiter.due('U', cause='a', now=1.0, interval=INTERVAL)


def test_forgetting_makes_only_the_named_tasks_due(limiter: HoldReportLimiter):
    assert limiter.due('U', cause='a', now=0.0, interval=INTERVAL)
    assert limiter.due('V', cause='a', now=0.0, interval=INTERVAL)

    limiter.forget('T', 'U', 'never-held')

    assert limiter.due('T', cause='a', now=1.0, interval=INTERVAL)
    assert limiter.due('U', cause='a', now=1.0, interval=INTERVAL)
    assert not limiter.due('V', cause='a', now=1.0, interval=INTERVAL)
