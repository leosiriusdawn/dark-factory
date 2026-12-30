"""The circuit breaker of an agent host (plans/remote-agent-workers-prd.md §4, task γ)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from orchestrator.agent_host_health import (
    BenchEscalated,
    HostFailed,
    HostHealth,
    HostObservation,
    HostRechecked,
    HostSucceeded,
)

_NOW = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
_FAILED = HostFailed(reason='ssh: connect timed out')


def _after(health: HostHealth, *observations: HostObservation) -> HostHealth:
    for observation in observations:
        at = (health.observed_at or _NOW) + timedelta(seconds=1)
        health = health.after(observation, at=at, bench_after=3)
    return health


_NEW = HostHealth(host='laptop')
_BENCHED = _after(_NEW, _FAILED, _FAILED, _FAILED)


def test_a_host_nobody_observed_yet_is_not_benched() -> None:
    assert not _NEW.is_benched
    assert _NEW.observed_at is None


def test_the_third_failure_in_a_row_benches_it() -> None:
    twice = _after(_NEW, _FAILED, _FAILED)
    assert not twice.is_benched
    assert (_BENCHED.is_benched, _BENCHED.failures, _BENCHED.last_failure) == (True, 3, _FAILED.reason)
    assert _BENCHED.benched_at == _BENCHED.observed_at


def test_a_success_in_between_starts_the_count_again() -> None:
    assert not _after(_NEW, _FAILED, _FAILED, HostSucceeded(), _FAILED, _FAILED).is_benched


def test_only_a_passing_recheck_readmits_it() -> None:
    assert _after(_BENCHED, HostSucceeded()).is_benched
    still = _after(_BENCHED, HostRechecked(refusals=('schema drift',)))
    assert still.is_benched
    assert still.last_failure == 'schema drift'
    assert still.benched_at == _BENCHED.benched_at
    readmitted = _after(still, HostRechecked(refusals=()))
    assert (readmitted.is_benched, readmitted.failures) == (False, 0)


def test_a_failed_recheck_of_a_working_host_counts_as_a_failure() -> None:
    refused = HostRechecked(refusals=('disk below its floor', 'no Landlock'))
    once = _after(_NEW, refused)
    assert (once.is_benched, once.failures, once.last_failure) == (False, 1, 'disk below its floor; no Landlock')
    assert _after(once, refused, refused).is_benched


def test_one_bench_asks_for_one_escalation() -> None:
    assert not _after(_NEW, _FAILED, _FAILED).needs_escalation
    assert _BENCHED.needs_escalation
    escalated = _after(_BENCHED, BenchEscalated(escalation_id='esc-1'), _FAILED, HostRechecked(refusals=('skew',)))
    assert (escalated.is_benched, escalated.needs_escalation, escalated.escalation_id) == (True, False, 'esc-1')
    again = _after(escalated, HostRechecked(refusals=()), _FAILED, _FAILED, _FAILED)
    assert again.needs_escalation


def test_a_host_that_is_not_benched_has_no_bench_to_escalate() -> None:
    with pytest.raises(ValueError, match='laptop is not benched'):
        _after(_NEW, BenchEscalated(escalation_id='esc-1'))
