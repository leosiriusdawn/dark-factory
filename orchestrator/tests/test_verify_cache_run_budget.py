"""When a run stops starting work: the deadline a RunBudget holds, read through an injected clock."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from orchestrator.verify_cache.run_budget import RunBudget

STARTED = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)


def _reading(at: datetime):
    return lambda: at


def test_an_unbounded_budget_is_never_spent_whatever_the_clock_reads() -> None:
    assert RunBudget.unbounded().deadline is None
    far = STARTED + timedelta(days=10_000)
    assert not RunBudget(None, clock=_reading(far)).spent()


def test_a_budget_within_a_bound_ends_at_its_share_of_the_bound() -> None:
    budget = RunBudget.within(STARTED, 28800, share=0.75)
    assert budget.deadline == STARTED + timedelta(seconds=21600)


@pytest.mark.parametrize(
    ('offset', 'spent'),
    [(timedelta(seconds=-1), False), (timedelta(0), True), (timedelta(seconds=1), True)],
    ids=['before-the-deadline', 'at-the-deadline', 'after-the-deadline'],
)
def test_a_budget_is_spent_at_its_deadline_and_after_it(offset: timedelta, spent: bool) -> None:
    deadline = STARTED + timedelta(seconds=75)
    budget = RunBudget.within(STARTED, 100, share=0.75, clock=_reading(deadline + offset))
    assert budget.spent() is spent


@pytest.mark.parametrize('share', [0.0, -0.5, 1.5], ids=['zero', 'negative', 'above-one'])
def test_a_share_outside_zero_to_one_is_refused_naming_it(share: float) -> None:
    with pytest.raises(ValueError, match='share') as refused:
        RunBudget.within(STARTED, 100, share=share)
    assert repr(share) in str(refused.value)


def test_a_share_of_exactly_one_is_the_whole_bound() -> None:
    assert RunBudget.within(STARTED, 100, share=1.0).deadline == STARTED + timedelta(seconds=100)


@pytest.mark.parametrize('bound', [0, -60.0], ids=['zero', 'negative'])
def test_a_bound_that_is_not_positive_is_refused_naming_it(bound: float) -> None:
    with pytest.raises(ValueError, match='bound_secs') as refused:
        RunBudget.within(STARTED, bound, share=0.75)
    assert repr(bound) in str(refused.value)


def test_ran_out_names_the_deadline_and_what_it_came_before() -> None:
    budget = RunBudget.within(STARTED, 100, share=0.75)
    sentence = budget.ran_out('beta of /store/p1 was read')
    assert sentence == (
        f"the run's time budget ran out at {(STARTED + timedelta(seconds=75)).isoformat()} before beta of /store/p1 was read"
    )
