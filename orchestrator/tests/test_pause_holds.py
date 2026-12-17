"""Tests for orchestrator.pause_holds: the scheduler's per-class hold set."""
from __future__ import annotations

from datetime import UTC, datetime

import pytest

from orchestrator.pause_holds import ActiveHolds, PauseHold
from orchestrator.pause_policy import PauseClass

T10 = datetime(2026, 11, 27, 10, 0, tzinfo=UTC)
T11 = datetime(2026, 11, 27, 11, 0, tzinfo=UTC)
T12 = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)


def _hold(cls: PauseClass, at: datetime, reason: str | None = None) -> PauseHold:
    return PauseHold(pause_class=cls, reason=reason or f'{cls.value} reason', held_since=at)


def test_naive_held_since_is_rejected_naming_the_value():
    naive = datetime(2026, 11, 27, 10, 0)
    with pytest.raises(ValueError, match='2026-11-27T10:00:00'):
        PauseHold(pause_class=PauseClass.OPERATOR, reason='r', held_since=naive)


def test_empty_set_is_falsy_and_has_no_oldest():
    holds = ActiveHolds()
    assert not holds
    assert len(holds) == 0
    assert holds.oldest() is None
    assert holds.classes() == ()


def test_with_hold_returns_a_new_set_and_leaves_the_original_unchanged():
    empty = ActiveHolds()
    hold = _hold(PauseClass.OPERATOR, T10)
    held = empty.with_hold(hold)
    assert held is not empty
    assert PauseClass.OPERATOR in held
    assert len(held) == 1
    assert not empty
    assert PauseClass.OPERATOR not in empty


def test_with_hold_keeps_the_first_hold_of_an_already_held_class():
    first = _hold(PauseClass.COST_CEILING, T10, 'first')
    other = _hold(PauseClass.OPERATOR, T11, 'operator')
    holds = ActiveHolds().with_hold(first).with_hold(other)
    again = holds.with_hold(_hold(PauseClass.COST_CEILING, T12, 'second'))
    assert again == holds
    assert again.get(PauseClass.COST_CEILING) == first
    assert again.get(PauseClass.OPERATOR) == other


def test_without_removes_only_that_class():
    holds = (
        ActiveHolds()
        .with_hold(_hold(PauseClass.COST_CEILING, T10))
        .with_hold(_hold(PauseClass.OPERATOR, T11))
    )
    remaining = holds.without(PauseClass.OPERATOR)
    assert remaining.classes() == (PauseClass.COST_CEILING,)
    assert holds.classes() == (PauseClass.COST_CEILING, PauseClass.OPERATOR)


def test_without_an_absent_class_returns_an_equal_set():
    holds = ActiveHolds().with_hold(_hold(PauseClass.OPERATOR, T10))
    assert holds.without(PauseClass.NO_LANDINGS) == holds


def test_membership_and_get_are_by_class():
    hold = _hold(PauseClass.WATCHER_GUARD, T10)
    holds = ActiveHolds().with_hold(hold)
    assert PauseClass.WATCHER_GUARD in holds
    assert PauseClass.OPERATOR not in holds
    assert holds.get(PauseClass.WATCHER_GUARD) == hold
    assert holds.get(PauseClass.OPERATOR) is None


def test_iteration_and_classes_are_oldest_first_whatever_the_insertion_order():
    newest = _hold(PauseClass.OPERATOR, T12)
    oldest = _hold(PauseClass.NO_LANDINGS, T10)
    middle = _hold(PauseClass.COST_CEILING, T11)
    holds = ActiveHolds().with_hold(newest).with_hold(oldest).with_hold(middle)
    assert list(holds) == [oldest, middle, newest]
    assert holds.classes() == (
        PauseClass.NO_LANDINGS, PauseClass.COST_CEILING, PauseClass.OPERATOR,
    )
    assert holds.oldest() == oldest


def test_constructing_with_a_repeated_class_is_rejected_naming_it():
    with pytest.raises(ValueError, match='repeated.*operator'):
        ActiveHolds((_hold(PauseClass.OPERATOR, T10), _hold(PauseClass.OPERATOR, T11)))


def test_constructing_out_of_held_since_order_is_rejected_naming_the_pair():
    with pytest.raises(ValueError, match="out of order.*'operator', 'cost_ceiling'"):
        ActiveHolds((_hold(PauseClass.OPERATOR, T11), _hold(PauseClass.COST_CEILING, T10)))


def test_constructing_with_equal_held_since_is_accepted():
    holds = ActiveHolds((_hold(PauseClass.OPERATOR, T10), _hold(PauseClass.COST_CEILING, T10)))
    assert holds.classes() == (PauseClass.OPERATOR, PauseClass.COST_CEILING)
