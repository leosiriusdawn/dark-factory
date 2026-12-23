"""The passed-over counter in orchestrator.passed_over and its stride rule.

``PassedOverCounter`` counts, per task, the dispatch scans that moved past it
to dispatch a lower-ranked candidate
(plans/scheduler-dispatch-scoring-and-lock-layer-prd.md C8).
``record_scan`` returns the passes whose new count is a multiple of the
stride: those are the ones the scheduler emits an event for.
"""

from __future__ import annotations

import pytest

from orchestrator.passed_over import PassedOverCounter, PassOver


def test_each_id_counts_once_per_scan_and_crossings_carry_the_callers_rank():
    counter = PassedOverCounter()

    first = counter.record_scan([(1, 'A'), (3, 'B')], stride=2)
    second = counter.record_scan([(1, 'A'), (3, 'B')], stride=2)

    assert first == (), 'count 1 is not a multiple of stride 2'
    assert second == (
        PassOver(task_id='A', rank=1, count=2),
        PassOver(task_id='B', rank=3, count=2),
    ), 'rank is the rank the caller passed, not the position in the list'
    assert counter.snapshot() == {'A': 2, 'B': 2}


def test_a_stride_of_one_returns_every_pass():
    counter = PassedOverCounter()

    first = counter.record_scan([(2, 'A'), (5, 'B')], stride=1)
    second = counter.record_scan([(4, 'A')], stride=1)

    assert first == (
        PassOver(task_id='A', rank=2, count=1),
        PassOver(task_id='B', rank=5, count=1),
    )
    assert second == (PassOver(task_id='A', rank=4, count=2),)
    assert counter.snapshot() == {'A': 2, 'B': 1}, 'unscanned B must stay at 1'


def test_an_empty_scan_changes_nothing():
    counter = PassedOverCounter()
    counter.record_scan([(1, 'A')], stride=1)

    assert counter.record_scan([], stride=1) == ()
    assert counter.snapshot() == {'A': 1}


def test_forget_drops_only_the_named_tasks():
    counter = PassedOverCounter()
    counter.record_scan([(1, 'A'), (2, 'B')], stride=5)

    counter.forget(['A'])
    counter.forget(['never-seen'])

    assert counter.snapshot() == {'B': 1}
    assert counter.tracked() == frozenset({'B'})


def test_retain_keeps_only_the_named_tasks():
    counter = PassedOverCounter()
    counter.record_scan([(1, 'A'), (2, 'B'), (3, 'C')], stride=5)

    counter.retain(iter(['B', 'never-seen']))

    assert counter.snapshot() == {'B': 1}, 'a one-shot iterable is enough, and an uncounted id adds no count'


def test_tracked_names_every_counted_task():
    counter = PassedOverCounter()
    counter.record_scan([(1, 'A'), (2, 'B')], stride=5)

    assert counter.tracked() == frozenset({'A', 'B'})


def test_snapshot_is_a_copy():
    counter = PassedOverCounter()
    counter.record_scan([(1, 'A')], stride=5)

    counter.snapshot()['A'] = 99

    assert counter.snapshot() == {'A': 1}, 'mutating a snapshot leaked into the counter'


@pytest.mark.parametrize('stride', [0, -1])
def test_a_stride_below_one_is_refused_before_any_count_moves(stride):
    counter = PassedOverCounter()
    counter.record_scan([(1, 'A')], stride=1)

    with pytest.raises(ValueError, match=f'got {stride}'):
        counter.record_scan([(1, 'A'), (2, 'B')], stride=stride)

    assert counter.snapshot() == {'A': 1}, 'a refused scan must not move any count'
