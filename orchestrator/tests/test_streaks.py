"""Tests for orchestrator.streaks — StreakCounter/StreakRegistry.

StreakCounter is the orchestrator's specialisation of
``shared.streak.KeyedStreaks`` (plans/review-all-s14-shared-leaves-prd.md,
leaf ο, decision 11 / invariant I7).  A counter built with a threshold
reports KeyedStreaks' fire-once ``fired``; one built without a threshold
refuses ``failure()`` and its call site compares ``bump()``'s count with its
own live threshold (task 2124).  On top of the count it layers a cause (a changed
cause ends the run), a first-seen stamp (age) and an escalation mark.

Every test drives the public API only.
"""

from __future__ import annotations

import pytest
from shared.streak import StreakStep

from orchestrator.streaks import StreakCounter, StreakRegistry


class TestStreakCounterCountLayer:
    def test_bump_increments_and_returns_new_count(self) -> None:
        counter = StreakCounter()
        assert counter.bump('a') == 1
        assert counter.bump('a') == 2
        assert counter.bump('a') == 3

    def test_value_defaults_to_zero(self) -> None:
        assert StreakCounter().value('missing') == 0

    def test_value_reads_without_mutating(self) -> None:
        counter = StreakCounter()
        counter.bump('a')
        counter.bump('a')
        assert counter.value('a') == 2
        assert counter.value('a') == 2

    def test_clear_ends_the_run_and_a_later_bump_restarts_at_one(self) -> None:
        counter = StreakCounter()
        counter.bump('a')
        counter.bump('a')
        counter.clear('a')
        assert counter.value('a') == 0
        assert counter.bump('a') == 1

    def test_clear_missing_key_is_a_noop(self) -> None:
        StreakCounter().clear('missing')

    def test_str_and_tuple_keys_are_independent(self) -> None:
        counter = StreakCounter(key_fn=lambda k: k[0] if isinstance(k, tuple) else k)
        assert counter.bump('task-1') == 1
        assert counter.bump(('task-1', 'dep')) == 1
        assert counter.bump(('task-1', 'dep')) == 2
        assert counter.value('task-1') == 1
        assert counter.value(('task-1', 'other')) == 0


class TestStreakCounterFireOnce:
    def test_failure_returns_a_streak_step(self) -> None:
        step = StreakCounter(threshold=3).failure('k')
        assert isinstance(step, StreakStep)
        assert step == StreakStep(count=1, fired=False)

    def test_fires_exactly_at_the_threshold_of_each_run(self) -> None:
        counter = StreakCounter(threshold=3)
        fired = [counter.failure('k').fired for _ in range(6)]
        assert fired == [False, False, True, False, False, False]
        counter.clear('k')
        fired = [counter.failure('k').fired for _ in range(4)]
        assert fired == [False, False, True, False]

    def test_no_threshold_refuses_failure_and_counts_through_bump(self) -> None:
        counter = StreakCounter()
        with pytest.raises(ValueError, match='needs a fixed threshold'):
            counter.failure('k')
        assert counter.value('k') == 0
        assert not counter.holds('k')
        assert [counter.bump('k') for _ in range(3)] == [1, 2, 3]

    def test_bump_is_the_failure_count(self) -> None:
        counter = StreakCounter(threshold=2)
        assert counter.bump('k') == 1
        step = counter.failure('k')
        assert step == StreakStep(count=2, fired=True)


class TestStreakCounterCauseLayer:
    def test_touch_same_cause_increments(self) -> None:
        counter = StreakCounter()
        assert counter.touch('k', cause='a') == 1
        assert counter.touch('k', cause='a') == 2

    def test_changed_cause_restarts_at_one(self) -> None:
        counter = StreakCounter()
        counter.touch('k', cause='a')
        counter.touch('k', cause='a')
        assert counter.touch('k', cause='b') == 1
        assert counter.value('k') == 1

    def test_changed_cause_drops_the_runs_stamp(self) -> None:
        counter = StreakCounter()
        counter.touch('k', cause='a')
        counter.stamp('k', 100.0)
        counter.touch('k', cause='b')
        assert counter.age('k', 150.0) == 0.0
        assert counter.stamp('k', 120.0) == 120.0

    def test_cause_reads_the_last_cause(self) -> None:
        counter = StreakCounter()
        assert counter.cause('k') is None
        counter.touch('k', cause='a')
        assert counter.cause('k') == 'a'
        counter.touch('k', cause='b')
        assert counter.cause('k') == 'b'

    def test_clear_drops_the_cause(self) -> None:
        counter = StreakCounter()
        counter.touch('k', cause='a')
        counter.clear('k')
        assert counter.cause('k') is None
        assert counter.value('k') == 0


class TestStreakCounterFirstSeenLayer:
    def test_stamp_is_idempotent_and_returns_the_first_anchor(self) -> None:
        counter = StreakCounter()
        assert counter.stamp('k', 100.0) == 100.0
        assert counter.stamp('k', 200.0) == 100.0

    def test_age_is_now_minus_anchor(self) -> None:
        counter = StreakCounter()
        counter.stamp('k', 100.0)
        assert counter.age('k', 145.0) == 45.0

    def test_age_is_zero_when_unstamped(self) -> None:
        counter = StreakCounter()
        assert counter.age('k', 145.0) == 0.0
        counter.bump('k')
        assert counter.age('k', 145.0) == 0.0

    def test_stamped_key_with_no_count_is_tracked_at_zero(self) -> None:
        counter = StreakCounter()
        counter.stamp('k', 100.0)
        assert 'k' in counter.tracked()
        assert counter.value('k') == 0

    def test_clear_drops_the_stamp_so_the_next_stamp_re_anchors(self) -> None:
        counter = StreakCounter()
        counter.stamp('k', 100.0)
        counter.clear('k')
        assert 'k' not in counter.tracked()
        assert counter.stamp('k', 300.0) == 300.0


class TestStreakCounterEscalationLayer:
    def test_mark_and_read_escalated(self) -> None:
        counter = StreakCounter()
        assert counter.is_escalated('k') is False
        counter.mark_escalated('k')
        assert counter.is_escalated('k') is True
        assert counter.escalated_keys() == frozenset({'k'})

    def test_clear_discards_the_mark(self) -> None:
        counter = StreakCounter()
        counter.mark_escalated('k')
        counter.clear('k')
        assert counter.is_escalated('k') is False
        assert counter.escalated_keys() == frozenset()


class TestStreakCounterGc:
    def test_gc_drops_every_layer_of_stale_keys_only(self) -> None:
        counter = StreakCounter(key_fn=lambda k: k[0])
        for tid in ('task-1', 'task-2'):
            counter.touch((tid, 'dep'), cause='c')
            counter.stamp((tid, 'dep'), 100.0)
            counter.mark_escalated((tid, 'dep'))
        counter.stamp(('task-1', 'stamp-only'), 100.0)
        counter.gc({'task-1'})
        assert counter.tracked() == frozenset({('task-2', 'dep')})
        assert counter.value(('task-1', 'dep')) == 0
        assert counter.cause(('task-1', 'dep')) is None
        assert counter.age(('task-1', 'dep'), 150.0) == 0.0
        assert not counter.is_escalated(('task-1', 'dep'))
        assert counter.value(('task-2', 'dep')) == 1
        assert counter.cause(('task-2', 'dep')) == 'c'
        assert counter.age(('task-2', 'dep'), 150.0) == 50.0
        assert counter.is_escalated(('task-2', 'dep'))

    def test_tracked_is_a_frozenset_snapshot(self) -> None:
        counter = StreakCounter()
        counter.bump('a')
        snapshot = counter.tracked()
        assert isinstance(snapshot, frozenset)
        counter.bump('b')
        assert snapshot == frozenset({'a'})
        assert counter.tracked() == frozenset({'a', 'b'})

    def test_escalation_only_key_is_tracked(self) -> None:
        counter = StreakCounter()
        counter.mark_escalated('a')
        assert counter.tracked() == frozenset({'a'})

    def test_holds_any_layer_and_drops_on_clear_and_gc(self) -> None:
        counter = StreakCounter()
        counter.bump('count')
        counter.touch('cause', cause='c')
        counter.stamp('stamp', 1.0)
        counter.mark_escalated('mark')
        assert all(counter.holds(k) for k in ('count', 'cause', 'stamp', 'mark'))
        assert not counter.holds('never')
        counter.clear('count')
        counter.gc({'stamp'})
        assert not counter.holds('count')
        assert not counter.holds('stamp')
        assert counter.holds('cause')

    def test_tracked_in_order_is_first_gained_order(self) -> None:
        # Hash order of these strings would not match insertion order on
        # every PYTHONHASHSEED; the index keeps insertion order regardless.
        counter = StreakCounter()
        keys = [f'task-{n}' for n in (9, 3, 7, 1, 5)]
        for key in keys:
            counter.stamp(key, 0.0)
            counter.bump(key)
        assert counter.tracked_in_order() == tuple(keys)
        # A run that ends and restarts moves its key to the end.
        counter.touch('task-3', cause='new')
        counter.touch('task-3', cause='newer')
        counter.gc({'task-7'})
        assert counter.tracked_in_order() == ('task-9', 'task-1', 'task-5', 'task-3')


class TestStreakRegistry:
    @pytest.mark.asyncio
    async def test_gc_sweeps_every_registered_counter(self) -> None:
        registry = StreakRegistry()
        counter_a = StreakCounter()
        counter_b = StreakCounter()
        registry.register('a', counter_a)
        registry.register('b', counter_b)
        counter_a.bump('task-1')
        counter_a.bump('task-2')
        counter_b.bump('task-1')

        await registry.gc({'task-1'})

        assert counter_a.value('task-1') == 0
        assert counter_a.value('task-2') == 1
        assert counter_b.tracked() == frozenset()

    @pytest.mark.asyncio
    async def test_extra_unions_additional_ids_for_the_named_counter_only(self) -> None:
        registry = StreakRegistry()
        starvation = StreakCounter()
        other = StreakCounter()
        registry.register('starvation', starvation)
        registry.register('other', other)
        starvation.mark_escalated('escalated-task')
        other.bump('escalated-task')

        await registry.gc(set(), extra={'starvation': {'escalated-task'}})

        assert not starvation.is_escalated('escalated-task')
        assert other.value('escalated-task') == 1

    @pytest.mark.asyncio
    async def test_overrides_replaces_the_sweep_set_for_the_named_counter_only(self) -> None:
        registry = StreakRegistry()
        counter_a = StreakCounter()
        counter_b = StreakCounter()
        registry.register('a', counter_a)
        registry.register('b', counter_b)
        for counter in (counter_a, counter_b):
            counter.bump('task-1')
            counter.bump('task-2')

        await registry.gc({'task-1', 'task-2'}, overrides={'b': {'task-2'}})

        assert counter_a.tracked() == frozenset()
        assert counter_b.value('task-1') == 1
        assert counter_b.value('task-2') == 0

    @pytest.mark.asyncio
    async def test_empty_override_sweeps_nothing_for_the_named_counter(self) -> None:
        registry = StreakRegistry()
        counter_a = StreakCounter()
        counter_b = StreakCounter()
        registry.register('a', counter_a)
        registry.register('b', counter_b)
        counter_a.bump('task-1')
        counter_b.bump('task-1')

        await registry.gc({'task-1'}, overrides={'b': set()})

        assert counter_a.value('task-1') == 0
        assert counter_b.value('task-1') == 1

    @pytest.mark.asyncio
    async def test_on_gc_awaited_once_per_escalated_key_in_the_sweep_before_clearing(self) -> None:
        registry = StreakRegistry()
        starvation = StreakCounter()
        seen: list[tuple[str, bool]] = []

        async def on_gc(key: str) -> None:
            seen.append((key, starvation.is_escalated(key)))

        registry.register('starvation', starvation, on_gc=on_gc)
        starvation.mark_escalated('task-1')
        starvation.stamp('task-2', 100.0)  # in the sweep, never escalated
        starvation.mark_escalated('task-3')  # escalated, not in the sweep

        await registry.gc({'task-1', 'task-2'})

        assert seen == [('task-1', True)]
        assert starvation.tracked() == frozenset({'task-3'})
        assert starvation.is_escalated('task-3')

    @pytest.mark.asyncio
    async def test_raising_on_gc_is_logged_and_the_sweep_continues(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        registry = StreakRegistry()
        starvation = StreakCounter()
        later = StreakCounter()

        async def on_gc(key: str) -> None:
            raise RuntimeError('boom')

        registry.register('starvation', starvation, on_gc=on_gc)
        registry.register('later', later)
        starvation.mark_escalated('task-1')
        later.bump('task-1')

        with caplog.at_level('WARNING', logger='orchestrator.streaks'):
            await registry.gc({'task-1'})

        assert not starvation.is_escalated('task-1')
        assert later.value('task-1') == 0
        assert any('on_gc callback' in r.getMessage() for r in caplog.records)

    def test_tracked_returns_a_snapshot_per_registered_counter(self) -> None:
        registry = StreakRegistry()
        counter_a = StreakCounter()
        counter_b = StreakCounter()
        registry.register('a', counter_a)
        registry.register('b', counter_b)
        counter_a.bump('task-1')

        assert registry.tracked() == {'a': frozenset({'task-1'}), 'b': frozenset()}
