"""GraphitiBackend.identity_lock / identity_lock_held / identity_locks (tasks 9194, 13035, 13036).

The public hold over GraphitiBackend's in-process lock registry and the
host-wide identity hold behind it: re-entry refusal, child-task inheritance,
bounded waits and the busy holder, canonical keys, sorted multi-group
acquisition, the hold's namespace, foreign_hold, identity_holder and the queue
worker's foreign-hold deferral.

Every lock case runs on the virtual clock and contends in-process only, so a
bounded wait expires only while the loop is idle and never under host load.
The child processes here hold a name for foreign_hold and identity_holder to
see, and wait on nothing; cross-process contention is in
test_identity_lock_cross_process.py.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import json
import logging
import os
from typing import Any

import pytest
from _fm_helpers import identity_lock_held_by_another_task
from _identity_hold_children import holding
from _width_guards import empty_registry_guard
from shared.testing_virtual_clock import virtual_clock_test

from fused_memory.backends import identity_lock
from fused_memory.backends.graphiti_client import GraphitiBackend, IdentityCaller
from fused_memory.backends.identity_holds import (
    Holder,
    default_namespace,
    find_holder,
    hold_name,
    scoped_namespace,
    try_hold,
)
from fused_memory.backends.identity_lock import (
    ForeignHoldDeferred,
    IdentityLockBusy,
    IdentityLockOrder,
    IdentityLockReentry,
)

_HANG_GUARD_S = 5


_VIRTUAL_PROBE_BOUND_S = 0.01


async def _busy_for_another_task(backend: GraphitiBackend, group: str) -> bool:
    """Whether a short bounded identity_lock(group), taken by a task outside every hold, refuses.

    Call it only on the virtual clock, where the bound expires only while the loop is idle.
    """
    async def probe() -> bool:
        try:
            async with backend.identity_lock(group, timeout=_VIRTUAL_PROBE_BOUND_S):
                return False
        except IdentityLockBusy:
            return True

    return await asyncio.create_task(probe(), context=contextvars.Context())


class TestIdentityLock:
    """GraphitiBackend.identity_lock(group_id, *, timeout): the public context
    manager every in-process identity mutator holds (task 9194, C6/D8).

    Every case runs on the virtual clock, so a bounded wait expires only while
    the loop is idle and never under host load. ``asyncio.timeout(_HANG_GUARD_S)``
    wraps each body as a hang guard against a deadlocking implementation.
    """

    @virtual_clock_test
    async def test_the_hold_is_visible_inside_and_gone_after_a_normal_exit(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=None):
                assert backend.identity_lock_held('g1') is True
                assert backend.identity_lock_held('g2') is False
            assert backend.identity_lock_held('g1') is False
            async with backend.identity_lock('g1', timeout=0.01):
                assert backend.identity_lock_held('g1') is True

    @virtual_clock_test
    async def test_the_hold_is_released_when_the_body_raises(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            with pytest.raises(ValueError, match='body failed'):
                async with backend.identity_lock('g1', timeout=None):
                    raise ValueError('body failed')
            assert backend.identity_lock_held('g1') is False
            async with backend.identity_lock('g1', timeout=0.01):
                pass

    @virtual_clock_test
    async def test_re_entry_by_the_holding_task_raises_instead_of_deadlocking(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=None):
                with pytest.raises(IdentityLockReentry) as exc_info:
                    async with backend.identity_lock('g1', timeout=1.0):
                        pass
                assert exc_info.value.group_id == 'g1'
                assert backend.identity_lock_held('g1') is True

    @virtual_clock_test
    async def test_a_child_task_under_the_hold_inherits_it_and_re_entry_raises(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        seen: dict[str, object] = {}

        async def child():
            seen['held'] = backend.identity_lock_held('g1')
            try:
                async with backend.identity_lock('g1', timeout=1.0):
                    seen['error'] = None
            except Exception as exc:
                seen['error'] = exc

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=None):
                await asyncio.gather(child())

        assert seen['held'] is True
        assert isinstance(seen['error'], IdentityLockReentry)

    @virtual_clock_test
    async def test_the_holder_helper_surfaces_its_holders_reentry_instead_of_hanging(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=None):
                with pytest.raises(IdentityLockReentry):
                    async with identity_lock_held_by_another_task(backend, 'g1'):
                        pass

    @virtual_clock_test
    async def test_a_bounded_wait_on_a_held_lock_raises_identity_lock_busy(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with identity_lock_held_by_another_task(backend, 'g1'):
                with pytest.raises(IdentityLockBusy) as exc_info:
                    async with backend.identity_lock('g1', timeout=0.01):
                        pass
            async with backend.identity_lock('g1', timeout=0.01):
                assert backend.identity_lock_held('g1') is True

        busy = exc_info.value
        assert busy.group_id == 'g1'
        assert busy.waited_s == pytest.approx(0.01)
        assert busy.holder_pid == os.getpid()
        assert 'g1' in str(busy)
        assert f'pid {os.getpid()}' in str(busy)
        assert 'durable-queue' not in str(busy)

    @virtual_clock_test
    async def test_both_spellings_of_a_group_name_one_hold(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('know-live', timeout=None):
                assert backend.identity_lock_held('know_live') is True
                with pytest.raises(IdentityLockReentry):
                    async with backend.identity_lock('know_live', timeout=1.0):
                        pass

    @virtual_clock_test
    @pytest.mark.parametrize('bad_timeout', [0, -1.0, True, 'x'])
    async def test_a_timeout_that_is_not_none_or_a_positive_number_is_refused(
        self, mock_config, make_backend, bad_timeout,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            with pytest.raises(ValueError) as exc_info:
                async with backend.identity_lock('g1', timeout=bad_timeout):
                    pass

        assert repr(bad_timeout) in str(exc_info.value)
        assert backend.identity_lock_held('g1') is False

    @virtual_clock_test
    @pytest.mark.parametrize('good_timeout', [None, 0.5])
    async def test_none_and_a_positive_number_are_accepted(
        self, mock_config, make_backend, good_timeout,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=good_timeout):
                assert backend.identity_lock_held('g1') is True


class TestIdentityLocks:
    """GraphitiBackend.identity_locks(group_ids, *, timeout): several groups
    held at once, entered in sorted canonical order (task 9194)."""

    @virtual_clock_test
    async def test_every_named_group_is_held_and_duplicates_are_entered_once(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_locks(['b', 'a', 'b'], timeout=1.0):
                assert backend.identity_lock_held('a') is True
                assert backend.identity_lock_held('b') is True
            assert backend.identity_lock_held('a') is False
            assert backend.identity_lock_held('b') is False

    @virtual_clock_test
    async def test_two_spellings_of_one_group_are_deduped_after_canonicalization(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_locks(['know-live', 'know_live'], timeout=1.0):
                assert backend.identity_lock_held('know_live') is True

    @virtual_clock_test
    async def test_opposite_orders_both_wait_on_the_first_sorted_group(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        inside = {'P': asyncio.Event(), 'Q': asyncio.Event()}

        async def take(label: str, groups: list[str]):
            async with backend.identity_locks(groups, timeout=2.0):
                inside[label].set()

        async with asyncio.timeout(_HANG_GUARD_S):
            async with identity_lock_held_by_another_task(backend, 'a'):
                p = asyncio.create_task(take('P', ['a', 'b']))
                q = asyncio.create_task(take('Q', ['b', 'a']))
                for _ in range(5):
                    await asyncio.sleep(0)
                assert not inside['P'].is_set()
                assert not inside['Q'].is_set()
                async with backend.identity_lock('b', timeout=0.01):
                    pass
            results = await asyncio.gather(p, q, return_exceptions=True)

        assert not any(isinstance(r, IdentityLockBusy) for r in results), results
        assert results == [None, None]
        assert inside['P'].is_set() and inside['Q'].is_set()


class TestHostWideHold:
    """identity_lock also takes the group's host-wide hold, in the backend's namespace."""

    @virtual_clock_test
    async def test_the_host_wide_name_is_held_inside_and_free_after_a_normal_exit(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        name = hold_name(default_namespace(), 'g1')

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=None):
                assert try_hold(name) is None
                holder = find_holder(name)
                assert holder is not None and holder.pid == os.getpid()

        probe = try_hold(name)
        assert probe is not None
        probe.release()

    @virtual_clock_test
    async def test_the_host_wide_name_is_free_after_a_raising_body(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        name = hold_name(default_namespace(), 'g1')

        async with asyncio.timeout(_HANG_GUARD_S):
            with pytest.raises(ValueError, match='body failed'):
                async with backend.identity_lock('g1', timeout=None):
                    raise ValueError('body failed')

        probe = try_hold(name)
        assert probe is not None
        probe.release()

    @virtual_clock_test
    async def test_an_explicit_hold_namespace_names_the_hold(self, mock_config):
        namespace = f'{default_namespace()}-x'
        backend = GraphitiBackend(
            mock_config,
            registered_graph_ids=(),
            width_guard=empty_registry_guard(mock_config),
            hold_namespace=namespace,
        )

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g1', timeout=None):
                assert try_hold(hold_name(namespace, 'g1')) is None
                default_probe = try_hold(hold_name(default_namespace(), 'g1'))
                assert default_probe is not None
                default_probe.release()

    @virtual_clock_test
    async def test_the_default_namespace_is_resolved_at_construction(
        self, mock_config, make_backend,
    ):
        built_under = default_namespace()
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            with scoped_namespace(f'{built_under}-y'):
                async with backend.identity_lock('g1', timeout=None):
                    assert try_hold(hold_name(built_under, 'g1')) is None
                    later_probe = try_hold(hold_name(f'{built_under}-y', 'g1'))
                    assert later_probe is not None
                    later_probe.release()

    @virtual_clock_test
    async def test_the_empty_group_of_legacy_queue_rows_is_held_in_process_only(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('', timeout=None):
                assert backend.identity_lock_held('') is True
                assert await _busy_for_another_task(backend, '') is True

    @virtual_clock_test
    async def test_two_backends_on_one_namespace_share_the_held_set(
        self, mock_config, make_backend,
    ):
        backend_a = make_backend(mock_config)
        backend_b = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend_a.identity_lock('g1', timeout=None):
                assert backend_b.identity_lock_held('g1') is True

    @virtual_clock_test
    async def test_two_backends_on_one_namespace_never_cross_wait(
        self, mock_config, make_backend,
    ):
        backend_a = make_backend(mock_config)
        backend_b = make_backend(mock_config)
        a_held = asyncio.Event()

        async def nests_ascending() -> str:
            async with backend_a.identity_lock('a', timeout=None):
                a_held.set()
                await asyncio.sleep(0.1)
                async with backend_b.identity_lock('b', timeout=1.0):
                    return 'entered'

        async def takes_both() -> str:
            await a_held.wait()
            async with backend_b.identity_locks(['a', 'b'], timeout=None):
                return 'entered'

        async with asyncio.timeout(_HANG_GUARD_S):
            assert await asyncio.gather(nests_ascending(), takes_both()) == ['entered', 'entered']



def _assert_free_host_wide(*groups: str) -> None:
    for group in groups:
        probe = try_hold(hold_name(default_namespace(), group))
        assert probe is not None, group
        probe.release()


class TestOrderCheck:
    """A task holding groups may only take groups that sort above every one it holds."""

    @virtual_clock_test
    async def test_a_lower_group_under_a_hold_raises_and_acquires_nothing(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('b', timeout=None):
                with pytest.raises(IdentityLockOrder) as exc_info:
                    async with backend.identity_lock('a', timeout=1.0):
                        pass
                _assert_free_host_wide('a')
            async with backend.identity_lock('a', timeout=0.01):
                pass

        assert exc_info.value.group_id == 'a'
        assert exc_info.value.held == ('b',)

    @virtual_clock_test
    async def test_ascending_nesting_is_allowed(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('a', timeout=None):
                async with backend.identity_lock('b', timeout=1.0):
                    assert backend.identity_lock_held('a') is True
                    assert backend.identity_lock_held('b') is True

    @virtual_clock_test
    async def test_a_multi_group_request_below_a_hold_raises_and_holds_neither(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('b', timeout=None):
                with pytest.raises(IdentityLockOrder) as exc_info:
                    async with backend.identity_locks(['c', 'a'], timeout=1.0):
                        pass
                assert backend.identity_lock_held('a') is False
                assert backend.identity_lock_held('c') is False
                _assert_free_host_wide('a', 'c')

        assert exc_info.value.group_id == 'a'
        assert exc_info.value.held == ('b',)

    @virtual_clock_test
    async def test_re_entry_wins_over_order(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('b', timeout=None):
                with pytest.raises(IdentityLockReentry) as exc_info:
                    async with backend.identity_locks(['a', 'b'], timeout=1.0):
                        pass

        assert exc_info.value.group_id == 'b'


class TestMultiGroupAcquisition:
    """identity_locks takes every group or none of them, under one deadline."""

    @virtual_clock_test
    async def test_a_busy_later_group_releases_the_earlier_ones(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with identity_lock_held_by_another_task(backend, 'b'):
                with pytest.raises(IdentityLockBusy) as exc_info:
                    async with backend.identity_locks(['a', 'b'], timeout=0.01):
                        pass
                _assert_free_host_wide('a')
                async with backend.identity_lock('a', timeout=0.01):
                    pass

        assert exc_info.value.group_id == 'b'

    @virtual_clock_test
    async def test_an_unbounded_waiter_does_not_sit_on_a_group_while_another_is_held(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        foreign_b = try_hold(hold_name(default_namespace(), 'b'))
        assert foreign_b is not None
        observed: dict[str, bool] = {}

        async def take_both():
            async with backend.identity_locks(['a', 'b'], timeout=None):
                observed['a'] = backend.identity_lock_held('a')
                observed['b'] = backend.identity_lock_held('b')

        async with asyncio.timeout(_HANG_GUARD_S):
            waiter = asyncio.create_task(take_both())
            try:
                for _ in range(3):
                    await asyncio.sleep(1)
                assert not waiter.done()
                _assert_free_host_wide('a')
            finally:
                foreign_b.release()
            await waiter

        assert observed == {'a': True, 'b': True}

    @virtual_clock_test
    async def test_a_path_shaped_group_is_skipped_host_wide(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_locks(['-home-leo-src-x', 'know-live'], timeout=1.0):
                assert try_hold(hold_name(default_namespace(), 'know_live')) is None
                _assert_free_host_wide('-home-leo-src-x')



_BOUND_LEAF = {
    IdentityCaller.INTERACTIVE: 'acquire_timeout_seconds',
    IdentityCaller.MAINTENANCE: 'maintenance_acquire_timeout_seconds',
}
_OVERRUN_PREFIX = 'identity_hold_overrun: '


def _overrun_records(caplog: pytest.LogCaptureFixture) -> list[dict[str, object]]:
    return [
        json.loads(record.getMessage().removeprefix(_OVERRUN_PREFIX))
        for record in caplog.records
        if record.getMessage().startswith(_OVERRUN_PREFIX)
    ]


class TestBoundedIdentityLocks:
    """bounded_identity_locks(group_ids, *, caller): the caller class picks the bound,
    read live from the backend's config on every call."""

    @staticmethod
    async def _refused_after(backend: GraphitiBackend, caller: IdentityCaller) -> float:
        async with identity_lock_held_by_another_task(backend, 'g1'):
            with pytest.raises(IdentityLockBusy) as exc_info:
                async with backend.bounded_identity_locks(['g1'], caller=caller):
                    pass
        return exc_info.value.waited_s

    @virtual_clock_test
    async def test_interactive_refuses_after_the_interactive_bound(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        mock_config.identity_lock.acquire_timeout_seconds = 0.5
        mock_config.identity_lock.maintenance_acquire_timeout_seconds = _HANG_GUARD_S * 2

        async with asyncio.timeout(_HANG_GUARD_S):
            waited = await self._refused_after(backend, IdentityCaller.INTERACTIVE)

        assert waited == pytest.approx(0.5)

    @virtual_clock_test
    async def test_maintenance_refuses_after_the_maintenance_bound(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        mock_config.identity_lock.maintenance_acquire_timeout_seconds = 2.0
        mock_config.identity_lock.acquire_timeout_seconds = _HANG_GUARD_S * 2

        async with asyncio.timeout(_HANG_GUARD_S):
            waited = await self._refused_after(backend, IdentityCaller.MAINTENANCE)

        assert waited == pytest.approx(2.0)

    @virtual_clock_test
    @pytest.mark.parametrize('caller', list(_BOUND_LEAF))
    async def test_the_bound_is_read_live_per_call(self, mock_config, make_backend, caller):
        backend = make_backend(mock_config)
        leaf = _BOUND_LEAF[caller]

        async with asyncio.timeout(_HANG_GUARD_S):
            setattr(mock_config.identity_lock, leaf, 0.25)
            first = await self._refused_after(backend, caller)
            setattr(mock_config.identity_lock, leaf, 0.75)
            second = await self._refused_after(backend, caller)

        assert (first, second) == (pytest.approx(0.25), pytest.approx(0.75))

    @virtual_clock_test
    async def test_the_queue_worker_is_refused_before_anything_is_held(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            with pytest.raises(ValueError, match='queue_worker'):
                async with backend.bounded_identity_locks(['g1'], caller=IdentityCaller.QUEUE_WORKER):
                    pass

        assert backend.identity_lock_held('g1') is False
        assert await _busy_for_another_task(backend, 'g1') is False
        _assert_free_host_wide('g1')

    @virtual_clock_test
    async def test_a_maintenance_hold_over_budget_logs_one_overrun_on_release(
        self, mock_config, make_backend, caplog,
    ):
        backend = make_backend(mock_config)
        mock_config.identity_lock.maintenance_max_hold_seconds = 1.0

        with caplog.at_level(logging.WARNING):
            async with asyncio.timeout(_HANG_GUARD_S):
                async with backend.bounded_identity_locks(['g1'], caller=IdentityCaller.MAINTENANCE):
                    await asyncio.sleep(2.0)

        (overrun,) = _overrun_records(caplog)
        assert overrun['groups'] == ['g1']
        assert isinstance(overrun['held_s'], float) and overrun['held_s'] > 1.0
        assert overrun['max_hold_s'] == 1.0
        assert overrun['pid'] == os.getpid()

    @virtual_clock_test
    @pytest.mark.parametrize(('caller', 'held_s'), [
        (IdentityCaller.MAINTENANCE, 0.5),
        (IdentityCaller.INTERACTIVE, 2.0),
    ])
    async def test_no_overrun_under_budget_or_for_an_interactive_hold(
        self, mock_config, make_backend, caplog, caller, held_s,
    ):
        backend = make_backend(mock_config)
        mock_config.identity_lock.maintenance_max_hold_seconds = 1.0

        with caplog.at_level(logging.WARNING):
            async with asyncio.timeout(_HANG_GUARD_S):
                async with backend.bounded_identity_locks(['g1'], caller=caller):
                    await asyncio.sleep(held_s)

        assert _overrun_records(caplog) == []

    @virtual_clock_test
    async def test_an_overrun_names_the_groups_it_held(self, mock_config, make_backend, caplog):
        backend = make_backend(mock_config)
        mock_config.identity_lock.maintenance_max_hold_seconds = 1.0

        with caplog.at_level(logging.WARNING):
            async with asyncio.timeout(_HANG_GUARD_S):
                async with backend.bounded_identity_locks(
                    ['know-live', '-home-leo-src-x', 'know_live'], caller=IdentityCaller.MAINTENANCE,
                ):
                    await asyncio.sleep(2.0)

        (overrun,) = _overrun_records(caplog)
        assert overrun['groups'] == ['know_live']

    @virtual_clock_test
    async def test_a_caller_outside_the_caller_classes_is_refused_before_anything_is_held(
        self, mock_config, make_backend,
    ):
        untyped_caller_view: Any = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            with pytest.raises(ValueError, match="unknown caller 'nobody'"):
                async with untyped_caller_view.bounded_identity_locks(['g1'], caller='nobody'):
                    pass

        assert untyped_caller_view.identity_lock_held('g1') is False
        _assert_free_host_wide('g1')


class TestForeignHold:
    """foreign_hold(group_id): does another process hold the group host-wide?

    Synchronous and non-blocking; a hold of this process is never foreign.
    """

    @virtual_clock_test
    async def test_a_free_group_is_not_foreign_and_stays_free(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        assert backend.foreign_hold('g1') is False

        _assert_free_host_wide('g1')

    @virtual_clock_test
    async def test_a_hold_of_another_task_in_this_process_is_not_foreign(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            async with identity_lock_held_by_another_task(backend, 'g1'):
                assert backend.foreign_hold('g1') is False
                assert try_hold(hold_name(default_namespace(), 'g1')) is None
                assert await _busy_for_another_task(backend, 'g1') is True

    @pytest.mark.medium
    @pytest.mark.parametrize('asked_as', ['know_live', 'know-live'])
    def test_a_hold_of_another_process_is_foreign_under_either_spelling(
        self, mock_config, make_backend, asked_as,
    ):
        backend = make_backend(mock_config)

        with holding(hold_name(default_namespace(), 'know_live')):
            assert backend.foreign_hold(asked_as) is True

    @pytest.mark.medium
    def test_the_holder_of_another_processs_hold_is_named(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        with holding(hold_name(default_namespace(), 'know_live')) as child:
            holder = backend.identity_holder('know-live')

        assert isinstance(holder, Holder)
        assert holder.pid == child.pid
        assert isinstance(holder.state, str) and holder.state

    def test_a_free_group_has_no_holder(self, mock_config, make_backend):
        backend = make_backend(mock_config)

        assert backend.identity_holder('g1') is None


class TestForeignHoldDeferral:
    """identity_lock(..., defer_foreign_after=w): the durable-queue worker's bound on
    the host-wide half only (task 13036, PRD γ D3).  Another process's hold that
    outlasts w raises ForeignHoldDeferred; an in-process wait stays unbounded."""

    @virtual_clock_test
    async def test_a_foreign_hold_past_the_window_defers_and_holds_nothing(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        loop = asyncio.get_running_loop()
        elsewhere = try_hold(hold_name(default_namespace(), 'g'))
        assert elsewhere is not None

        async with asyncio.timeout(_HANG_GUARD_S):
            started = loop.time()
            with pytest.raises(ForeignHoldDeferred) as exc_info:
                async with backend.identity_lock('g', timeout=None, defer_foreign_after=1.0):
                    pass
            elapsed = loop.time() - started
            assert backend.identity_lock_held('g') is False
            elsewhere.release()
            assert await _busy_for_another_task(backend, 'g') is False

        deferred = exc_info.value
        assert deferred.group_id == 'g'
        assert deferred.window_s == 1.0
        assert elapsed == pytest.approx(1.0)
        assert "'g'" in str(deferred)

    @virtual_clock_test
    async def test_a_foreign_hold_released_inside_the_window_lets_the_body_run(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        loop = asyncio.get_running_loop()
        elsewhere = try_hold(hold_name(default_namespace(), 'g'))
        assert elsewhere is not None
        loop.call_later(0.5, elsewhere.release)
        ran = False

        async with asyncio.timeout(_HANG_GUARD_S):
            async with backend.identity_lock('g', timeout=None, defer_foreign_after=1.0):
                ran = True

        assert ran is True

    @virtual_clock_test
    async def test_an_in_process_wait_outlasting_the_window_is_not_deferred(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)
        loop = asyncio.get_running_loop()

        async def take() -> float:
            async with backend.identity_lock('g', timeout=None, defer_foreign_after=1.0):
                return loop.time()

        async with asyncio.timeout(_HANG_GUARD_S):
            started = loop.time()
            async with identity_lock_held_by_another_task(backend, 'g'):
                waiter = asyncio.create_task(take())
                await asyncio.sleep(3.0)
            acquired_at = await waiter

        assert acquired_at - started >= 3.0

    @virtual_clock_test
    @pytest.mark.parametrize('bad_window', [0, -1, True, 'x'])
    async def test_a_window_that_is_not_none_or_a_positive_number_is_refused(
        self, mock_config, make_backend, bad_window,
    ):
        backend = make_backend(mock_config)

        async with asyncio.timeout(_HANG_GUARD_S):
            with pytest.raises(ValueError, match='defer_foreign_after') as exc_info:
                async with backend.identity_lock('g', timeout=None, defer_foreign_after=bad_window):
                    pass
            assert backend.identity_lock_held('g') is False
            assert await _busy_for_another_task(backend, 'g') is False

        assert repr(bad_window) in str(exc_info.value)
        _assert_free_host_wide('g')

    @virtual_clock_test
    async def test_the_empty_group_has_no_host_wide_name_to_hold_or_name(
        self, mock_config, make_backend,
    ):
        backend = make_backend(mock_config)

        assert backend.foreign_hold('') is False
        assert backend.identity_holder('') is None


_FOREIGN_WAIT_PREFIX = 'identity_hold_foreign_wait: '


def _foreign_wait_records(caplog: pytest.LogCaptureFixture) -> list[dict[str, object]]:
    return [
        json.loads(record.getMessage().removeprefix(_FOREIGN_WAIT_PREFIX))
        for record in caplog.records
        if record.getMessage().startswith(_FOREIGN_WAIT_PREFIX)
    ]


class TestForeignWaitLog:
    """An acquisition that finds a name held elsewhere logs it once, whatever its poll count."""

    @virtual_clock_test
    async def test_a_contended_wait_logs_one_foreign_wait(
        self, mock_config, make_backend, caplog,
    ):
        backend = make_backend(mock_config)
        name = hold_name(default_namespace(), 'g')
        elsewhere = try_hold(name)
        assert elsewhere is not None

        async def take() -> None:
            async with backend.identity_lock('g', timeout=None):
                pass

        with caplog.at_level(logging.INFO, logger='fused_memory.backends.identity_lock'):
            async with asyncio.timeout(_HANG_GUARD_S):
                waiter = asyncio.create_task(take())
                for _ in range(3):
                    await asyncio.sleep(1)
                elsewhere.release()
                await waiter

        assert _foreign_wait_records(caplog) == [{
            'group': 'g', 'name': name, 'namespace': default_namespace(), 'pid': os.getpid(),
        }]

    @virtual_clock_test
    async def test_an_uncontended_acquisition_logs_none(
        self, mock_config, make_backend, caplog,
    ):
        backend = make_backend(mock_config)

        with caplog.at_level(logging.INFO, logger='fused_memory.backends.identity_lock'):
            async with asyncio.timeout(_HANG_GUARD_S):
                async with backend.identity_lock('g', timeout=None):
                    pass

        assert _foreign_wait_records(caplog) == []


_HANDOFF_ROUNDS = 50


def _host_wide_only(group: str) -> contextlib.AbstractAsyncContextManager[None]:
    """hold_groups as another process meets it: a private in-process lock per call."""
    return identity_lock.hold_groups(
        default_namespace(), [group], lock_for=lambda _group: asyncio.Lock(), timeout=None,
    )


class TestHandoffGap:
    """identity_lock.HANDOFF_GAP_S: how long a releaser that takes the same groups
    again stays out, so a waiter polling the host-wide holds gets in."""

    @virtual_clock_test
    async def test_a_releaser_that_stays_out_the_handoff_gap_lets_a_host_wide_waiter_in(self):
        loop = asyncio.get_running_loop()
        events: list[tuple[str, int]] = []
        released_at: dict[int, float] = {}
        entered_at: dict[int, float] = {}

        async def wait_then_enter(round_: int) -> None:
            async with _host_wide_only('g'):
                entered_at[round_] = loop.time()
                events.append(('waiter entered', round_))

        async def hold_release_and_stay_out() -> list[asyncio.Task[None]]:
            waiters = []
            for round_ in range(_HANDOFF_ROUNDS):
                async with _host_wide_only('g'):
                    events.append(('holder held', round_))
                    waiters.append(asyncio.create_task(
                        wait_then_enter(round_), context=contextvars.Context(),
                    ))
                    await asyncio.sleep(0.0031 * (1 + round_ % 10))
                released_at[round_] = loop.time()
                await asyncio.sleep(identity_lock.HANDOFF_GAP_S)
            return waiters

        async with asyncio.timeout(_HANG_GUARD_S):
            await asyncio.gather(*await hold_release_and_stay_out())

        assert events == [
            event
            for round_ in range(_HANDOFF_ROUNDS)
            for event in (('holder held', round_), ('waiter entered', round_))
        ]
        assert all(
            released_at[r] < entered_at[r] < released_at[r] + identity_lock.HANDOFF_GAP_S
            for r in range(_HANDOFF_ROUNDS)
        )
