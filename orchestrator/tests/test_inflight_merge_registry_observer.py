"""InFlightMergeRegistry reports when a branch's entry opens and closes.

``plans/start-on-queued-work-prd.md`` section 5.2: a live merge request seals
its task's attempt, and an answered one ends or reopens it.  The registry's
observer is how the attempt register hears of both.
"""

from __future__ import annotations

import asyncio

import pytest

from orchestrator.merge_lane.types import InFlightMergeRegistry, WaiterRecord


pytestmark = pytest.mark.asyncio


class RecordingObserver:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def entry_opened(self, task_id: str) -> None:
        self.calls.append(('opened', task_id))

    def entry_closed(self, task_id: str) -> None:
        self.calls.append(('closed', task_id))


def _registry() -> tuple[InFlightMergeRegistry, RecordingObserver]:
    observer = RecordingObserver()
    return InFlightMergeRegistry(observer=observer), observer


async def _settle() -> None:
    await asyncio.sleep(0)
    await asyncio.sleep(0)


async def test_a_successful_acquire_reports_opened_once():
    registry, observer = _registry()
    future = asyncio.get_running_loop().create_future()

    assert registry.acquire('S', 'S', future)

    assert observer.calls == [('opened', 'S')]
    future.cancel()
    await _settle()


async def test_an_acquire_on_a_busy_branch_reports_nothing():
    registry, observer = _registry()
    loop = asyncio.get_running_loop()
    first, second = loop.create_future(), loop.create_future()
    registry.acquire('S', 'S', first)
    observer.calls.clear()

    assert not registry.acquire('S', 'S', second)

    assert observer.calls == []
    first.cancel()
    await _settle()


async def test_resolving_failing_or_cancelling_the_primary_reports_closed_once_after_the_loop_turn():
    registry, observer = _registry()
    loop = asyncio.get_running_loop()
    futures = {'ok': loop.create_future(), 'failed': loop.create_future(), 'cancelled': loop.create_future()}
    for task_id, future in futures.items():
        registry.acquire(task_id, task_id, future)
    observer.calls.clear()

    futures['ok'].set_result(True)
    futures['failed'].set_exception(RuntimeError('merge failed'))
    futures['cancelled'].cancel()
    assert observer.calls == []
    await _settle()

    assert sorted(observer.calls) == [('closed', 'cancelled'), ('closed', 'failed'), ('closed', 'ok')]
    futures['failed'].exception()


async def test_detaching_the_last_waiter_reports_closed():
    registry, observer = _registry()
    future = asyncio.get_running_loop().create_future()
    registry.acquire('S', 'S', future, request_id='mr-1')
    observer.calls.clear()

    assert registry.detach('S', 'mr-1') == 0
    await _settle()

    assert observer.calls == [('closed', 'S')]


async def test_an_explicit_release_of_a_live_entry_reports_closed_and_a_free_branch_reports_nothing():
    registry, observer = _registry()
    future = asyncio.get_running_loop().create_future()
    registry.acquire('S', 'S', future)
    observer.calls.clear()

    registry.release('S')
    registry.release('free')

    assert observer.calls == [('closed', 'S')]
    future.cancel()
    await _settle()
    assert observer.calls == [('closed', 'S')]


async def test_a_stale_reap_reports_closed_then_opened_and_the_stale_callback_reports_nothing():
    registry, observer = _registry()
    loop = asyncio.get_running_loop()
    stale, fresh = loop.create_future(), loop.create_future()
    registry.acquire('S', 'S', stale)
    observer.calls.clear()

    registry.release('S', detach_waiters=True)
    assert registry.acquire('S', 'S', fresh)
    await _settle()

    assert observer.calls == [('closed', 'S'), ('opened', 'S')]
    assert registry.is_inflight('S')
    fresh.cancel()
    await _settle()


async def test_an_observer_that_raises_never_fails_the_registry():
    class Raising:
        def entry_opened(self, task_id: str) -> None:
            raise RuntimeError('opened')

        def entry_closed(self, task_id: str) -> None:
            raise RuntimeError('closed')

    registry = InFlightMergeRegistry(observer=Raising())
    future = asyncio.get_running_loop().create_future()

    assert registry.acquire('S', 'S', future)
    registry.release('S')
    assert not registry.is_inflight('S')
    future.cancel()
    await _settle()


async def test_a_registry_without_an_observer_behaves_as_before():
    registry = InFlightMergeRegistry()
    loop = asyncio.get_running_loop()
    future, peer = loop.create_future(), loop.create_future()

    assert registry.acquire('S', 'S', future, request_id='mr-1')
    assert registry.attach('S', WaiterRecord(request_id='mr-2', future=peer, source='mcp', submitted_tip=None))
    future.set_result(True)
    await _settle()

    assert not registry.is_inflight('S')
    assert peer.result() is True
