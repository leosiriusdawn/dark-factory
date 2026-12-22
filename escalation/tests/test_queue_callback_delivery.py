"""Where and when EscalationQueue delivers its notify and resolve callbacks.

A registrant that passes ``deliver_on=<loop>`` gets every callback ON that
loop: run inline when the firing call is already on the loop's thread, posted
with ``call_soon_threadsafe`` otherwise.  A registrant without ``deliver_on``
gets the callback inline on whatever thread fired it.  A closed loop drops the
delivery loudly and counts it.

Hangs are left to the suite's per-test timeout: no wait here carries a
deadline of its own, so no verdict depends on how fast the host runs.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from pathlib import Path

import pytest
from _escalation_seed import seed_escalation

from escalation.models import Escalation, ResolutionEvent
from escalation.queue import EscalationQueue

pytestmark = pytest.mark.medium


def _record(queue: EscalationQueue, *, level: int = 0) -> Escalation:
    """An UNSUBMITTED record, for the tests whose subject is ``submit`` itself."""
    return Escalation(
        id=queue.make_id('task-1'),
        task_id='task-1',
        agent_role='orchestrator',
        severity='blocking',
        category='design_concern',
        summary='callback delivery record',
        level=level,
        root_cause='seeded',
    )


def _seed(queue: EscalationQueue, *, level: int = 0, members: list[str] | None = None) -> Escalation:
    return seed_escalation(
        queue, level=level, task_id='task-1', agent_role='orchestrator',
        summary='callback delivery record', category='design_concern',
        root_cause='seeded', members=members or [],
    )


def _seed_cluster(queue: EscalationQueue) -> tuple[Escalation, Escalation, Escalation]:
    m1 = _seed(queue, level=1)
    m2 = _seed(queue, level=1)
    l2 = _seed(queue, level=2, members=[m1.id, m2.id])
    return l2, m1, m2


def _in_thread(fn) -> None:
    """Run *fn* on a worker thread and block the calling thread until it ends."""
    errors: list[BaseException] = []

    def target() -> None:
        try:
            fn()
        except BaseException as e:  # surfaced on the calling thread below
            errors.append(e)

    worker = threading.Thread(target=target)
    worker.start()
    worker.join()
    if errors:
        raise errors[0]


class TestDeliveredOnTheLoop:
    """Boundary row 6: a resolve from a worker thread wakes the awaiting coroutine."""

    @pytest.mark.asyncio
    async def test_off_loop_resolve_returns_first_then_the_callback_runs_on_the_loop(
        self, tmp_path: Path,
    ):
        loop = asyncio.get_running_loop()
        loop_ident = threading.get_ident()
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        woke = asyncio.Event()
        ran = threading.Event()
        seen: dict[str, object] = {}

        def on_resolved(event: ResolutionEvent) -> None:
            seen['ident'] = threading.get_ident()
            ran.set()
            woke.set()

        queue.set_resolve_callback(on_resolved, deliver_on=loop)

        def resolve_off_loop() -> None:
            seen['returned'] = queue.resolve(esc.id, 'done')
            seen['ran_at_return'] = ran.is_set()

        # The loop thread is blocked here, so nothing posted to it can run yet.
        _in_thread(resolve_off_loop)

        returned = seen['returned']
        assert isinstance(returned, Escalation) and returned.status == 'resolved'
        assert seen['ran_at_return'] is False, 'the callback ran on the worker thread'
        assert not woke.is_set()

        await woke.wait()

        assert seen['ident'] == loop_ident

    @pytest.mark.asyncio
    async def test_on_loop_resolve_runs_the_callback_inline(self, tmp_path: Path):
        loop = asyncio.get_running_loop()
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        ran: list[str] = []

        def on_resolved(event: ResolutionEvent) -> None:
            ran.append(event.record.id)
            # The callback runs before resolve() returns, so this same-id
            # mutator completes only if resolve() released the per-id lock
            # first: a callback fired inside the lock deadlocks on it.
            queue.patch_resolution_metadata(event.record.id, resolution_turns=1)

        queue.set_resolve_callback(on_resolved, deliver_on=loop)

        queue.resolve(esc.id, 'done')

        assert ran == [esc.id]
        on_disk = queue.get(esc.id)
        assert on_disk is not None and on_disk.resolution_turns == 1

    @pytest.mark.asyncio
    async def test_off_loop_notify_is_delivered_on_the_loop(self, tmp_path: Path):
        loop = asyncio.get_running_loop()
        loop_ident = threading.get_ident()
        queue = EscalationQueue(tmp_path / 'queue')
        woke = asyncio.Event()
        idents: list[int] = []

        def on_notify(record: Escalation) -> None:
            idents.append(threading.get_ident())
            woke.set()

        queue.set_notify_callback(on_notify, deliver_on=loop)

        _in_thread(lambda: queue.submit(_record(queue)))
        assert idents == []

        await woke.wait()

        assert idents == [loop_ident]


class TestCascadeOrder:
    """An L2 and its members arrive on the loop in firing order."""

    @staticmethod
    async def _deliveries(queue: EscalationQueue, fire, expected: int) -> list[ResolutionEvent]:
        loop = asyncio.get_running_loop()
        arrived: list[ResolutionEvent] = []
        done = asyncio.Event()

        def on_resolved(event: ResolutionEvent) -> None:
            arrived.append(event)
            if len(arrived) == expected:
                done.set()

        queue.set_resolve_callback(on_resolved, deliver_on=loop)
        _in_thread(fire)
        await done.wait()
        return arrived

    @pytest.mark.asyncio
    async def test_resolve_cascade_arrives_l2_then_members(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        l2, m1, m2 = _seed_cluster(queue)

        arrived = await self._deliveries(
            queue,
            lambda: queue.resolve(
                l2.id, 'closed', resolved_by='interactive', resolution_class='actionable',
            ),
            3,
        )

        assert [e.record.id for e in arrived] == [l2.id, m1.id, m2.id]
        assert [e.record.resolved_by for e in arrived[1:]] == ['interactive'] * 2
        assert [e.ruling_record_id for e in arrived[1:]] == [l2.id] * 2

    @pytest.mark.asyncio
    async def test_park_cascade_arrives_l2_then_members(self, tmp_path: Path):
        queue = EscalationQueue(tmp_path / 'queue')
        l2, m1, m2 = _seed_cluster(queue)

        arrived = await self._deliveries(queue, lambda: queue.park(l2.id, 'parked'), 3)

        assert [e.record.id for e in arrived] == [l2.id, m1.id, m2.id]
        assert [e.kind for e in arrived] == ['parked'] * 3
        assert [e.record.resolved_by for e in arrived[1:]] == [None] * 2
        assert [e.ruling_record_id for e in arrived[1:]] == [l2.id] * 2


class TestNoLoop:
    """Boundary row 7: no deliver_on, or a closed loop."""

    def test_without_deliver_on_the_callback_runs_inline_on_the_firing_thread(
        self, tmp_path: Path,
    ):
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        seen: dict[str, object] = {}

        def record_ident(event: ResolutionEvent) -> None:
            seen.setdefault('ident', threading.get_ident())
            # Inline, so before resolve() returns: completes only if the
            # per-id lock was released before the callback fired.
            queue.patch_resolution_metadata(event.record.id, resolution_turns=1)

        queue.set_resolve_callback(record_ident)

        def resolve_off_thread() -> None:
            seen['worker'] = threading.get_ident()
            queue.resolve(esc.id, 'done')
            seen['ran_at_return'] = 'ident' in seen

        _in_thread(resolve_off_thread)

        assert seen['ran_at_return'] is True
        assert seen['ident'] == seen['worker']
        on_disk = queue.get(esc.id)
        assert on_disk is not None and on_disk.resolution_turns == 1

    def test_with_no_resolve_callback_no_event_is_built(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
    ):
        """Building an event deep-copies the record, so a queue nobody subscribes to skips it."""
        def refuse(*_args, **_kwargs):
            raise AssertionError('no resolve callback is registered, so no event is built')

        monkeypatch.setattr('escalation.queue.resolution_event', refuse)
        queue = EscalationQueue(tmp_path / 'queue')
        resolved_l2, _, _ = _seed_cluster(queue)
        parked_l2, _, _ = _seed_cluster(queue)

        closed = queue.resolve(resolved_l2.id, 'done', resolution_class='benign')
        parked = queue.park(parked_l2.id, 'parked')
        filed = queue.submit_resolved(_record(queue), 'closed at filing')

        assert closed is not None and closed.status == 'resolved'
        assert parked is not None and parked.status == 'pending'
        assert filed.status == 'resolved'

    def test_a_closed_loop_drops_the_delivery_loudly_and_counts_it(
        self, tmp_path: Path, caplog,
    ):
        closed = asyncio.new_event_loop()
        closed.close()
        queue = EscalationQueue(tmp_path / 'queue')
        first = _seed(queue)
        second = _seed(queue)

        def on_resolved(event: ResolutionEvent) -> None:
            raise AssertionError('a closed loop cannot run a callback')

        queue.set_resolve_callback(on_resolved, deliver_on=closed)

        with caplog.at_level(logging.WARNING):
            returned = queue.resolve(first.id, 'done')

        assert returned is not None and returned.status == 'resolved'
        warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
        assert any(first.id in m and on_resolved.__qualname__ in m for m in warnings), warnings
        assert queue.dropped_callback_deliveries == 1

        queue.resolve(second.id, 'done')

        assert queue.dropped_callback_deliveries == 2


class TestRaisingCallback:
    @pytest.mark.asyncio
    async def test_a_raising_callback_is_logged_and_never_reaches_the_loop(
        self, tmp_path: Path, caplog,
    ):
        loop = asyncio.get_running_loop()
        handled: list[dict] = []
        loop.set_exception_handler(lambda _loop, context: handled.append(context))
        queue = EscalationQueue(tmp_path / 'queue')
        esc = _seed(queue)
        ran = asyncio.Event()

        def on_resolved(event: ResolutionEvent) -> None:
            ran.set()
            raise RuntimeError('callback exploded')

        queue.set_resolve_callback(on_resolved, deliver_on=loop)

        with caplog.at_level(logging.WARNING):
            _in_thread(lambda: queue.resolve(esc.id, 'done'))
            await ran.wait()

        assert handled == []
        warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
        assert any(esc.id in m and 'callback exploded' in m for m in warnings), warnings
