"""Cancellation/shutdown semantics of ``_verifier_loop``'s persistent getter — task 4306.

Fences the FINALIZE-HEAD "Reuse the persistent getter" branch
(``_verifier_loop``, ``orchestrator/src/orchestrator/merge_queue.py``) against
its recovery clause absorbing a cancellation aimed at the loop task itself:

* A bare ``task.cancel()`` -- the exact teardown primitive
  ``SpeculativeMergeWorker.run()`` applies to ``_verifier_task`` on both its
  ``except BaseException`` and ``finally`` arms -- must terminate a
  ``_verifier_loop`` parked on a reused persistent getter, and the
  ``CancelledError`` must actually propagate (``task.cancelled()`` is True)
  rather than be converted into a normal return.
* A getter-ONLY cancel (``stop()``'s ordering-race shape, where the loop task
  itself is untouched) must still be recovered from, losing no queue item --
  the original intent of that recovery clause.
* Neither a raw cancel of ``SpeculativeMergeWorker.run()`` itself nor its
  return on the supervisor's terminal halt, mid-verify, may leave a task of
  the lane running: no in-flight verify, no inner verify (and with it no git
  subprocess), and no persistent getter -- task 12348. On the terminal halt
  the culprit-scan queue is stopped last, after the in-flight verifies are
  ended, so a scan's slow teardown holds nothing else up -- task 13663.

Deliberately separate from ``test_merge_queue_dispatch_fill_redispatch.py``,
whose own docstring disclaims cancellation semantics ("These tests fence the
DISPATCH-FILL predicate"); this module consumes that module's harness by
import only.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable

import pytest
from _merge_lane_fakes import FakeVerifier, GatedAdvanceGitOps, delegates_to, hangs_until
from _merge_worker_drive import make_merge_request, make_real_merge_item
from _orch_helpers import MERGE_GATE_BARRIER_TIMEOUT, MERGE_RESULT_TIMEOUT, wait_responsive

# Reuse the γ multi-host test harness (established cross-test-module import
# pattern -- orchestrator/tests/ has no __init__.py; precedent:
# test_merge_queue_dispatch_fill_redispatch.py:34-46) -- single source of
# truth for the fixtures/fakes, zero churn to the landed γ test file.
from test_merge_queue_concurrent_verify import (
    _inject_two_host_allocator,
    _make_fake_remote,
)
from test_merge_queue_concurrent_verify import config as config
from test_merge_queue_concurrent_verify import git_config as git_config
from test_merge_queue_concurrent_verify import git_ops as git_ops
from test_merge_queue_concurrent_verify import git_repo as git_repo
from test_merge_queue_dispatch_fill_redispatch import (
    _drive_fill,
    _running_lane,
    _teardown_fill_drive,
)

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.culprit_scan import ScanInput, TreeRun
from orchestrator.merge_lane.worker import (
    MERGE_WORKER_SHUTDOWN_REASON,
    ItemLifecycleState,
    MergeRequest,
    SpeculativeMergeWorker,
)
from orchestrator.verify import VerifyResult

pytestmark = pytest.mark.medium

# The acceptance criterion for a raw cancel of the bare ``_verifier_loop`` task
# is "completes within a SHORT bound": that cancel is purely in-process, so a
# hang must surface as a readable diagnostic long before the per-test cap.
# Deliberately much tighter than MERGE_RESULT_TIMEOUT (used only for "wait for
# a real event"). Not for a join of run(): its exit ends the in-flight verifies,
# which spawns real git (see _cancel_run).
_CANCEL_TERMINATION_TIMEOUT = 5.0

# Bound on the poll loops that wait for a purely in-process loop state
# transition (getter launched / loop parked on the reused getter). These need
# only a few event-loop turns; a generous ceiling keeps a slow CI box from
# flaking without ever approaching the per-test cap.
_STATE_POLL_TIMEOUT = 10.0
_STATE_POLL_INTERVAL = 0.01


async def _poll_until(predicate, timeout: float = _STATE_POLL_TIMEOUT) -> bool:
    """Poll *predicate* every ``_STATE_POLL_INTERVAL`` up to *timeout* seconds.

    Returns True as soon as it holds, False if the bound expires. Bounded by
    construction so a RED run reports a diagnostic instead of hanging until
    the suite's thread-method timeout ``os._exit()``s the worker.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if predicate():
            return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(_STATE_POLL_INTERVAL)


async def _hang_safe_teardown(
    drive,
    task: asyncio.Task,  # type: ignore[type-arg]
    worker: SpeculativeMergeWorker,
) -> None:
    """Force a possibly-hung ``_verifier_loop`` task down, for the RED path.

    Deliberately NOT ``_teardown_fill_drive``: on the RED path the loop has
    already absorbed one cancellation, so a single cancel+gather would itself
    block forever. Release every gated verify, run ``stop()``'s complete
    protocol, then cancel repeatedly -- a SECOND cancel does terminate the
    loop, because it interrupts the fresh ``get()`` the swallowed cancel
    re-parked on. Finally clear any surviving ``_pending_verifier_get`` (idiom
    copied from ``_teardown_fill_drive``) so no dangling task is left for
    ``timeout_method = "thread"`` to ``os._exit()`` on.
    """
    drive.gate.set()
    # Exception, not BaseException: never swallow a CancelledError aimed at the
    # enclosing test task -- only absorb worker.stop()'s own failures.
    with contextlib.suppress(Exception):
        await worker.stop()
    for _ in range(5):
        if task.done():
            break
        task.cancel()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                asyncio.shield(asyncio.gather(task, return_exceptions=True)),
                timeout=2.0,
            )
    if worker._pending_verifier_get is not None:
        pending = worker._pending_verifier_get
        pending.cancel()
        await asyncio.gather(pending, return_exceptions=True)


# ---------------------------------------------------------------------------
# step-1: primary repro -- a bare task.cancel() must terminate the loop
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRawCancelTerminatesParkedVerifierLoop:
    """A bare ``task.cancel()`` must terminate a ``_verifier_loop`` parked on a
    reused persistent getter -- task 4306.

    This is the exact teardown primitive ``SpeculativeMergeWorker.run()``
    applies to ``_verifier_task`` (raw ``cancel()`` + ``gather()``, on both its
    ``except BaseException`` and ``finally`` arms), so the state pinned here is
    production-reachable, not merely test-reachable.
    """

    async def test_bare_cancel_of_loop_reusing_persistent_getter_terminates(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        """Park the loop on the FINALIZE-HEAD getter-reuse branch, then cancel it.

        Steady state built here (the esc-1735-5 multi-host fill-ahead shape,
        normal on a 2-host configuration):

          1. one queued item is dispatched; a host stays free, so the
             DISPATCH-FILL QueueEmpty branch launches the PERSISTENT
             ``_pending_verifier_get`` and parks in the fill-ahead race;
          2. releasing the gate hands that race to the verify, so FINALIZE-HEAD
             finalizes the head and the getter survives;
          3. the next iteration finds the redispatch park empty, the pending getter
             not done and ``_inflight`` now empty -- so it falls through to
             FINALIZE-HEAD's ``else:`` and awaits the REUSED getter.

        Cancelling the loop task then delivers ``CancelledError`` through that
        transitively-cancelled getter.
        """
        worker = SpeculativeMergeWorker(git_ops, asyncio.Queue())
        allocator = _inject_two_host_allocator(worker, _make_fake_remote('laptop'))
        assert allocator.free_host_count(policy='prefer_remote') == 2, 'precondition: two free hosts'

        drive = _drive_fill(worker, allocator)

        item = make_real_merge_item(git_ops, config, 'rawcancel-a', 'aaa')
        # Pre-register at the item's TRUE parked state so _note_transition's
        # AWAITING_VERIFY -> DISPATCHING hop finds a registered request_id and
        # files no spurious L1 illegal_lifecycle_transition escalation (task
        # 2169 registry).
        worker._register_item(item, initial=ItemLifecycleState.AWAITING_VERIFY)
        # QUEUE-sourced, NOT the redispatch park: the getter-reuse branch only ever
        # harvests from _verifier_queue.
        await worker._verifier_queue.put(item)

        task = asyncio.ensure_future(worker._verifier_loop())
        # _assert_single_writer is live (ORCH_DEBUG_ASSERTS=1, conftest.py)
        # and self._running is True from construction -- the loop's first
        # _inflight_append would otherwise raise on the "wrong" owner task.
        worker._verifier_task = task

        try:
            await asyncio.wait_for(drive.first_dispatched.wait(), timeout=MERGE_RESULT_TIMEOUT)
        except TimeoutError:
            await _hang_safe_teardown(drive, task, worker)
            pytest.fail(
                'the queued item was never dispatched within '
                f'{MERGE_RESULT_TIMEOUT}s -- the parked-persistent-getter '
                'steady state this test is about was never reached.'
            )

        launched = await _poll_until(lambda: worker._pending_verifier_get is not None)
        if not launched:
            await _hang_safe_teardown(drive, task, worker)
            pytest.fail(
                '_pending_verifier_get stayed None after the first dispatch: '
                'the DISPATCH-FILL QueueEmpty fill-ahead race never launched '
                'the persistent getter, so the FINALIZE-HEAD getter-reuse '
                'branch under test is unreachable in this run.'
            )

        # Hand the fill-ahead race to the verify: it completes, the getter
        # survives, and FINALIZE-HEAD finalizes the head.
        drive.gate.set()
        try:
            await wait_responsive(
                item.request.result,
                label=(
                    "the head item's result Future after its gated verify "
                    'completed -- FINALIZE-HEAD was never reached'
                ),
            )
        except pytest.fail.Exception:
            await _hang_safe_teardown(drive, task, worker)
            raise

        parked = await _poll_until(
            lambda: worker._pending_verifier_get is None and not task.done()
        )
        if not parked:
            await _hang_safe_teardown(drive, task, worker)
            pytest.fail(
                'the loop never reached the parked-on-reused-getter signature '
                '(_pending_verifier_get is None AND the loop task is still '
                'running): _pending_verifier_get='
                f'{worker._pending_verifier_get!r}, task.done()={task.done()}. '
                'The FINALIZE-HEAD "Reuse the persistent getter" branch reads '
                'and nulls that attribute with no await in between, so this '
                'signature is what "parked on the reused getter" looks like.'
            )

        # run()'s exact teardown shape: raw cancel() + gather(). asyncio.shield
        # keeps wait_for's timeout from re-cancelling the gather -- a second
        # cancel WOULD terminate the loop (it interrupts the fresh get()), and
        # would therefore mask the very hang under test.
        task.cancel()
        timed_out = False
        try:
            await asyncio.wait_for(
                asyncio.shield(asyncio.gather(task, return_exceptions=True)),
                timeout=_CANCEL_TERMINATION_TIMEOUT,
            )
        except TimeoutError:
            timed_out = True

        if timed_out:
            await _hang_safe_teardown(drive, task, worker)
            pytest.fail(
                'a bare task.cancel() did not terminate _verifier_loop within '
                f'{_CANCEL_TERMINATION_TIMEOUT}s while it was parked on the '
                'reused persistent getter. The recovery clause at '
                "merge_queue.py's \"Getter was cancelled (stop() ordering "
                'race)" comment absorbed the loop task\'s OWN cancellation -- '
                'it arrived through the transitively-cancelled getter, was '
                'caught, and the clause re-parked the loop on a fresh, '
                'uncancelled _verifier_queue.get(). So run()\'s cancel() + '
                'gather() shutdown never returns and the merge worker hangs '
                'on teardown.'
            )

        assert task.cancelled(), (
            'the loop task terminated but was not CANCELLED: the '
            'CancelledError was converted into a normal return instead of '
            'propagating. run()\'s gather() depends on the cancellation '
            'actually propagating, and a task that swallows a pending cancel '
            'request must not be reported as a clean completion. '
            f'task.done()={task.done()}, exception='
            f'{task.exception() if task.done() and not task.cancelled() else None!r}'
        )

        # The gate was never released for a second dispatch and stop() was
        # never run, so clear any residue the loop left behind.
        if worker._pending_verifier_get is not None:
            pending = worker._pending_verifier_get
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)


# ---------------------------------------------------------------------------
# step-3: getter-only-cancel preservation fence (NOT a RED/GREEN pair)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestGetterOnlyCancelPreservesQueueItems:
    """A cancel aimed at ``_pending_verifier_get`` ALONE must still be recovered
    from, losing no queue item -- task 4306.

    **NOT a RED/GREEN pair.** This test is green both before and after the
    task-4306 fix, by design (same shape as the task-3276 module's
    ``TestCascadeAntiDeadlockPreserved``). It is a permanent preservation
    fence: it pins the "no queue item is lost" intent the recovery clause was
    originally written for, and is what proves the new
    ``current_task().cancelling() > 0`` discriminator does not OVER-trigger and
    turn a getter-only cancel into loop death. A reviewer seeing it pass on
    unfixed code is seeing the intended behaviour, not a broken RED.
    """

    async def test_getter_only_cancel_recovers_and_loses_no_item(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        """Cancel ONLY the captured getter; the loop must survive and keep working.

        Same parked-on-reused-getter steady state as the raw-cancel test, but
        the getter is captured into a local BEFORE the loop nulls the
        attribute -- once the loop has parked on it, that local reference is
        the only way a test can reach it. Cancelling it is exactly the shape
        stop()'s ordering race would produce: the loop task itself is
        untouched, so its ``cancelling()`` stays 0 and the recovery clause must
        still run.

        A later-queued item_b must then still be dispatched: the recovery
        ``get()`` picks work up and nothing is dropped.
        """
        worker = SpeculativeMergeWorker(git_ops, asyncio.Queue())
        allocator = _inject_two_host_allocator(worker, _make_fake_remote('laptop'))
        assert allocator.free_host_count(policy='prefer_remote') == 2, 'precondition: two free hosts'

        drive = _drive_fill(worker, allocator)

        item_a = make_real_merge_item(git_ops, config, 'goc-a', 'aaa')
        item_b = make_real_merge_item(git_ops, config, 'goc-b', 'bbb')
        worker._register_item(item_a, initial=ItemLifecycleState.AWAITING_VERIFY)
        worker._register_item(item_b, initial=ItemLifecycleState.AWAITING_VERIFY)

        # item_a is queued up front; item_b is held back until after the
        # getter-only cancel, so its dispatch proves the recovery get() works.
        await worker._verifier_queue.put(item_a)

        task = asyncio.ensure_future(worker._verifier_loop())
        worker._verifier_task = task

        try:
            await asyncio.wait_for(drive.first_dispatched.wait(), timeout=MERGE_RESULT_TIMEOUT)
        except TimeoutError:
            await _teardown_fill_drive(drive, task, worker)
            pytest.fail(
                'item_a was never dispatched within '
                f'{MERGE_RESULT_TIMEOUT}s -- the parked-persistent-getter '
                'steady state this test is about was never reached.'
            )

        launched = await _poll_until(lambda: worker._pending_verifier_get is not None)
        if not launched:
            await _teardown_fill_drive(drive, task, worker)
            pytest.fail(
                '_pending_verifier_get stayed None after the first dispatch: '
                'the DISPATCH-FILL QueueEmpty fill-ahead race never launched '
                'the persistent getter, so there is no getter to cancel.'
            )

        # CAPTURE the getter now, BEFORE the FINALIZE-HEAD reuse branch reads
        # and nulls the attribute -- afterwards it is unreachable from a test.
        getter = worker._pending_verifier_get
        assert getter is not None, 'the persistent getter must be capturable here'

        drive.gate.set()
        try:
            await wait_responsive(
                item_a.request.result,
                label=(
                    "item_a's result Future after its gated verify completed -- "
                    'FINALIZE-HEAD was never reached'
                ),
            )
        except pytest.fail.Exception:
            await _teardown_fill_drive(drive, task, worker)
            raise

        parked = await _poll_until(
            lambda: worker._pending_verifier_get is None and not task.done()
        )
        if not parked:
            await _teardown_fill_drive(drive, task, worker)
            pytest.fail(
                'the loop never reached the parked-on-reused-getter signature '
                '(_pending_verifier_get is None AND the loop task is still '
                'running): _pending_verifier_get='
                f'{worker._pending_verifier_get!r}, task.done()={task.done()}.'
            )

        # Cancel ONLY the inner getter. The loop task is untouched, so its
        # cancelling() count stays 0 and the recovery clause must run.
        getter.cancel()
        await asyncio.sleep(_STATE_POLL_INTERVAL * 5)

        assert not task.done(), (
            'the loop died on a getter-only cancel: the task-4306 '
            'discriminator over-triggered and re-raised a cancellation that '
            'was never aimed at the loop task. Only _pending_verifier_get was '
            'cancelled here -- exactly the ordering race the recovery clause '
            'exists for -- so the loop must recover with a fresh get(), not '
            f'terminate. task.cancelled()={task.cancelled()}'
        )

        await worker._verifier_queue.put(item_b)
        try:
            await asyncio.wait_for(drive.second_dispatched.wait(), timeout=MERGE_RESULT_TIMEOUT)
        except TimeoutError:
            await _teardown_fill_drive(drive, task, worker)
            pytest.fail(
                'item_b was never dispatched within '
                f'{MERGE_RESULT_TIMEOUT}s of being queued after a getter-only '
                'cancel. The recovery clause left the loop unable to pick up '
                'new work -- a queue item is effectively lost, which is the '
                'exact property that clause exists to preserve.'
            )

        assert drive.dispatched == [item_a, item_b], (
            'expected [item_a, item_b] dispatched in order (nothing dropped '
            f'across the getter-only cancel), got {drive.dispatched!r}'
        )

        await _teardown_fill_drive(drive, task, worker)


# ---------------------------------------------------------------------------
# task 5303 (4411): a raw cancel must not leak the persistent getter
# ---------------------------------------------------------------------------


async def _cancel_run(run_task: asyncio.Task[None] | None) -> None:
    """Raw-cancel a worker's run() task and join it -- run()'s own except arm
    then raw-cancels both loop tasks and gathers them, the production shape.

    The join spans real child-process work: run()'s exit ends the verifies the
    loops left in flight, whose clean-up removes their merge worktrees with
    git. So it waits in loop-responsive time, like the gate barriers, rather
    than under a short wall-clock bound that a loaded host can outrun.
    """
    assert run_task is not None
    run_task.cancel()
    await wait_responsive(
        asyncio.gather(run_task, return_exceptions=True),
        timeout=MERGE_GATE_BARRIER_TIMEOUT,
        label='the raw-cancelled run() to return',
    )


def _pending_verifier_getters(request_queue: asyncio.Queue) -> list[asyncio.Task]:  # type: ignore[type-arg]
    """Pending ``Queue.get()`` tasks on any queue but the lane's public request
    queue -- i.e. the verifier loop's persistent getter.

    Reads the getter coroutine's ``cr_frame`` to tell the two queues apart: a
    bare before/after set difference of ``asyncio.all_tasks()`` cannot, because
    the merger's own persistent get on the request queue is pending beside the
    verifier's while the lane settles before the cancel, and is recreated
    whenever it harvests a request.
    """
    getters = []
    for t in asyncio.all_tasks():
        coro = t.get_coro()
        if t.done() or coro.__qualname__ != 'Queue.get':
            continue
        frame = getattr(coro, 'cr_frame', None)
        if frame is not None and frame.f_locals.get('self') is not request_queue:
            getters.append(t)
    return getters


@pytest.mark.asyncio
class TestRawCancelReapsPendingVerifierGetter:
    """A raw cancel of the verifier loop parked in the QueueEmpty fill-ahead
    race must not leave its persistent getter pending -- task 5303 (4411).

    ``asyncio.wait`` awaits its own waiter, so the cancel never reaches the
    getter.  Left pending and unowned it warns on destruction and harvests the
    next queue item for nobody.  A getter that has ALREADY harvested an item
    must instead survive the loop's exit, so stop() can resolve that item.
    """

    async def test_raw_cancel_in_fill_ahead_race_leaves_no_pending_getter(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        async with _running_lane(git_ops, config) as lane:
            await lane.enqueue('getter-head')
            await lane.settle(
                lambda: (
                    lane.inflight_ids() == {'getter-head'}
                    and len(_pending_verifier_getters(lane.queue)) == 1
                ),
                expected='the head verifying and the loop parked in the fill-ahead race',
                why=(
                    'with one host still free and nothing queued, the loop must '
                    'race a persistent getter against the running verify.'
                ),
            )

            await _cancel_run(lane.run_task)

            leaked = _pending_verifier_getters(lane.queue)
            assert leaked == [], (
                'the persistent verifier getter outlived its loop; it will '
                f'harvest the next queue item for nobody: {leaked!r}'
            )

    async def test_item_held_by_a_done_getter_is_resolved_by_stop(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        """The getter harvests X while the loop is finalizing the head, so it
        is DONE but unconsumed when run() is raw-cancelled.  stop() must still
        find it and resolve X's merge() Future."""
        advance_gate = asyncio.Event()
        gated = GatedAdvanceGitOps(git_ops.config, git_ops.project_root, advance_gate=advance_gate)
        async with _running_lane(gated, config) as lane:
            try:
                await lane.enqueue('harvest-head')
                await lane.settle(
                    lambda: len(_pending_verifier_getters(lane.queue)) == 1,
                    expected='the head verifying and a persistent getter in the race',
                    why='one host stays free, so the fill-ahead race launches the getter.',
                )
                lane.local_gate.set()
                await lane.settle(
                    lambda: lane.states().get('harvest-head') == 'finalizing',
                    expected='the head finalizing, held at the gated advance',
                    why='its verify passed; the CAS advance is gated.',
                )

                late = await lane.enqueue('harvest-late')
                await lane.settle(
                    lambda: _pending_verifier_getters(lane.queue) == [],
                    expected='the persistent getter holding the late item',
                    why='the merger hands the late item to the verifier queue.',
                )

                await _cancel_run(lane.run_task)
                await lane.worker.stop()

                assert late.result.done(), (
                    "the late item's merge() Future was stranded: the item its "
                    'DONE getter held was dropped when the verifier loop exited'
                )
                assert late.result.result().reason == MERGE_WORKER_SHUTDOWN_REASON
            finally:
                advance_gate.set()


# ---------------------------------------------------------------------------
# task 12348: no exit of run() may leave the lane's work running
# ---------------------------------------------------------------------------


async def _committed_request(
    git_ops: GitOps,
    config: OrchestratorConfig,
    task_id: str,
) -> MergeRequest:
    """A merge request for a fresh task branch carrying one commit."""
    wt = (await git_ops.create_worktree(task_id)).path
    (wt / f'{task_id.replace("-", "_")}.py').write_text('r = 1\n')
    await git_ops.commit(wt, f'Add {task_id}')
    return make_merge_request(task_id, task_id, wt, config)


def _tasks_left_running(before: set[asyncio.Task[object]]) -> list[str]:
    """Every task started since *before* was taken that has not finished --
    the lane's, when *before* is taken just ahead of run(). Tasks a fixture or
    plugin already had running are not blamed on the lane."""
    return sorted(repr(t) for t in asyncio.all_tasks() - before if not t.done())


class _BreakableRequestQueue(asyncio.Queue[MergeRequest]):
    """A request queue that breaks on demand: once broken, every get -- the
    one already waiting included -- raises, so each merger loop that waits
    for a request dies, until the supervisor's restart cap halts the worker.
    Mend it before stop(), whose drain gets from it too.
    """

    def __init__(self) -> None:
        super().__init__()
        self.broken = False

    async def break_with(self, wake: MergeRequest) -> None:
        """Break the queue, and hand *wake* to a getter already waiting so it
        fails too."""
        self.broken = True
        await self.put(wake)

    async def get(self) -> MergeRequest:
        self._fail_if_broken()
        item = await super().get()
        self._fail_if_broken()
        return item

    def get_nowait(self) -> MergeRequest:
        item = super().get_nowait()
        self._fail_if_broken()
        return item

    def mend(self) -> None:
        self.broken = False

    def _fail_if_broken(self) -> None:
        if self.broken:
            raise RuntimeError('the request queue is broken')


@pytest.mark.asyncio
class TestRawCancelLeavesNothingRunning:
    """A raw cancel of ``SpeculativeMergeWorker.run()`` mid-verify must end
    everything the lane started -- task 12348.

    The verifier loop only polls an in-flight verify, and only stop() cancels
    the merger's persistent getter, so cancelling the loops alone leaves both
    running after run() has returned. Left to the event loop's teardown sweep,
    a verify's git spawn cancelled between ``Popen`` and pipe connection never
    completes on CPython 3.13.9, and the test hangs at teardown.

    The entries stay on the in-flight deque, so a stop() after the cancel still
    resolves their merge() Futures.
    """

    async def test_raw_cancel_mid_verify_leaves_no_task_of_the_lane_running(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        release = asyncio.Event()
        queue: asyncio.Queue[MergeRequest] = asyncio.Queue()
        verifier = FakeVerifier(default=hangs_until(release))
        worker = SpeculativeMergeWorker(git_ops, queue, verifier=verifier)
        req = await _committed_request(git_ops, config, 'raw-cancel-verify')
        before = asyncio.all_tasks()
        run_task = asyncio.ensure_future(worker.run())
        try:
            await queue.put(req)
            await wait_responsive(
                verifier.await_entry(),
                timeout=MERGE_RESULT_TIMEOUT,
                label='the raw-cancel-verify verify to hang inside the fake verifier',
            )

            await _cancel_run(run_task)

            leftover = _tasks_left_running(before)
            assert leftover == [], (
                'tasks of the lane outlived a raw cancel of run() mid-verify; '
                'the event loop teardown would cancel them, and a git spawn '
                f'among them can hang it: {leftover}'
            )
        finally:
            release.set()
            await worker.stop()
            if not run_task.done():
                await _cancel_run(run_task)

        assert req.result.done(), (
            "the verifying request's merge() Future was stranded: stop() after "
            'a raw cancel of run() no longer found its in-flight entry'
        )
        assert req.result.result().reason == MERGE_WORKER_SHUTDOWN_REASON


class _ScanQueueStopRecorder:
    """A ``ScanRunner`` whose drain parks in ``reclaim_leaked`` and records
    into *order* when the scan queue's stop cancels it. No scan is begun."""

    def __init__(self, order: list[str]) -> None:
        self.order = order

    async def reclaim_leaked(self) -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.order.append('scan queue stopping')
            raise

    async def run(self, scan: ScanInput, *, tree_budget_secs: float, concurrency: int) -> tuple[TreeRun, ...]:
        raise AssertionError(f'no scan is begun in this scene, yet {scan.observation_id} ran')


def _verify_recording_its_end(order: list[str]) -> Callable[..., Awaitable[VerifyResult]]:
    """A scoped verify that hangs until cancelled and records into *order* when it ends."""
    async def hang(*_args: object, **_options: object) -> VerifyResult:
        try:
            await asyncio.Event().wait()
        finally:
            order.append('verify ended')
        raise AssertionError('the hanging verify was released')
    return hang


@pytest.mark.asyncio
class TestTerminalHaltLeavesNothingRunning:
    """run()'s other exit: once a loop dies past its restart cap the
    supervisor halts, run() returns, and no loop is left to own the in-flight
    verifies -- task 12348. They must end there too, as on a raw cancel."""

    async def test_terminal_halt_mid_verify_leaves_no_task_of_the_lane_running(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        release = asyncio.Event()
        queue = _BreakableRequestQueue()
        verifier = FakeVerifier(default=hangs_until(release))
        worker = SpeculativeMergeWorker(git_ops, queue, verifier=verifier)
        req = await _committed_request(git_ops, config, 'halt-verify')
        before = asyncio.all_tasks()
        run_task = asyncio.ensure_future(worker.run())
        try:
            await queue.put(req)
            await wait_responsive(
                verifier.await_entry(),
                timeout=MERGE_RESULT_TIMEOUT,
                label='the halt-verify verify to hang inside the fake verifier',
            )

            await queue.break_with(
                make_merge_request('halt-wake', 'halt-wake', git_ops.project_root, config),
            )
            await wait_responsive(
                run_task,
                timeout=MERGE_GATE_BARRIER_TIMEOUT,
                label='run() to return once the merger dies past its restart cap',
            )

            leftover = _tasks_left_running(before)
            assert leftover == [], (
                "tasks of the lane outlived run()'s return on a terminal halt "
                'mid-verify; the event loop teardown would cancel them, and a '
                f'git spawn among them can hang it: {leftover}'
            )
        finally:
            release.set()
            queue.mend()
            await worker.stop()
            if not run_task.done():
                await _cancel_run(run_task)

        assert req.result.done(), (
            "the verifying request's merge() Future was stranded: stop() after "
            'a terminal halt no longer found its in-flight entry'
        )
        assert req.result.result().reason == MERGE_WORKER_SHUTDOWN_REASON

    async def test_terminal_halt_ends_the_inflight_verify_before_stopping_the_scan_queue(
        self,
        git_ops: GitOps,
        config: OrchestratorConfig,
    ) -> None:
        order: list[str] = []
        queue = _BreakableRequestQueue()
        verifier = FakeVerifier(default=delegates_to(_verify_recording_its_end(order)))
        worker = SpeculativeMergeWorker(
            git_ops, queue, verifier=verifier, scan_runner=_ScanQueueStopRecorder(order),
        )
        req = await _committed_request(git_ops, config, 'halt-scan')
        run_task = asyncio.ensure_future(worker.run())
        try:
            await queue.put(req)
            await wait_responsive(
                verifier.await_entry(),
                timeout=MERGE_RESULT_TIMEOUT,
                label='the halt-scan verify to hang inside the fake verifier',
            )

            await queue.break_with(
                make_merge_request('halt-wake', 'halt-wake', git_ops.project_root, config),
            )
            await wait_responsive(
                run_task,
                timeout=MERGE_GATE_BARRIER_TIMEOUT,
                label='run() to return once the merger dies past its restart cap',
            )

            assert order == ['verify ended', 'scan queue stopping'], (
                "run()'s exit stopped the culprit-scan queue before it ended the "
                f'in-flight verify: {order}'
            )
        finally:
            queue.mend()
            await worker.stop()
            if not run_task.done():
                await _cancel_run(run_task)
