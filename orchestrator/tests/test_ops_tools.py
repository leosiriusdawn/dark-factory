"""The orchestrator's operator tools on the escalation server.

Subject: ``orchestrator/src/orchestrator/mcp/ops_tools.py``. The server is
built through ``_escalation_server_factory.py::dark_factory_server``, the way
``Harness._start_escalation_server`` composes it; the harness's own wiring is
guarded by ``test_harness_ops_tools_wiring.py``.

The contract tests come first: which server registers the operator tools,
release_workflow over the WorkflowSlots port, the interim
PollingWorkflowSlots on a virtual clock, and the description budget. The
per-tool suites that follow moved here from escalation/tests with the tools.
"""

from __future__ import annotations

import asyncio
import time
import types
import uuid
from dataclasses import replace
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import yaml
from _escalation_server_factory import StubHarnessOps, call_tool, dark_factory_server
from _git import run as _run
from _git_fixtures import seed_repo
from _orch_helpers import _init_harness_state_for_test, wait_responsive
from escalation.queue import EscalationQueue
from escalation.server import create_server
from fastmcp import FastMCP
from shared.built_on_edge import EdgeKind
from shared.scheduler_state import HolderRoles
from shared.task_statuses import TaskStatus
from shared.testing_virtual_clock import virtual_clock_test
from shared.tool_description_budget import (
    BUDGET_STEP,
    DescriptionBudget,
    budget_breaches,
    served_surface,
)
from shared.uuid_prefix_guard import UuidPrefixGuardMiddleware

from orchestrator.agent_attempt_state import EffectOutcome, Termination, TerminationKind
from orchestrator.agent_protocol import RequestRef
from orchestrator.agent_recovery import AbandonOrder
from orchestrator.attempt_register import AttemptOrigin, AttemptRegister
from orchestrator.config import GitConfig, load_config
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps, InteractiveWorktreeLimitError
from orchestrator.harness import Harness
from orchestrator.lock_table import Edge
from orchestrator.mcp import ops_tools
from orchestrator.mcp.ops_tools import (
    PollingWorkflowSlots,
    WarmLaneStatusAnswer,
    register_ops_tools,
)
from orchestrator.queued_work_view import QueuedWorkView, queued_work_view
from orchestrator.run_store import RunStore
from orchestrator.scheduler import Scheduler, TaskAssignment
from orchestrator.slot_lease import SlotLease
from orchestrator.task_runtime import TaskRuntimeState
from orchestrator.workflow import TerminalReport, WorkflowOutcome
from orchestrator.workflow_types import WorkflowState

pytestmark = pytest.mark.medium

EXPECTED_OPS_TOOLS = frozenset({
    'release_workflow',
    'halt_merge_queue',
    'unhalt_merge_queue',
    'get_merge_halt_status',
    'halt_scheduler',
    'resume_scheduler',
    'reload_config',
    'clear_verify_host_quarantine',
    'recover_agent_attempt',
    'abandon_agent_attempt',
    'run_agent_trial',
    'get_task_runtime_state',
    'claim_warm_worktree',
    'release_warm_worktree',
    'get_warm_lane_status',
})


@pytest.fixture
def queue(tmp_path: Path) -> EscalationQueue:
    return EscalationQueue(tmp_path / 'esc')


async def _tool_names(server: FastMCP) -> set[str]:
    return {tool.name for tool in await server.list_tools()}


# ---------------------------------------------------------------------------
# Which server carries the operator tools
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_create_server_alone_registers_none_of_the_operator_tools(queue):
    """A harness-less escalation server (fused-memory's reconciliation one) never serves them."""
    assert await _tool_names(create_server(queue)) & EXPECTED_OPS_TOOLS == set()


@pytest.mark.asyncio
async def test_the_composed_server_adds_exactly_the_operator_tools(tmp_path: Path):
    base = await _tool_names(create_server(EscalationQueue(tmp_path / 'base')))
    composed = await _tool_names(dark_factory_server(EscalationQueue(tmp_path / 'composed')))

    assert composed - base == EXPECTED_OPS_TOOLS == ops_tools.OPS_TOOL_NAMES
    assert base <= composed


@pytest.mark.asyncio
async def test_the_composed_servers_prefix_guard_forwards_for_every_tool_it_serves(queue):
    """PRD uuid-prefix-resolution C3: every tool on the server forwards on ambiguity, the composed ones too."""
    server = dark_factory_server(queue, startup_sweep=False, prefix_resolver=MagicMock())
    guards = [m for m in server.middleware if isinstance(m, UuidPrefixGuardMiddleware)]

    assert len(guards) == 1
    assert guards[0].forward_on_ambiguity_tools == await _tool_names(server)


# ---------------------------------------------------------------------------
# release_workflow over the WorkflowSlots port
# ---------------------------------------------------------------------------


class _RecordingSlots:
    """A WorkflowSlots that answers as told and records every wait_cleared call.

    The slot is live until a ``wait_cleared`` that answers True.
    """

    def __init__(self, *, live: bool, cancels: bool, clears: bool) -> None:
        self.live = live
        self.cancels = cancels
        self.clears = clears
        self.waits: list[tuple[str, float]] = []

    def is_active(self, task_id: str) -> bool:
        return self.live

    def cancel(self, task_id: str) -> bool:
        return self.cancels

    async def wait_cleared(self, task_id: str, timeout_secs: float) -> bool:
        self.waits.append((task_id, timeout_secs))
        if self.clears:
            self.live = False
        return self.clears


def _parking_scheduler(status: str | None) -> MagicMock:
    scheduler = MagicMock()
    scheduler.get_status = AsyncMock(return_value=status)
    scheduler.set_task_status = AsyncMock()
    scheduler.note_workflow_cancelled = MagicMock()
    return scheduler


@pytest.mark.asyncio
@pytest.mark.parametrize(('timeout_secs', 'clamped'), [(7, 7), (0, 0), (-5, 0)])
async def test_release_workflow_waits_once_with_the_clamped_timeout(queue, timeout_secs, clamped):
    slots = _RecordingSlots(live=True, cancels=True, clears=True)
    server = dark_factory_server(queue, slots=slots, scheduler=_parking_scheduler('done'))

    result = await call_tool(server, 'release_workflow', task_id='42', timeout_secs=timeout_secs)

    assert slots.waits == [('42', clamped)]
    assert result['slot_cleared'] is True


@pytest.mark.asyncio
async def test_a_slot_that_does_not_clear_reads_no_status_and_parks_nothing(queue):
    slots = _RecordingSlots(live=True, cancels=True, clears=False)
    scheduler = _parking_scheduler('in-progress')
    server = dark_factory_server(queue, slots=slots, scheduler=scheduler)

    result = await call_tool(server, 'release_workflow', task_id='42', timeout_secs=3)

    assert result == {'released': True, 'was_active': True, 'slot_cleared': False, 'parked': None}
    scheduler.get_status.assert_not_awaited()
    scheduler.set_task_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_cancelled_slot_parks_blocked_without_a_second_grace_stamp(queue):
    slots = _RecordingSlots(live=True, cancels=True, clears=True)
    scheduler = _parking_scheduler('in-progress')
    server = dark_factory_server(queue, slots=slots, scheduler=scheduler)

    result = await call_tool(server, 'release_workflow', task_id='42', timeout_secs=3)

    assert result == {'released': True, 'was_active': True, 'slot_cleared': True, 'parked': 'blocked'}
    scheduler.set_task_status.assert_awaited_once_with('42', 'blocked')
    scheduler.note_workflow_cancelled.assert_not_called()


@pytest.mark.asyncio
async def test_an_orphan_park_stamps_grace_once_before_the_blocked_write(queue):
    slots = _RecordingSlots(live=False, cancels=False, clears=True)
    scheduler = _parking_scheduler('in-progress')
    manager = MagicMock()
    manager.attach_mock(scheduler.note_workflow_cancelled, 'stamp')
    manager.attach_mock(scheduler.set_task_status, 'set_status')
    server = dark_factory_server(queue, slots=slots, scheduler=scheduler)

    result = await call_tool(server, 'release_workflow', task_id='42', timeout_secs=3)

    assert result == {'released': False, 'was_active': False, 'slot_cleared': True, 'parked': 'blocked'}
    scheduler.note_workflow_cancelled.assert_called_once_with('42')
    ordering = [c[0] for c in manager.mock_calls]
    assert ordering == ['stamp', 'set_status']


# ---------------------------------------------------------------------------
# PollingWorkflowSlots — the interim WorkflowSlots, on a virtual clock
# ---------------------------------------------------------------------------


def _never_cancels(task_id: str) -> bool:
    raise AssertionError('wait_cleared must not cancel')


@virtual_clock_test
async def test_polling_wait_cleared_answers_true_once_the_slot_clears() -> None:
    loop = asyncio.get_running_loop()
    slots = PollingWorkflowSlots(is_active=lambda _t: loop.time() < 2.0, cancel=_never_cancels)

    assert await slots.wait_cleared('42', 30) is True
    assert 2.0 <= loop.time() < 30


@virtual_clock_test
async def test_polling_wait_cleared_answers_false_when_the_slot_outlives_the_timeout() -> None:
    loop = asyncio.get_running_loop()
    slots = PollingWorkflowSlots(is_active=lambda _t: True, cancel=_never_cancels)

    assert await slots.wait_cleared('42', 3) is False
    assert loop.time() >= 3


@virtual_clock_test
async def test_polling_wait_cleared_answers_true_at_once_with_no_slot() -> None:
    loop = asyncio.get_running_loop()
    start = loop.time()
    slots = PollingWorkflowSlots(is_active=lambda _t: False, cancel=_never_cancels)

    assert await slots.wait_cleared('42', 30) is True
    assert loop.time() == start


def test_polling_slots_delegate_is_active_and_cancel() -> None:
    asked: list[tuple[str, str]] = []

    def is_active(task_id: str) -> bool:
        asked.append(('is_active', task_id))
        return True

    def cancel(task_id: str) -> bool:
        asked.append(('cancel', task_id))
        return False

    slots = PollingWorkflowSlots(is_active=is_active, cancel=cancel)

    assert slots.is_active('1') is True
    assert slots.cancel('2') is False
    assert asked == [('is_active', '1'), ('cancel', '2')]


# ---------------------------------------------------------------------------
# Description budget for the operator tools
# ---------------------------------------------------------------------------

OPS_TOOLS_BUDGET = DescriptionBudget(
    tools=MappingProxyType({
        'abandon_agent_attempt': 1500,
        'claim_warm_worktree': 1500,
        'clear_verify_host_quarantine': 750,
        'get_merge_halt_status': 1000,
        'get_task_runtime_state': 1250,
        'get_warm_lane_status': 750,
        'halt_merge_queue': 750,
        'halt_scheduler': 1000,
        'recover_agent_attempt': 1000,
        'release_warm_worktree': 2000,
        'release_workflow': 2250,
        'reload_config': 1250,
        'resume_scheduler': 750,
        'run_agent_trial': 1000,
        'unhalt_merge_queue': 750,
    }),
    instructions=BUDGET_STEP,
    table_home='orchestrator/tests/test_ops_tools.py::OPS_TOOLS_BUDGET',
)


@pytest.mark.asyncio
async def test_the_operator_tools_fit_their_description_budget() -> None:
    """Measured on a bare FastMCP that carries only the operator tools.

    The escalation server's own tools are budgeted in
    ``escalation/tests/test_escalation_tool_description_budget.py::ESCALATION_BUDGET``.
    """
    mcp = FastMCP('ops-tools-only')
    register_ops_tools(
        mcp,
        ops=StubHarnessOps(),
        slots=PollingWorkflowSlots(is_active=lambda _t: False, cancel=lambda _t: False),
        scheduler=_parking_scheduler(None),
        git_ops=None,
    )

    surface = await served_surface(mcp)

    breaches = budget_breaches(surface, OPS_TOOLS_BUDGET)
    assert breaches == [], '\n'.join(map(str, breaches))


# ---------------------------------------------------------------------------
# release_workflow (moved from escalation/tests): soft-cancel and park
# ---------------------------------------------------------------------------


class _FakeScheduler:
    """Minimal stand-in for ``Harness.scheduler`` (the park-to-blocked path)."""

    def __init__(self, status: str | None = None) -> None:
        # Default None → no park unless a test sets a status.
        self.get_status = AsyncMock(return_value=status)
        self.set_task_status = AsyncMock()
        # Reconcile-grace stamp.  MagicMock, NOT AsyncMock: the real
        # ``Scheduler.note_workflow_cancelled`` is a plain sync ``def`` and
        # callers invoke it without ``await``.  ``_FakeScheduler`` is a
        # hand-written class (no auto-attribute magic), so without this
        # attribute any path that stamps raises AttributeError.
        self.note_workflow_cancelled = MagicMock()


class _FakeHarness:
    """Minimal stand-in for ``orchestrator.harness.Harness``."""

    def __init__(self, status: str | None = None) -> None:
        self.events: dict[str, asyncio.Event] = {}
        self.scheduler = _FakeScheduler(status)
        # How many ``note_workflow_cancelled`` calls THIS double produced.
        # Lets a test subtract our own stamps from the shared mock's total and
        # attribute the remainder to the tool under test.
        self.cancel_workflow_stamps = 0

    def is_workflow_active(self, task_id: str) -> bool:
        return task_id in self.events

    def cancel_workflow(self, task_id: str) -> bool:
        """Mirrors the real ``Harness.cancel_workflow``, stamping included.

        The stamping asymmetry is the whole reason ``release_workflow`` needs a
        ``not released`` guard, so the double has to reproduce it or the
        no-restamp test passes for the wrong reason:

        - ``event is None`` (no slot) → return False WITHOUT stamping.  The
          real method bails on that arm before it reaches
          ``self.scheduler.note_workflow_cancelled``, which is exactly why an
          orphan park would otherwise land with zero grace.
        - slot present → set the event, stamp, return True.  The real method
          stamps here before returning, so the tool must not stamp again.
        """
        ev = self.events.get(task_id)
        if ev is None:
            return False
        ev.set()
        self.scheduler.note_workflow_cancelled(task_id)
        self.cancel_workflow_stamps += 1
        return True


def _server(queue: EscalationQueue, harness: _FakeHarness | Harness) -> FastMCP:
    """The composed server with *harness*'s slots polled and its scheduler parking."""
    return dark_factory_server(
        queue,
        slots=PollingWorkflowSlots(
            is_active=harness.is_workflow_active, cancel=harness.cancel_workflow,
        ),
        scheduler=harness.scheduler,
    )


async def _call_release(server, **kwargs: Any) -> dict[str, Any]:
    return await call_tool(server, 'release_workflow', **kwargs)


# DERIVED from the canonical vocabulary, not hand-copied: the whole point of the
# parametrized guard below is that a future TaskStatus member cannot silently
# slip through ``release_workflow``'s park trigger, and a hardcoded literal list
# would fail exactly that promise the day someone adds one.  ``None`` is
# appended as the read-failure sentinel — ``Scheduler.get_status`` returns None
# on ANY MCP failure, so it is a reachable value of ``cur`` that no enum member
# covers.
_NON_IN_PROGRESS_STATUSES: list[str | None] = [
    s.value for s in TaskStatus if s is not TaskStatus.IN_PROGRESS
] + [None]


@pytest.mark.asyncio
async def test_idle_task_returns_immediately(queue):
    harness = _FakeHarness()
    server = _server(queue, harness)
    result = await _call_release(server, task_id='nope', timeout_secs=1)
    assert result['was_active'] is False
    assert result['released'] is False
    assert result['slot_cleared'] is True


@virtual_clock_test
async def test_active_task_clears_after_event_set(queue):
    harness = _FakeHarness()
    ev = asyncio.Event()
    harness.events['42'] = ev

    # Background task: when cancel_workflow sets the event, simulate the
    # workflow exiting by removing the slot from the harness registry.
    async def _watcher():
        await ev.wait()
        await asyncio.sleep(0.05)
        harness.events.pop('42', None)

    server = _server(queue, harness)
    asyncio.create_task(_watcher())
    result = await _call_release(server, task_id='42', timeout_secs=2)

    assert result['was_active'] is True
    assert result['released'] is True
    assert result['slot_cleared'] is True


@virtual_clock_test
async def test_active_task_times_out_when_slot_does_not_clear(queue):
    """If the workflow doesn't exit within ``timeout_secs``, ``slot_cleared``
    is reported False — the caller should investigate.
    """
    harness = _FakeHarness()
    harness.events['42'] = asyncio.Event()  # never popped

    server = _server(queue, harness)
    result = await _call_release(server, task_id='42', timeout_secs=1)

    assert result['was_active'] is True
    assert result['released'] is True
    assert result['slot_cleared'] is False
    # Slot never cleared → must NOT park (parking would race a live workflow).
    harness.scheduler.set_task_status.assert_not_awaited()
    assert result['parked'] is None


@virtual_clock_test
async def test_in_progress_task_parked_as_blocked(queue):
    """Slot clears while the task is still 'in-progress' → parked as 'blocked'.

    This is the /unblock shape: an escalated task whose agent was paused.
    Parking to the reaper-immune 'blocked' state protects the worktree from
    the stranded-in-progress sweep while the human finishes the merge.
    """
    harness = _FakeHarness(status='in-progress')
    ev = asyncio.Event()
    harness.events['42'] = ev

    async def _watcher():
        await ev.wait()
        await asyncio.sleep(0.05)
        harness.events.pop('42', None)

    server = _server(queue, harness)
    asyncio.create_task(_watcher())
    result = await _call_release(server, task_id='42', timeout_secs=2)

    assert result['slot_cleared'] is True
    assert result['parked'] == 'blocked'
    harness.scheduler.set_task_status.assert_awaited_once_with('42', 'blocked')


@pytest.mark.asyncio
async def test_no_slot_in_progress_task_parked_as_blocked(queue):
    """No live slot + task still 'in-progress' → parked as 'blocked'.

    The ORPHANED shape (reify 5858 / 5069): the orchestrator lane was already
    reaped, so no workflow slot is registered, but the task row is still stuck
    at 'in-progress'.  Left unparked, the scheduler re-dispatched it out from
    under a human mid manual-merge.  ``was_active`` being False is precisely
    the case MOST in need of the reaper-immune hold, not a reason to skip it.
    """
    harness = _FakeHarness(status='in-progress')
    # No slot registered — harness.events stays empty.
    server = _server(queue, harness)
    result = await _call_release(server, task_id='42', timeout_secs=1)

    assert result['released'] is False
    assert result['was_active'] is False
    assert result['slot_cleared'] is True
    assert result['parked'] == 'blocked'
    harness.scheduler.set_task_status.assert_awaited_once_with('42', 'blocked')


@pytest.mark.asyncio
async def test_no_slot_park_stamps_reaper_grace(queue):
    """The orphan park must open the reconcile grace window itself.

    On the no-slot arm ``Harness.cancel_workflow`` bails on its
    ``event is None`` branch and returns False WITHOUT reaching its
    ``scheduler.note_workflow_cancelled`` call — so a park landed here gets
    ZERO grace, and ``Scheduler._phase_redispatch_stranded_blocked`` (guarded
    by ``workflow_cancel_recent``) flips it straight back to 'pending' within
    one idle tick.  The park would be undone before the human noticed.

    Ordering matters as much as the call: the scheduler tick can observe the
    'blocked' row the instant it is persisted, so the stamp must land BEFORE
    the status write, never after.
    """
    harness = _FakeHarness(status='in-progress')
    # No slot registered — the orphaned arm.
    manager = MagicMock()
    manager.attach_mock(harness.scheduler.note_workflow_cancelled, 'stamp')
    manager.attach_mock(harness.scheduler.set_task_status, 'set_status')

    server = _server(queue, harness)
    result = await _call_release(server, task_id='42', timeout_secs=1)

    assert result['parked'] == 'blocked'
    # Sync call, NOT awaited — the real Scheduler.note_workflow_cancelled is
    # a plain `def`.
    harness.scheduler.note_workflow_cancelled.assert_called_once_with('42')
    # Attribution: the double stamps on its slot arm (mirroring the real
    # Harness.cancel_workflow) but there is no slot here, so the single stamp
    # above can only have come from the tool itself.
    assert harness.cancel_workflow_stamps == 0
    # Stamp strictly precedes the status write.
    ordering = [c[0] for c in manager.mock_calls]
    assert ordering.index('stamp') < ordering.index('set_status'), (
        f'grace stamp must precede the blocked write, got {ordering!r}'
    )


@virtual_clock_test
async def test_active_slot_park_does_not_restamp_grace(queue):
    """The slot-cancel arm must NOT be re-stamped — explicit non-goal.

    When a slot was live, ``Harness.cancel_workflow`` already stamped the
    grace window before returning True.  Re-stamping after the wait loop would
    re-anchor that window to a later moment, silently extending it by however
    long the caller waited — a real behaviour change to the slot-cancel path
    that task 3724 puts out of scope.  Hence the ``not released`` guard.

    This is the test that fails if the stamp is made unconditional.
    """
    harness = _FakeHarness(status='in-progress')
    ev = asyncio.Event()
    harness.events['42'] = ev

    async def _watcher():
        await ev.wait()
        await asyncio.sleep(0.05)
        harness.events.pop('42', None)

    server = _server(queue, harness)
    asyncio.create_task(_watcher())
    result = await _call_release(server, task_id='42', timeout_secs=2)

    assert result['was_active'] is True
    assert result['released'] is True
    assert result['parked'] == 'blocked'
    # Exactly one stamp on this arm, and it is ATTRIBUTABLE to cancel_workflow
    # rather than to the tool.  _FakeHarness.cancel_workflow mirrors the real
    # Harness.cancel_workflow — it DOES stamp on the slot arm — and counts its
    # own stamps, so total == self-produced proves the tool contributed zero.
    # Asserting a bare `assert_not_called()` against a non-stamping double
    # would pass for the wrong reason: it would stay green even if the real
    # harness stopped stamping, and the guard's correctness rests entirely on
    # that cross-module contract.
    assert harness.cancel_workflow_stamps == 1, (
        'the double must reproduce the real cancel_workflow slot-arm stamp'
    )
    assert harness.scheduler.note_workflow_cancelled.call_count == 1, (
        'the tool must not re-stamp a window cancel_workflow already anchored'
    )


@pytest.mark.asyncio
@pytest.mark.parametrize('status', _NON_IN_PROGRESS_STATUSES)
async def test_no_slot_non_in_progress_status_not_parked(queue, status):
    """The park trigger stays narrow: ONLY 'in-progress' is ever parked.

    Regression guard against widening the guard in ``release_workflow`` from a
    positive ``current_status == TaskStatus.IN_PROGRESS`` equality test into
    anything negative (``current_status not in TERMINAL_STATUSES`` and friends).  Three statuses in this
    list would be actively harmful to park, and the fourth reason is fail-safe:

    - ``merge-deferred``: derails atomic merge trains.  The group-merge status
      pre-check rejects a train whose members are not all merge-deferred (see
      ``TRAIN_INCOMPLETE_REASON_PREFIX`` in ``orchestrator/merge_queue.py``,
      "Train merge rejected: not all members are merge-deferred"), and
      ``Scheduler._deps_satisfied`` keys its intra-train dependency allowance
      on the literal ``'merge-deferred'``.  Worse, both
      ``_RECONCILE_SWEEP_STATUSES`` and
      ``_WARM_LANE_RECLAIM_PROTECTED_STATUSES`` in ``orchestrator/harness.py``
      protect ``merge-deferred`` while deliberately EXCLUDING ``blocked``, so
      the park would strip the intact worktree the merge worker is promised.
    - ``infra-hold``: the hold has no separate metadata flag — as the
      infra-held resume branch in ``orchestrator/harness.py`` puts it, "the
      status IS the hold".  Parking to ``blocked`` erases it, and with it the
      only signal the RESUME side keys on: ``_cascade_unblock_member`` reaches
      its infra branch via ``is_infra_held``, which tests the status alone, so
      a parked row falls through to the ordinary blocked path and the hold is
      silently forgotten.  (Task 3538 corrected the resume side's own
      rationale — it re-pends rather than writing an undispatchable
      ``in-progress`` — but that only sharpens the point here: the status must
      survive for the resume to fire at all.)
    - ``done`` / ``cancelled``: terminal by decision; never drag them back.
    - ``None``: ``Scheduler.get_status`` returns ``None`` on ANY MCP read
      failure (its docstring says "or None on failure").  The positive
      equality test is exactly what makes a failed read fail SAFE — a
      negative test would park on every transient MCP hiccup.

    The parameter list is DERIVED from ``shared.task_statuses.TaskStatus``
    (see ``_NON_IN_PROGRESS_STATUSES``), so the exhaustiveness claim is
    self-enforcing: adding a 10th member to the closed vocabulary extends this
    guard automatically instead of leaving the new status silently uncovered.

    Cross-file anchors above are cited by SYMBOL, not line number: those files
    drift by 60-115 lines between plan and merge.
    """
    harness = _FakeHarness(status=status)
    # No slot registered — the no-slot arm, same as the orphaned-park test.
    server = _server(queue, harness)
    result = await _call_release(server, task_id='42', timeout_secs=1)

    assert result['parked'] is None
    harness.scheduler.set_task_status.assert_not_awaited()
    harness.scheduler.note_workflow_cancelled.assert_not_called()


@virtual_clock_test
async def test_live_slot_in_progress_not_parked(queue):
    """A still-live slot is never parked, even at 'in-progress'.

    Pins the ``if slot_cleared:`` fence over ``WorkflowSlots.wait_cleared`` in
    ``orchestrator/src/orchestrator/mcp/ops_tools.py::register_ops_tools``
    that guards the park block: parking a task whose workflow is still
    running would race that workflow's own status writes.

    Strictly stronger than ``test_active_task_times_out_when_slot_does_not_clear``
    above, which builds ``_FakeHarness()`` with the default ``status=None`` and
    so has its ``parked is None`` satisfied by the get_status-returned-None
    path regardless — it would stay green with the guard deleted.  Seeding
    ``status='in-progress'`` here makes this the first test that genuinely
    fails if the guard is removed.
    """
    harness = _FakeHarness(status='in-progress')
    harness.events['42'] = asyncio.Event()  # registered and NEVER popped

    server = _server(queue, harness)
    result = await _call_release(server, task_id='42', timeout_secs=1)

    assert result['slot_cleared'] is False
    assert result['parked'] is None
    harness.scheduler.set_task_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_slot_dispatched_during_status_read_not_parked(queue):
    """A slot that appears WHILE get_status is awaited must abort the park.

    ``harness.scheduler.get_status`` is an MCP round-trip that yields the event
    loop, and the Harness runs on that same loop, so the scheduler can dispatch
    ``task_id`` in the gap between the liveness guard and the status write —
    ``_run_slot`` registers the cancel event (and calls
    ``scheduler.clear_workflow_cancel``, which would wipe the grace stamp we
    just wrote).  Without a re-check the tool writes 'blocked' out from under a
    now-live agent and still reports ``slot_cleared: True, parked: 'blocked'``,
    which both /unblock skills read as "you now own the task".

    The no-slot arm makes this materially more likely than before: a task with
    no slot is precisely the one the scheduler is free to dispatch on its next
    tick, and before this change that arm returned early and never wrote.
    """
    harness = _FakeHarness(status='in-progress')
    # No slot at call time — the orphaned arm.

    async def _dispatch_mid_read(_task_id: str) -> str:
        # The scheduler wins the race: a slot is registered while the tool is
        # awaiting the status read.
        harness.events['42'] = asyncio.Event()
        return 'in-progress'

    harness.scheduler.get_status = AsyncMock(side_effect=_dispatch_mid_read)

    server = _server(queue, harness)
    result = await _call_release(server, task_id='42', timeout_secs=1)

    assert result['parked'] is None, 'must not park under a freshly dispatched workflow'
    # A slot IS live at the end of the call, so the caller must be told so
    # rather than being handed a stale True from before the status read.
    assert result['slot_cleared'] is False
    harness.scheduler.set_task_status.assert_not_awaited()
    harness.scheduler.note_workflow_cancelled.assert_not_called()


@virtual_clock_test
async def test_terminal_task_not_parked(queue):
    """Slot clears but the task already went terminal ('done') → no park.

    The normal out-of-band-done path: nothing to protect, and we must not
    drag a done task back to 'blocked'.
    """
    harness = _FakeHarness(status='done')
    ev = asyncio.Event()
    harness.events['42'] = ev

    async def _watcher():
        await ev.wait()
        await asyncio.sleep(0.05)
        harness.events.pop('42', None)

    server = _server(queue, harness)
    asyncio.create_task(_watcher())
    result = await _call_release(server, task_id='42', timeout_secs=2)

    assert result['slot_cleared'] is True
    assert result['parked'] is None
    harness.scheduler.set_task_status.assert_not_awaited()


# ---------------------------------------------------------------------------
# Real-workflow-exit end-to-end (AC4): release_workflow drives a REAL
# Harness._run_slot exit via WorkflowOutcome.SOFT_CANCELLED.  The slot is
# cleared by the actual _run_slot finally block, not by a hand-flipped
# is_workflow_active flag.
# ---------------------------------------------------------------------------


@virtual_clock_test
async def test_release_workflow_real_slot_exit_parks_blocked(
    queue: EscalationQueue,
) -> None:
    """AC4: release_workflow clears the slot via real _run_slot plumbing.

    A bypass-__init__ Harness (harness_for_run_slot pattern) drives _run_slot
    with a patched TaskWorkflow whose run() awaits the real harness-created
    cancel_event and returns WorkflowOutcome.SOFT_CANCELLED.

    release_workflow sets the cancel_event, the slot clears through the real
    _run_slot finally block, and the tool then parks the task as 'blocked'.

    Asserts:
    - was_active=True (slot was registered before release_workflow call)
    - slot_cleared=True (REAL _run_slot finally popped _workflow_cancel_events)
    - parked='blocked' (scheduler.get_status='in-progress' → parked to blocked)
    - scheduler.set_task_status called once with (tid, 'blocked')
    """
    tid = '42'

    # ── Build bypass-__init__ Harness (mirrors harness_for_run_slot fixture) ──
    h: Harness = Harness.__new__(Harness)
    _init_harness_state_for_test(h)

    # Scheduler: get_status='in-progress' → release_workflow parks as 'blocked'.
    # Must be assigned before ``_workflow_cancel_at`` below — that attribute is
    # now a property (task 2235) whose setter delegates to
    # ``self.scheduler._workflow_cancel_at``, so ``self.scheduler`` must exist
    # first or the setter raises AttributeError.
    h.scheduler = MagicMock()
    h.scheduler.get_status = AsyncMock(return_value='in-progress')
    h.scheduler.set_task_status = AsyncMock()
    h.scheduler.release = MagicMock()
    # Substrate gate: _run_slot now calls substrate_gate.carries_substrate_probe
    # (module-level, not a Scheduler method — task 2121) directly on
    # assignment.task below, which carries no 'metadata' key — the real
    # predicate returns False so _run_slot skips _run_substrate_gate (which
    # needs git_ops.worktree_base — left None since TaskWorkflow is patched).
    # is_deterministic gate: stub False so _run_slot follows the normal TaskWorkflow
    # path instead of misrouting to _run_deterministic_slot on a truthy MagicMock
    # (task 1899 deterministic-runner drift; mirrors the test_crash_recovery 1919 fix).
    h.scheduler.is_deterministic = MagicMock(return_value=False)

    # cancel / slot registries
    h._workflow_cancel_events = {}  # type: ignore[assignment]
    h._workflow_cancel_at = {}  # type: ignore[assignment]
    h._workflow_slot_tasks = {}  # type: ignore[assignment]
    h._terminal_cancel_counts = {}  # type: ignore[assignment]
    h._escalation_events = {}  # type: ignore[assignment]
    h._escalation_queue = None  # type: ignore[assignment]

    # run-slot supporting state
    h._recovered_plans = {}  # type: ignore[assignment]
    h._recovered_sessions = {}  # type: ignore[assignment]
    h._recovered_session_config_dirs = {}  # type: ignore[assignment]
    h._preserved_worktrees = set()  # type: ignore[assignment]
    h.event_store = None  # type: ignore[assignment]

    # TaskWorkflow constructor kwarg sources (all None; TaskWorkflow is patched)
    h.config = None  # type: ignore[assignment]
    h.git_ops = None  # type: ignore[assignment]
    h.briefing = None  # type: ignore[assignment]
    h.mcp = None  # type: ignore[assignment]
    h.usage_gate = None  # type: ignore[assignment]
    h._merge_queue = None  # type: ignore[assignment]
    h._merge_worker = None  # type: ignore[assignment]
    h._merge_inflight_registry = None  # type: ignore[assignment]
    h.cost_store = None  # type: ignore[assignment]
    h._task_verify_dispatcher = MagicMock()
    h._verify_cache = MagicMock()

    # _collect_slot_report / _apply_retry_cap
    h._run_store = None  # type: ignore[assignment]
    h._run_id = None  # type: ignore[assignment]
    h.review_checkpoint = None  # type: ignore[assignment]

    assignment = TaskAssignment(
        task_id=tid,
        task={'id': tid, 'title': 'real slot exit test'},
        modules=[],
    )
    sem = asyncio.Semaphore(0)

    # ── Patch build_workflow to await the real cancel_event then return SOFT_CANCELLED ──
    cancel_event_holder: list[asyncio.Event] = []
    # _run_slot registers its cancel event before it builds the workflow, so
    # a built workflow means the event is registered.
    workflow_built = asyncio.Event()

    def _make_mock_workflow(*args, **kwargs):
        ce = kwargs.get('cancel_event')
        if ce is not None:
            cancel_event_holder.append(ce)
        workflow_built.set()
        mock_wf = MagicMock()
        mock_wf._steward = None

        async def _run_soft_cancelled():
            # Block until release_workflow triggers the cancel event.
            if cancel_event_holder:
                await cancel_event_holder[-1].wait()
            # _run_slot's TR-1 terminal contract (harness.py) reads
            # terminal_report.outcome — a bare WorkflowOutcome enum has no
            # such attribute and would route to the except-path (requeued=True).
            return TerminalReport(
                outcome=WorkflowOutcome.SOFT_CANCELLED,
                reason='',
                phase=WorkflowState.CANCELLED,
                detail='',
                category=None,
            )

        mock_wf.run = _run_soft_cancelled
        return mock_wf

    with patch('orchestrator.harness.build_workflow', side_effect=_make_mock_workflow):
        # Wire harness into the escalation server so release_workflow can reach it.
        server = _server(queue, h)

        # Start the slot task — it blocks inside mock run() awaiting cancel_event.
        slot_task = asyncio.create_task(h._run_slot(assignment, SlotLease(assignment.task_id, h.scheduler, sem)))

        # Wait for _run_slot to register the cancel_event in _workflow_cancel_events.
        await wait_responsive(workflow_built.wait(), label='_run_slot built the workflow')
        assert tid in h._workflow_cancel_events, (
            '_run_slot did not register cancel_event before building the workflow'
        )

        # Call the real release_workflow tool.
        result = await _call_release(server, task_id=tid, timeout_secs=5)

        # Wait for the slot task to finish (real _run_slot finally must have run).
        done, _ = await asyncio.wait({slot_task}, timeout=5.0)
        assert slot_task in done, 'slot_task did not complete within 5 s'

    # ── Assertions ──
    assert result['was_active'] is True, (
        f'Expected was_active=True, got {result!r}'
    )
    assert result['released'] is True, (
        f'Expected released=True, got {result!r}'
    )
    assert result['slot_cleared'] is True, (
        f'Expected slot_cleared=True (real _run_slot finally cleared the slot), '
        f'got {result!r}'
    )
    assert result['parked'] == 'blocked', (
        f'Expected parked="blocked" (scheduler.get_status="in-progress"), '
        f'got {result!r}'
    )
    # The real scheduler.set_task_status must have been called once with 'blocked'.
    h.scheduler.set_task_status.assert_awaited_once_with(tid, 'blocked')
    # No-requeue contract: SOFT_CANCELLED exits the slot with requeued=False.
    # A regression that re-treated SOFT_CANCELLED as requeue-triggering would call
    # scheduler.release(tid, requeued=True) — this assertion catches that.
    h.scheduler.release.assert_called_once_with(tid, requeued=False)
    # And the slot is truly cleared from the harness registry.
    assert not h.is_workflow_active(tid), (
        'Slot must be cleared from _workflow_cancel_events by _run_slot finally'
    )


@pytest.mark.asyncio
async def test_orphan_park_lands_inside_real_scheduler_grace_window(
    queue: EscalationQueue,
) -> None:
    """End-to-end: the orphan park is genuinely inside the reaper grace window.

    The unit tests above assert the tool CALLS ``note_workflow_cancelled``, but
    that is a proxy for the property that actually matters — that
    ``Scheduler._phase_redispatch_stranded_blocked`` will grace-skip the task it
    just parked, via ``if self.workflow_cancel_recent(tid): continue``.  A
    mocked stamp can never observe that; it would stay green if
    ``note_workflow_cancelled`` stopped writing ``_workflow_cancel_at``, or if
    ``workflow_cancel_recent`` stopped reading it.

    So wire the REAL ``Harness.cancel_workflow`` (which must take its
    ``event is None`` bail-out, returning False WITHOUT stamping — the zero-grace
    condition this task fixes) to the REAL ``Scheduler.note_workflow_cancelled``
    / ``workflow_cancel_recent`` pair over the real ``_workflow_cancel_at``
    dict, and assert the reader answers True immediately after the park.

    Only the two MCP round-trips (``get_status`` / ``set_task_status``) are
    stubbed; the grace mechanism under test is entirely real.
    """
    tid = '42'

    # ── Real Scheduler, bypass __init__, with only the grace state wired ──
    sched: Scheduler = Scheduler.__new__(Scheduler)
    sched._workflow_cancel_at = {}  # type: ignore[assignment]
    # Mirrors Scheduler.__init__.  The value is not what this test pins — any
    # positive window makes a just-written stamp "recent"; what it pins is that
    # note_workflow_cancelled writes where workflow_cancel_recent reads.  A
    # rename of either attribute fails this test loudly (AttributeError).
    sched._RECONCILE_CANCEL_GRACE_S = 30.0  # type: ignore[assignment]
    # Mirrors Scheduler.__init__: both grace accessors read the injected clock.
    sched._time_source = time.monotonic
    # The two MCP round-trips are the only stubs.
    sched.get_status = AsyncMock(return_value='in-progress')  # type: ignore[method-assign]
    sched.set_task_status = AsyncMock()  # type: ignore[method-assign]

    # ── Real Harness, bypass __init__, with NO slot registered (orphaned) ──
    h: Harness = Harness.__new__(Harness)
    h.scheduler = sched
    h._workflow_cancel_events = {}  # type: ignore[assignment]

    # Precondition: nothing has stamped yet, so the reaper would re-dispatch.
    assert sched.workflow_cancel_recent(tid) is False
    # Precondition: the real cancel_workflow takes its no-stamp bail-out here.
    assert h.is_workflow_active(tid) is False

    server = _server(queue, h)
    result = await _call_release(server, task_id=tid, timeout_secs=1)

    assert result['was_active'] is False
    assert result['released'] is False, (
        'real cancel_workflow must return False on its `event is None` arm'
    )
    assert result['parked'] == 'blocked'
    sched.set_task_status.assert_awaited_once_with(tid, 'blocked')
    # THE POINT: the park the tool just wrote is inside the real grace window,
    # so _phase_redispatch_stranded_blocked's `workflow_cancel_recent` guard
    # skips it instead of flipping it back to 'pending' on the next idle tick.
    assert sched.workflow_cancel_recent(tid) is True, (
        'orphan park landed with ZERO grace — the reaper will undo it'
    )


# ---------------------------------------------------------------------------
# claim_warm_worktree / release_warm_worktree (moved from escalation/tests):
# real-git integration over a real GitOps. The repo helpers are copied from
# orchestrator/tests/test_interactive_worktree.py; seeding goes through
# _git_fixtures.seed_repo.
# ---------------------------------------------------------------------------


async def _add_seed_script(repo: Path, *, exit_code: int = 0) -> None:
    """Commit a seed-warm-lane.sh stub into repo/scripts/.

    On exit_code == 0: creates <lane>/target/seeded.bin (orchestration-observable
    seededness). On non-zero: exits with that code immediately (no target/
    created) — unused here but kept for parity with the α fixture.
    """
    scripts_dir = repo / 'scripts'
    scripts_dir.mkdir(parents=True, exist_ok=True)
    seed = scripts_dir / 'seed-warm-lane.sh'
    if exit_code == 0:
        seed.write_text(
            '#!/usr/bin/env bash\n'
            'mkdir -p "$2/target"\n'
            'echo "seeded" > "$2/target/seeded.bin"\n'
        )
    else:
        seed.write_text(
            f'#!/usr/bin/env bash\necho "seed failure" >&2\nexit {exit_code}\n'
        )
    seed.chmod(0o755)
    await _run(['git', 'add', '-A'], cwd=repo)
    await _run(['git', 'commit', '-m', 'add seed-warm-lane.sh stub'], cwd=repo)


async def _commit_file(repo: Path, name: str, content: str, message: str) -> str:
    """Write+commit a file on the repo's current branch; return the new commit SHA."""
    (repo / name).write_text(content)
    await _run(['git', 'add', '-A'], cwd=repo)
    await _run(['git', 'commit', '-m', message], cwd=repo)
    rc, sha, _ = await _run(['git', 'rev-parse', 'HEAD'], cwd=repo)
    assert rc == 0, f'rev-parse HEAD failed after committing {name!r}'
    return sha.strip()


@pytest.fixture
def warm_repo(tmp_path: Path) -> Path:
    """Temp git repo with an initial commit + committed seed-warm-lane.sh stub."""
    repo = seed_repo(tmp_path / 'repo')
    asyncio.run(_add_seed_script(repo))
    return repo


@pytest.fixture
def git_ops(warm_repo: Path) -> GitOps:
    return GitOps(GitConfig(), warm_repo)


@pytest.fixture
def server(tmp_path: Path, git_ops: GitOps) -> Any:
    return dark_factory_server(EscalationQueue(tmp_path / 'esc'), git_ops=git_ops)


# ---------------------------------------------------------------------------
# step-1 (RED) / step-2 (GREEN): claim_warm_worktree happy path
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestClaimWarmWorktreeHappyPath:
    """claim_warm_worktree happy path — maps InteractiveWorktreeInfo 1:1."""

    async def test_claim_creates_warm_worktree(
        self, warm_repo: Path, git_ops: GitOps, server: Any,
    ) -> None:
        """Fresh claim: {path, branch, warm, base_ref} match the α contract."""
        rc, main_sha, _ = await _run(['git', 'rev-parse', 'main'], cwd=warm_repo)
        assert rc == 0, 'setup: rev-parse main failed'
        main_sha = main_sha.strip()

        res = await call_tool(
            server, 'claim_warm_worktree', slug='demo', project_root=str(warm_repo),
        )

        expected_path = git_ops.worktree_base / '_iact-demo'
        assert res == {
            'path': str(expected_path),
            'branch': 'task/demo',
            'warm': True,
            'base_ref': main_sha,
        }, f'unexpected claim_warm_worktree result: {res}'
        assert isinstance(res['path'], str), 'path must be a str, not a Path'

        rc_list, wt_list, _ = await _run(
            ['git', 'worktree', 'list', '--porcelain'], cwd=warm_repo,
        )
        assert rc_list == 0
        assert '_iact-demo' in wt_list, f'expected _iact-demo registered, got: {wt_list}'

    async def test_claim_forwards_start_ref(self, warm_repo: Path, server: Any) -> None:
        """start_ref is forwarded verbatim — base_ref reflects the pinned commit."""
        second_sha = await _commit_file(warm_repo, 'second.txt', 'x', 'second commit')

        res = await call_tool(
            server, 'claim_warm_worktree',
            slug='demo2', project_root=str(warm_repo), start_ref=second_sha,
        )

        assert res['base_ref'] == second_sha, (
            f'expected base_ref == start_ref {second_sha!r}, got {res["base_ref"]!r}'
        )


# ---------------------------------------------------------------------------
# step-3 (RED) / step-4 (GREEN): claim guards + error mapping
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestClaimWarmWorktreeGuards:
    """No-git-authority guard, project_root mismatch, exception mapping."""

    async def test_a_standalone_returns_error(self, tmp_path: Path) -> None:
        """(a) No git authority wired → {'error'}."""
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'))  # no git_ops
        result = await call_tool(
            server, 'claim_warm_worktree', slug='x', project_root=str(tmp_path),
        )
        assert 'error' in result, f'expected an error key, got: {result}'

    async def test_b_project_root_mismatch_creates_nothing(
        self, warm_repo: Path, server: Any,
    ) -> None:
        """(b) project_root mismatch → {'error'} mentioning mismatch, nothing created."""
        other = warm_repo.parent / 'not-the-repo'
        other.mkdir()

        result = await call_tool(
            server, 'claim_warm_worktree',
            slug='mismatch-slug', project_root=str(other),
        )

        assert 'error' in result, f'expected an error key, got: {result}'
        assert 'mismatch' in result['error'].lower(), (
            f"expected 'mismatch' in error message, got: {result['error']!r}"
        )

        rc_list, wt_list, _ = await _run(
            ['git', 'worktree', 'list', '--porcelain'], cwd=warm_repo,
        )
        assert '_iact-' not in wt_list, (
            f'no worktree should have been created on mismatch, got: {wt_list}'
        )

    async def test_c_maps_interactive_worktree_limit_error(
        self, warm_repo: Path, git_ops: GitOps, server: Any,
    ) -> None:
        """(c) create_interactive_worktree raising the cap error → {'error', reason}."""
        with patch.object(
            git_ops, 'create_interactive_worktree',
            AsyncMock(side_effect=InteractiveWorktreeLimitError('at cap: 2/2 _iact-* worktrees')),
        ) as create:
            result = await call_tool(
                server, 'claim_warm_worktree', slug='x', project_root=str(warm_repo),
            )

        create.assert_awaited_once_with('x', start_ref=None)
        assert 'error' in result, f'expected an error key, got: {result}'
        assert result.get('reason') == 'interactive_worktree_limit', (
            f'expected reason=interactive_worktree_limit, got: {result}'
        )

    async def test_d_maps_value_error(
        self, warm_repo: Path, git_ops: GitOps, server: Any,
    ) -> None:
        """(d) create_interactive_worktree raising ValueError (bad slug) → {'error', reason}."""
        with patch.object(
            git_ops, 'create_interactive_worktree',
            AsyncMock(side_effect=ValueError('bad slug')),
        ) as create:
            result = await call_tool(
                server, 'claim_warm_worktree', slug='x', project_root=str(warm_repo),
            )

        create.assert_awaited_once_with('x', start_ref=None)
        assert 'error' in result, f'expected an error key, got: {result}'
        assert result.get('reason') == 'invalid_slug', (
            f'expected reason=invalid_slug, got: {result}'
        )

    async def test_e_maps_runtime_error(
        self, warm_repo: Path, git_ops: GitOps, server: Any,
    ) -> None:
        """(e) create_interactive_worktree raising RuntimeError (git failure) → {'error', reason}."""
        with patch.object(
            git_ops, 'create_interactive_worktree',
            AsyncMock(side_effect=RuntimeError('git worktree add failed')),
        ) as create:
            result = await call_tool(
                server, 'claim_warm_worktree', slug='x', project_root=str(warm_repo),
            )

        create.assert_awaited_once_with('x', start_ref=None)
        assert 'error' in result, f'expected an error key, got: {result}'
        assert result.get('reason') == 'git_failure', (
            f'expected reason=git_failure, got: {result}'
        )

    async def test_f_seed_failure_is_still_a_fail_soft_success(self, tmp_path: Path) -> None:
        """warm=False (seed script exit != 0) is a SUCCESS — no 'error' key (α fail-soft contract)."""
        repo = seed_repo(tmp_path / 'repo')
        await _add_seed_script(repo, exit_code=1)
        git_ops = GitOps(GitConfig(), repo)
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), git_ops=git_ops)

        result = await call_tool(
            server, 'claim_warm_worktree', slug='cold', project_root=str(repo),
        )

        assert 'error' not in result, f'warm=False must still be a success, got: {result}'
        assert result['warm'] is False, f'expected warm=False (seed script exit 1), got: {result}'


# ---------------------------------------------------------------------------
# step-5 (RED) / step-6 (GREEN): release_warm_worktree by path — removal,
# idempotency, no-git-authority + project_root guards.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestReleaseWarmWorktreeRemoval:
    """release_warm_worktree by path: removes, is idempotent, guards no-git-authority/mismatch."""

    async def test_release_by_path_removes_worktree(
        self, warm_repo: Path, server: Any,
    ) -> None:
        claim = await call_tool(
            server, 'claim_warm_worktree', slug='rel1', project_root=str(warm_repo),
        )
        assert 'error' not in claim, f'setup: claim failed: {claim}'

        res = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=claim['path'], project_root=str(warm_repo),
        )

        assert res['removed'] is True, f'expected removed=True, got: {res}'
        rc_list, wt_list, _ = await _run(
            ['git', 'worktree', 'list', '--porcelain'], cwd=warm_repo,
        )
        assert rc_list == 0
        assert '_iact-rel1' not in wt_list, (
            f'expected _iact-rel1 gone from worktree list, got: {wt_list}'
        )

    async def test_release_by_path_is_idempotent(
        self, warm_repo: Path, server: Any,
    ) -> None:
        claim = await call_tool(
            server, 'claim_warm_worktree', slug='rel1b', project_root=str(warm_repo),
        )
        assert 'error' not in claim, f'setup: claim failed: {claim}'
        first = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=claim['path'], project_root=str(warm_repo),
        )
        assert first['removed'] is True, f'setup: first release failed: {first}'

        second = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=claim['path'], project_root=str(warm_repo),
        )

        assert second['removed'] is False, (
            f'expected removed=False on already-gone path, got: {second}'
        )
        # Regression: an already-gone *absolute path* must still resolve to
        # its canonical path/branch (path-mode), not be treated as one giant
        # branch-mode slug (which would previously yield path/branch values
        # derived from the whole path string).
        assert second['path'] == claim['path'], (
            f"expected path to still resolve to the claimed worktree path, "
            f"got: {second['path']!r} vs claimed {claim['path']!r}"
        )
        assert second['branch'] == 'task/rel1b', (
            f"expected branch derived from the path's basename, got: {second['branch']!r}"
        )

    async def test_release_failure_surfaces_stderr_detail(
        self, warm_repo: Path, server: Any,
    ) -> None:
        """A genuine (non-idempotent) removal failure carries a 'detail' with git's stderr."""
        never_claimed = warm_repo / '_iact-never-claimed'

        result = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=str(never_claimed), project_root=str(warm_repo),
        )

        assert result['removed'] is False, f'expected removed=False, got: {result}'
        assert result.get('detail'), (
            f'expected a non-empty detail explaining the removal failure, got: {result}'
        )

    async def test_release_standalone_returns_error(self, tmp_path: Path) -> None:
        """(i) No git authority wired → {'error'}."""
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'))  # no git_ops
        result = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=str(tmp_path / 'nonexistent'), project_root=str(tmp_path),
        )
        assert 'error' in result, f'expected an error key, got: {result}'

    async def test_release_project_root_mismatch_removes_nothing(
        self, warm_repo: Path, server: Any,
    ) -> None:
        """(ii) project_root mismatch → {'error'} and nothing removed."""
        claim = await call_tool(
            server, 'claim_warm_worktree', slug='rel2', project_root=str(warm_repo),
        )
        assert 'error' not in claim, f'setup: claim failed: {claim}'
        other = warm_repo.parent / 'not-the-repo'
        other.mkdir()

        result = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=claim['path'], project_root=str(other),
        )

        assert 'error' in result, f'expected an error key, got: {result}'
        rc_list, wt_list, _ = await _run(
            ['git', 'worktree', 'list', '--porcelain'], cwd=warm_repo,
        )
        assert '_iact-rel2' in wt_list, (
            f'expected _iact-rel2 still registered after mismatch, got: {wt_list}'
        )


# ---------------------------------------------------------------------------
# step-7 (RED) / step-8 (GREEN): release prunes a merged branch, keeps an
# unmerged one, and accepts branch-name input.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestReleaseWarmWorktreeBranchPrune:
    """Prune-if-merged after removal; branch-mode path_or_branch resolution."""

    async def test_a_merged_branch_is_pruned(
        self, warm_repo: Path, server: Any,
    ) -> None:
        """(a) task/mrg tip == main tip (already an ancestor) → pruned + gone."""
        claim = await call_tool(
            server, 'claim_warm_worktree', slug='mrg', project_root=str(warm_repo),
        )
        assert 'error' not in claim, f'setup: claim failed: {claim}'

        res = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=claim['path'], project_root=str(warm_repo),
        )

        assert res['branch_pruned'] is True, f'expected branch_pruned=True, got: {res}'
        rc, out, _ = await _run(['git', 'branch', '--list', 'task/mrg'], cwd=warm_repo)
        assert rc == 0
        assert out.strip() == '', f'expected task/mrg branch gone, got: {out!r}'

    async def test_b_unmerged_branch_is_kept(
        self, warm_repo: Path, server: Any,
    ) -> None:
        """(b) task/wip has a commit beyond main → branch_pruned False, kept."""
        claim = await call_tool(
            server, 'claim_warm_worktree', slug='wip', project_root=str(warm_repo),
        )
        assert 'error' not in claim, f'setup: claim failed: {claim}'
        await _commit_file(Path(claim['path']), 'wip.txt', 'x', 'wip commit')

        res = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch=claim['path'], project_root=str(warm_repo),
        )

        assert res['branch_pruned'] is False, f'expected branch_pruned=False, got: {res}'
        rc, out, _ = await _run(['git', 'branch', '--list', 'task/wip'], cwd=warm_repo)
        assert rc == 0
        assert 'task/wip' in out, f'expected task/wip branch kept, got: {out!r}'

    async def test_c_release_by_branch_name(
        self, warm_repo: Path, server: Any,
    ) -> None:
        """(c) path_or_branch='task/bybr' (branch-mode) resolves + removes."""
        claim = await call_tool(
            server, 'claim_warm_worktree', slug='bybr', project_root=str(warm_repo),
        )
        assert 'error' not in claim, f'setup: claim failed: {claim}'

        res = await call_tool(
            server, 'release_warm_worktree',
            path_or_branch='task/bybr', project_root=str(warm_repo),
        )

        assert res['removed'] is True, f'expected removed=True, got: {res}'
        rc_list, wt_list, _ = await _run(
            ['git', 'worktree', 'list', '--porcelain'], cwd=warm_repo,
        )
        assert rc_list == 0
        assert '_iact-bybr' not in wt_list, (
            f'expected _iact-bybr gone from worktree list, got: {wt_list}'
        )


# ---------------------------------------------------------------------------
# clear_verify_host_quarantine (moved from escalation/tests): a thin delegate to
# Harness.clear_verify_host_quarantine, whose behaviour is pinned in
# orchestrator/tests/test_verify_host_skew_bench.py.
# ---------------------------------------------------------------------------


class _FakeQuarantineHarness:
    def __init__(self, outcome: dict[str, Any]) -> None:
        self.outcome = outcome
        self.cleared: list[str] = []

    async def clear_verify_host_quarantine(self, host: str) -> dict[str, Any]:
        self.cleared.append(host)
        return self.outcome


async def _call_clear(server: Any, **kwargs: Any) -> dict[str, Any]:
    return await call_tool(server, 'clear_verify_host_quarantine', **kwargs)


@pytest.mark.asyncio
async def test_the_tool_hands_the_host_to_the_orchestrator_and_returns_its_outcome(queue):
    outcome = {'host': 'laptop', 'cleared': True, 'quarantine_class': 'skew', 'was_sticky': True}
    harness = _FakeQuarantineHarness(outcome)

    result = await _call_clear(
        dark_factory_server(
            queue,
            ops=StubHarnessOps(clear_verify_host_quarantine=harness.clear_verify_host_quarantine),
        ),
        host='laptop',
    )

    assert result == outcome
    assert harness.cleared == ['laptop']


# ---------------------------------------------------------------------------
# recover_agent_attempt / abandon_agent_attempt: the arguments are parsed here,
# and what an attempt may do next is test_agent_recovery.py's.
# ---------------------------------------------------------------------------

_REQUEST = '0f0e0d0c-0b0a-4908-8706-050403020100'
_ATTEMPT = {'request_id': _REQUEST, 'generation': 3, 'operator': 'leo', 'reason': 'the disk died'}
_LOSS = {**_ATTEMPT, 'loss': 'one review'}
_PROOF = {'termination_kind': 'host_isolated', 'termination_evidence': 'powered off'}


class _FakeRecovery:
    def __init__(self) -> None:
        self.asked: list[tuple[Any, ...]] = []

    async def recover(
        self, ref: RequestRef, *, operator: str, reason: str, effects: dict[str, EffectOutcome],
    ) -> dict[str, Any]:
        self.asked.append((ref, operator, reason, effects))
        return {'resolved': True}

    async def abandon(self, ref: RequestRef, order: AbandonOrder) -> dict[str, Any]:
        self.asked.append((ref, order))
        return {'resolved': True}


@pytest.mark.asyncio
class TestTheAgentAttemptTools:
    async def _call(self, queue: EscalationQueue, tool: str, **arguments: Any) -> tuple[dict[str, Any], list[tuple[Any, ...]]]:
        recovery = _FakeRecovery()
        ops = StubHarnessOps(recover_agent_attempt=recovery.recover, abandon_agent_attempt=recovery.abandon)
        return await call_tool(dark_factory_server(queue, ops=ops), tool, **arguments), recovery.asked

    async def test_recover_hands_the_exact_request_on(self, queue: EscalationQueue) -> None:
        answer, asked = await self._call(queue, 'recover_agent_attempt', **_ATTEMPT)
        assert answer == {'resolved': True}
        assert asked == [(RequestRef(request_id=uuid.UUID(_REQUEST), generation=3), 'leo', 'the disk died', {})]

    async def test_recover_hands_on_what_each_call_did(self, queue: EscalationQueue) -> None:
        answer, asked = await self._call(
            queue, 'recover_agent_attempt', **_ATTEMPT, effects={'call-1': 'applied', 'call-2': 'not_applied'})
        assert answer == {'resolved': True}
        [(*_, effects)] = asked
        assert effects == {'call-1': EffectOutcome.APPLIED, 'call-2': EffectOutcome.NOT_APPLIED}

    async def test_abandon_hands_the_whole_order_on(self, queue: EscalationQueue) -> None:
        answer, asked = await self._call(
            queue, 'abandon_agent_attempt', **_LOSS, **_PROOF, effects={'call-1': 'not_applied'}, discard_copy=True)
        assert answer == {'resolved': True}
        [(ref, order)] = asked
        assert ref.generation == 3
        assert order == AbandonOrder(
            operator='leo', reason='the disk died', loss='one review',
            termination=Termination(kind=TerminationKind.HOST_ISOLATED, evidence='powered off'),
            effects={'call-1': EffectOutcome.NOT_APPLIED}, discard_copy=True)

    @pytest.mark.parametrize(('tool', 'arguments', 'named'), [
        ('recover_agent_attempt', {**_ATTEMPT, 'request_id': '0f0e'}, 'request_id'),
        ('recover_agent_attempt', {**_ATTEMPT, 'generation': 0}, 'generation'),
        ('recover_agent_attempt', {**_ATTEMPT, 'operator': ' '}, 'operator'),
        ('recover_agent_attempt', {**_ATTEMPT, 'effects': {'call-1': 'maybe'}}, 'effects[call-1]'),
        ('recover_agent_attempt', {**_ATTEMPT, 'effects': {'call-1': 'unknown'}}, 'effects[call-1]'),
        ('abandon_agent_attempt', {**_LOSS, **_PROOF, 'effects': {'call-1': 'unknown'}}, 'effects[call-1]'),
        ('abandon_agent_attempt', {**_LOSS, **_PROOF, 'loss': ''}, 'loss'),
        ('abandon_agent_attempt', {**_LOSS, **_PROOF, 'termination_kind': 'vanished'}, 'termination_kind'),
        ('abandon_agent_attempt', {**_LOSS, 'termination_kind': 'host_isolated'}, 'termination_evidence'),
        ('abandon_agent_attempt', {**_LOSS, 'termination_evidence': 'powered off'}, 'termination_kind'),
        ('abandon_agent_attempt', {**_LOSS, **_PROOF, 'effects': {'call-1': 'maybe'}}, 'effects'),
    ])
    async def test_a_malformed_argument_is_named_and_nothing_is_asked(
        self, queue: EscalationQueue, tool: str, arguments: dict[str, Any], named: str,
    ) -> None:
        answer, asked = await self._call(queue, tool, **arguments)
        assert named in answer['error']
        assert answer['code'] == 'malformed_request'
        assert asked == []


@pytest.mark.asyncio
class TestRunAgentTrial:
    async def test_hands_the_host_and_the_role_on(self, queue: EscalationQueue) -> None:
        async def trial(host: str, role: str) -> dict[str, Any]:
            return {'error': f'{host} is benched for {role}', 'code': 'refused'}
        server = dark_factory_server(queue, ops=StubHarnessOps(run_agent_trial=trial))
        answer = await call_tool(server, 'run_agent_trial', host='box', role='reviewer_comprehensive')
        assert answer == {'error': 'box is benched for reviewer_comprehensive', 'code': 'refused'}

    @pytest.mark.parametrize('blank', ['host', 'role'])
    async def test_a_blank_argument_is_named_and_nothing_is_tried(self, queue: EscalationQueue, blank: str) -> None:
        server = dark_factory_server(queue, ops=StubHarnessOps())
        answer = await call_tool(
            server, 'run_agent_trial', **{'host': 'box', 'role': 'reviewer_comprehensive', blank: ' '})
        assert blank in answer['error']
        assert answer['code'] == 'malformed_request'


# ---------------------------------------------------------------------------
# get_task_runtime_state (moved from escalation/tests): Harness.task_runtime_snapshot()
# projected onto shared.task_runtime_state's wire model. PRD
# plans/dashboard-task-runtime-endpoint-prd.md task beta.
# ---------------------------------------------------------------------------


async def _call_get_task_runtime_state(server: Any) -> dict[str, Any]:
    return await call_tool(server, 'get_task_runtime_state')


# A pooled (lane-assigned) success entry — all 9 TaskRuntimeState attributes.
_POOLED_ENTRY = TaskRuntimeState(
    task_id=42,
    has_worktree=True,
    loops=3,
    attempts=1,
    started='2026-07-16T00:00:00+00:00',
    lane='_lane-3',
    phase='EXECUTE',
    lane_state='assigned',
    error=None,
)
_POOLED_EXPECTED = {
    'task_id': 42,
    'has_worktree': True,
    'loops': 3,
    'attempts': 1,
    'started': '2026-07-16T00:00:00+00:00',
    'lane': '_lane-3',
    'phase': 'EXECUTE',
    'lane_state': 'assigned',
    'error': None,
    'queued_work': None,
}

# A non-pooled success entry — lane/lane_state are None, distinct from a
# lane-assigned task.
_NON_POOLED_ENTRY = TaskRuntimeState(
    task_id=7,
    has_worktree=True,
    loops=2,
    attempts=0,
    started='2026-07-16T00:00:00+00:00',
    lane=None,
    phase='PLAN',
    lane_state=None,
    error=None,
)
_NON_POOLED_EXPECTED = {
    'task_id': 7,
    'has_worktree': True,
    'loops': 2,
    'attempts': 0,
    'started': '2026-07-16T00:00:00+00:00',
    'lane': None,
    'phase': 'PLAN',
    'lane_state': None,
    'error': None,
    'queued_work': None,
}

# A per-task artifact READ FAILURE entry — loops/attempts/phase/started are
# None (never fabricated to 0/'PLAN'); lane/lane_state/has_worktree stay
# populated since they are sourced independently of the failed artifact read
# (mirrors orchestrator.task_runtime.TaskRuntimeState's docstring).
_HONEST_FAILURE_ENTRY = TaskRuntimeState(
    task_id=13,
    has_worktree=True,
    loops=None,
    attempts=None,
    started=None,
    lane='_lane-9',
    phase=None,
    lane_state='quarantined',
    error='RuntimeError: boom',
)
_HONEST_FAILURE_EXPECTED = {
    'task_id': 13,
    'has_worktree': True,
    'loops': None,
    'attempts': None,
    'started': None,
    'lane': '_lane-9',
    'phase': None,
    'lane_state': 'quarantined',
    'error': 'RuntimeError: boom',
    'queued_work': None,
}

# An entry that omits `error` entirely (every other fixture in this suite
# sets it explicitly) -- served through TaskRuntimeState's `error=None` default.
_NO_ERROR_ENTRY = TaskRuntimeState(
    task_id=21,
    has_worktree=False,
    loops=0,
    attempts=0,
    started=None,
    lane=None,
    phase='PLAN',
    lane_state=None,
)

# An out-of-vocab `phase` -- today's orchestrator source (_derive_phase)
# only ever emits 'PLAN'/'EXECUTE'/'DONE', but the source types phase as
# free-form str while the wire model narrows it to a Literal. Pins the
# tool's behavior at that boundary: isolated per-task degradation, not a
# whole-snapshot failure.
_BOGUS_PHASE_ENTRY = TaskRuntimeState(
    task_id=99,
    has_worktree=True,
    loops=5,
    attempts=2,
    started='2026-07-16T00:00:00+00:00',
    lane='_lane-1',
    phase='VERIFY',
    lane_state='assigned',
    error=None,
)

# An out-of-vocab `lane_state` -- today's _LANE_STATE_MAP only ever emits
# 'assigned'/'quarantined'/'released', same boundary concern as phase above.
_BOGUS_LANE_STATE_ENTRY = TaskRuntimeState(
    task_id=100,
    has_worktree=True,
    loops=1,
    attempts=0,
    started='2026-07-16T00:00:00+00:00',
    lane='_lane-2',
    phase='PLAN',
    lane_state='weird',
    error=None,
)


@pytest.mark.asyncio
class TestGetTaskRuntimeStateTool:
    """get_task_runtime_state — the projection onto the wire."""

    async def test_projects_pooled_and_non_pooled_entries(self, tmp_path: Path):
        harness = StubHarnessOps(
            task_runtime_snapshot=lambda: [_POOLED_ENTRY, _NON_POOLED_ENTRY],
        )
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        assert result['offline'] is False
        assert result['tasks'] == [_POOLED_EXPECTED, _NON_POOLED_EXPECTED]

    async def test_projects_honest_failure_entry_without_coercion(self, tmp_path: Path):
        harness = StubHarnessOps(
            task_runtime_snapshot=lambda: [_HONEST_FAILURE_ENTRY],
        )
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        assert result['tasks'] == [_HONEST_FAILURE_EXPECTED]
        entry = result['tasks'][0]
        # Explicit not-coerced assertions (belt-and-braces on top of the
        # dict-equality check above): a read failure must never be silently
        # fabricated into an honest-looking 0 / 'PLAN'.
        assert entry['loops'] is None
        assert entry['attempts'] is None
        assert entry['phase'] is None
        assert entry['started'] is None
        assert entry['error'] == 'RuntimeError: boom'

    async def test_an_entry_built_without_error_serves_null(self, tmp_path: Path):
        """An entry built without `error` serves null: TaskRuntimeState's
        default, never a fabricated diagnostic."""
        harness = StubHarnessOps(
            task_runtime_snapshot=lambda: [_NO_ERROR_ENTRY],
        )
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        assert result['tasks'][0]['error'] is None

    async def test_out_of_vocab_phase_degrades_to_isolated_error_entry(self, tmp_path: Path):
        """A `phase` outside the wire model's Literal vocabulary (the
        orchestrator source types it as free-form str -- see
        `_project_task_runtime_entry`'s docstring) must not raise and take
        down the whole snapshot. The offending task degrades to an honest
        per-task error entry; a healthy task in the same call is unaffected."""
        harness = StubHarnessOps(
            task_runtime_snapshot=lambda: [_BOGUS_PHASE_ENTRY, _POOLED_ENTRY],
        )
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        assert result['offline'] is False
        bogus, healthy = result['tasks']
        assert bogus['task_id'] == 99
        assert bogus['has_worktree'] is True
        assert bogus['loops'] is None
        assert bogus['attempts'] is None
        assert bogus['started'] is None
        assert bogus['lane'] is None
        assert bogus['phase'] is None
        assert bogus['lane_state'] is None
        assert bogus['error'] is not None
        assert 'wire-contract violation' in bogus['error']
        # Isolation: the next task in the same snapshot still renders normally.
        assert healthy == _POOLED_EXPECTED

    async def test_out_of_vocab_lane_state_degrades_to_isolated_error_entry(self, tmp_path: Path):
        """Same boundary as phase above, for `lane_state`."""
        harness = StubHarnessOps(
            task_runtime_snapshot=lambda: [_BOGUS_LANE_STATE_ENTRY],
        )
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        bogus = result['tasks'][0]
        assert bogus['task_id'] == 100
        assert bogus['has_worktree'] is True
        assert bogus['loops'] is None
        assert bogus['attempts'] is None
        assert bogus['started'] is None
        assert bogus['lane'] is None
        assert bogus['phase'] is None
        assert bogus['lane_state'] is None
        assert bogus['error'] is not None
        assert 'wire-contract violation' in bogus['error']


class _AttemptState(StrEnum):
    """A str-valued stand-in for orchestrator.attempt_register.AttemptState."""

    WORKING = 'working'
    SEALED = 'sealed'
    BOGUS = 'bogus'


def _edge(task_id: str, attempt: int, kind: EdgeKind, state: _AttemptState) -> types.SimpleNamespace:
    return types.SimpleNamespace(task_id=task_id, attempt=attempt, kind=kind, state=state)


def _with_queued_work(entry: TaskRuntimeState, **facet: Any) -> TaskRuntimeState:
    return replace(entry, queued_work=QueuedWorkView(**facet))


@pytest.mark.asyncio
class TestQueuedWorkFacet:
    """The start-on-queued-work facet (task 12593) carried onto the wire."""

    async def test_facet_is_served_as_the_queued_work_entry_json(self, tmp_path: Path):
        lock = _edge('41', 3, EdgeKind.LOCK, _AttemptState.SEALED)
        dependency = _edge('40', 2, EdgeKind.DEPENDENCY, _AttemptState.WORKING)
        entry = _with_queued_work(
            _NON_POOLED_ENTRY,
            built_on=(dependency, lock),
            sealed_holders=types.MappingProxyType({'f.py': ('41',)}),
            merge_entry_wait=(lock,),
        )
        harness = StubHarnessOps(task_runtime_snapshot=lambda: [entry])
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        lock_json = {'task_id': '41', 'attempt': 3, 'kind': 'lock', 'state': 'sealed'}
        assert result['tasks'] == [{
            **_NON_POOLED_EXPECTED,
            'queued_work': {
                'built_on': [
                    {'task_id': '40', 'attempt': 2, 'kind': 'dependency', 'state': 'working'},
                    lock_json,
                ],
                'sealed_holders': {'f.py': ['41']},
                'merge_entry_wait': [lock_json],
            },
        }]

    async def test_an_entry_without_queued_work_serves_null(self, tmp_path: Path):
        harness = StubHarnessOps(task_runtime_snapshot=lambda: [_NON_POOLED_ENTRY])
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        assert result['tasks'][0]['queued_work'] is None

    async def test_out_of_vocab_edge_state_degrades_to_isolated_error_entry(self, tmp_path: Path):
        bogus = _with_queued_work(
            _NON_POOLED_ENTRY,
            built_on=(_edge('41', 3, EdgeKind.LOCK, _AttemptState.BOGUS),),
            sealed_holders={},
            merge_entry_wait=(),
        )
        harness = StubHarnessOps(task_runtime_snapshot=lambda: [bogus, _POOLED_ENTRY])
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        degraded, healthy = result['tasks']
        assert degraded['task_id'] == 7
        assert degraded['queued_work'] is None
        assert degraded['loops'] is None
        assert 'wire-contract violation' in degraded['error']
        assert healthy == _POOLED_EXPECTED

    async def test_a_real_queued_work_view_projects_onto_the_wire(self, tmp_path: Path):
        """The orchestrator's own view, not a stand-in, passes the projection unchanged."""
        register = AttemptRegister()
        sealed = register.create('41', AttemptOrigin.CLAIM)
        register.seal(sealed)
        working = register.create('40', AttemptOrigin.CLAIM)
        mine = register.create('7', AttemptOrigin.CLAIM)
        facet = queued_work_view(
            '7',
            phase=WorkflowState.MERGE,
            attempts=register,
            edges=(
                Edge(attempt=mine, built_on=sealed, kind=EdgeKind.LOCK),
                Edge(attempt=mine, built_on=working, kind=EdgeKind.DEPENDENCY),
            ),
            holder_roles={'f.py': HolderRoles(writers=('7',), sealed=('41',))},
            held_keys=('f.py',),
        )
        entry = replace(_NON_POOLED_ENTRY, queued_work=facet)
        harness = StubHarnessOps(task_runtime_snapshot=lambda: [entry])
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=harness)
        result = await _call_get_task_runtime_state(server)
        edges = [
            {'task_id': '41', 'attempt': sealed.serial, 'kind': 'lock', 'state': 'sealed'},
            {'task_id': '40', 'attempt': working.serial, 'kind': 'dependency', 'state': 'working'},
        ]
        assert result['tasks'][0]['queued_work'] == {
            'built_on': edges,
            'sealed_holders': {'f.py': ['41']},
            'merge_entry_wait': edges,
        }
        assert result['tasks'][0]['error'] is None


# ---------------------------------------------------------------------------
# reload_config through a REAL Harness (moved from escalation/tests, task 2008 δ):
# tool -> Harness.reload_config -> apply_reload -> a real on-disk config file.
# ---------------------------------------------------------------------------


def _make_reload_harness(tmp_path: Path, monkeypatch) -> tuple[Harness, Path]:
    """Build a real Harness whose config loads off an on-disk orchestrator.yaml.

    Replicated (not imported) from
    orchestrator/tests/test_config_reload_integration_gate.py's helper of
    the same name: harness-reload test helpers are replicated rather than
    cross-imported by established convention (see that module's docstring).
    Both env vars are set here, re-establishing ``ORCH_CONFIG_PATH`` after
    conftest's autouse ``_isolate_orch_config`` deletes it.
    """
    config_path = tmp_path / 'orchestrator.yaml'
    config_path.write_text(yaml.safe_dump({
        'models': {'implementer': 'sonnet'},
        'max_concurrent_tasks': 5,
    }))
    monkeypatch.setenv('ORCH_CONFIG_PATH', str(config_path))
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(tmp_path))

    config = load_config()
    harness = Harness(config)
    harness._run_store = MagicMock(spec=RunStore)
    harness._run_id = 'run-test-0001'
    harness.event_store = EventStore(tmp_path / 'events.db', 'run-test-0001')
    return harness, config_path


def _edit_yaml(path: Path, dotted_leaf: str, value: Any) -> None:
    """Rewrite one dotted leaf on the YAML file at *path*, preserving the rest."""
    data = yaml.safe_load(path.read_text()) or {}
    node = data
    parts = dotted_leaf.split('.')
    for part in parts[:-1]:
        node = node.setdefault(part, {})
    node[parts[-1]] = value
    path.write_text(yaml.safe_dump(data))


@pytest.mark.asyncio
class TestReloadConfigToolIntegration:
    """reload_config MCP tool driven end-to-end through a REAL harness (task 2008 δ).

    TestReloadConfigTool below proves the tool is a verbatim delegate using a
    StubHarnessOps. This proves the delegate target is a REAL Harness whose
    reload_config() drives the real apply_reload/load_config stack end to
    end — the surface actually observable through the tool response.
    """

    async def test_tool_returns_verbatim_report_from_real_harness(
        self, tmp_path: Path, monkeypatch,
    ) -> None:
        harness, config_path = _make_reload_harness(tmp_path, monkeypatch)
        queue = EscalationQueue(tmp_path / 'esc')
        server = dark_factory_server(queue, ops=harness)

        live_implementer = harness.config.models.implementer
        new_implementer = 'opus' if live_implementer != 'opus' else 'sonnet'
        live_mct = harness.config.max_concurrent_tasks

        # One allowlisted (models.implementer) + one non-allowlisted
        # (max_concurrent_tasks) edit in the same reload — exercises both
        # dispositions through the tool response in one call.
        _edit_yaml(config_path, 'models.implementer', new_implementer)
        _edit_yaml(config_path, 'max_concurrent_tasks', live_mct + 1)

        result = await call_tool(server, 'reload_config')

        assert result['reloaded'] is True
        assert result['config_path'] == str(config_path)
        assert result['applied'] == {
            'models.implementer': {'old': live_implementer, 'new': new_implementer},
        }
        assert result['restart_required'] == {
            'max_concurrent_tasks': {'old': live_mct, 'new': live_mct + 1},
        }
        assert result['error'] is None

        assert harness.config.models.implementer == new_implementer, (
            'the allowlisted leaf must be mutated on the real harness config'
        )
        assert harness.config.max_concurrent_tasks == live_mct, (
            'the non-allowlisted leaf must NOT be mutated on the real harness config (I2)'
        )


# ---------------------------------------------------------------------------
# Operator halt / resume / reload tools (moved from escalation/tests/test_server.py)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestOperatorHaltTools:
    """halt_merge_queue / halt_scheduler — operator-only halt-direction tools.

    Siblings of unhalt_merge_queue / resume_scheduler.  Each requires a
    non-empty reason and forwards the stripped reason to the harness.  Restriction from autonomous agents is by
    allow-list omission (see test_roles_operator_tools.py), not a server gate.
    """

    async def test_tools_registered(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        server: Any = dark_factory_server(queue)
        assert await server.get_tool('halt_merge_queue') is not None
        assert await server.get_tool('halt_scheduler') is not None

    # ── halt_merge_queue ──────────────────────────────────────────────────

    async def test_halt_merge_queue_forwards_stripped_reason(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        calls: list[str] = []

        def _halt(reason: str) -> dict[str, Any]:
            calls.append(reason)
            return {'halted': True, 'reason': reason}

        stub_harness = StubHarnessOps(halt_merge_queue=_halt)
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'halt_merge_queue', reason='  infra incident  ')

        assert calls == ['infra incident'], 'reason must be forwarded stripped'
        assert result == {'halted': True, 'reason': 'infra incident'}

    async def test_halt_merge_queue_rejects_empty_reason(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        called: list[str] = []
        stub_harness = StubHarnessOps(
            halt_merge_queue=lambda r: called.append(r),
        )
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'halt_merge_queue', reason='   ')

        assert result['halted'] is False
        assert 'reason' in result['error']
        assert called == [], 'harness must NOT be invoked on an empty reason'

    # ── unhalt_merge_queue ────────────────────────────────────────────────

    async def test_unhalt_merge_queue_forwards_stripped_reason(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        calls: list[str] = []

        def _unhalt(reason: str) -> dict[str, Any]:
            calls.append(reason)
            return {'unhalted': True, 'reason': reason}

        stub_harness = StubHarnessOps(force_unhalt_merge_queue=_unhalt)
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'unhalt_merge_queue', reason='  orphaned halt  ')

        assert calls == ['orphaned halt'], 'reason must be forwarded stripped'
        assert result == {'unhalted': True, 'reason': 'orphaned halt'}

    async def test_unhalt_merge_queue_rejects_empty_reason(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        called: list[str] = []
        stub_harness = StubHarnessOps(
            force_unhalt_merge_queue=lambda r: called.append(r),
        )
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'unhalt_merge_queue', reason='   ')

        assert result == {'unhalted': False, 'error': 'reason is required for audit'}
        assert called == [], 'harness must NOT be invoked on an empty reason'

    # ── halt_scheduler ────────────────────────────────────────────────────

    async def test_halt_scheduler_forwards_stripped_reason(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        calls: list[str] = []

        async def _force_halt(reason: str) -> dict[str, Any]:
            calls.append(reason)
            return {
                'halted': True, 'was_paused': False,
                'prior_reason': None, 'reason': reason,
            }

        stub_harness = StubHarnessOps(force_halt_scheduler=_force_halt)
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'halt_scheduler', reason='  bad deploy  ')

        assert calls == ['bad deploy'], 'reason must be forwarded stripped'
        assert result['halted'] is True
        assert result['reason'] == 'bad deploy'

    async def test_halt_scheduler_rejects_empty_reason(
        self, tmp_path: Path,
    ) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        called: list[str] = []

        async def _force_halt(reason: str) -> dict[str, Any]:
            called.append(reason)
            return {}

        stub_harness = StubHarnessOps(force_halt_scheduler=_force_halt)
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'halt_scheduler', reason='')

        assert result['halted'] is False
        assert 'reason' in result['error']
        assert called == [], 'harness must NOT be invoked on an empty reason'

    # ── resume_scheduler ──────────────────────────────────────────────────

    @staticmethod
    def _resume_stub(
        reply: dict[str, Any] | None = None,
    ) -> tuple[StubHarnessOps, list[tuple[str, str]]]:
        calls: list[tuple[str, str]] = []

        async def _force_resume(reason: str, *, pause_class: str) -> dict[str, Any]:
            calls.append((reason, pause_class))
            return reply if reply is not None else {'resumed': True, 'reason': reason}

        return StubHarnessOps(force_resume_scheduler=_force_resume), calls

    async def test_resume_scheduler_registered(self, tmp_path: Path) -> None:
        server: Any = dark_factory_server(EscalationQueue(tmp_path / 'esc'))
        assert await server.get_tool('resume_scheduler') is not None

    async def test_resume_scheduler_rejects_empty_reason(self, tmp_path: Path) -> None:
        stub_harness, calls = self._resume_stub()
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=stub_harness)

        result = await call_tool(server, 'resume_scheduler', reason='  ')

        assert result == {'resumed': False, 'error': 'reason is required for audit'}
        assert calls == [], 'harness must NOT be invoked on an empty reason'

    async def test_resume_scheduler_defaults_to_the_operator_class(
        self, tmp_path: Path,
    ) -> None:
        stub_harness, calls = self._resume_stub()
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=stub_harness)

        await call_tool(server, 'resume_scheduler', reason='  all clear  ')

        assert calls == [('all clear', 'operator')]

    @pytest.mark.parametrize(
        'reply',
        [
            {'resumed': True, 'cleared': True, 'pause_class': 'cost_ceiling'},
            {'resumed': False, 'error': "'bogus' is not a pause class"},
        ],
        ids=['cleared', 'harness-error'],
    )
    async def test_resume_scheduler_forwards_an_explicit_class_and_returns_the_reply(
        self, tmp_path: Path, reply: dict[str, Any],
    ) -> None:
        stub_harness, calls = self._resume_stub(reply)
        server = dark_factory_server(EscalationQueue(tmp_path / 'esc'), ops=stub_harness)

        result = await call_tool(
            server, 'resume_scheduler', reason='ceiling raised', pause_class='cost_ceiling',
        )

        assert calls == [('ceiling raised', 'cost_ceiling')]
        assert result == reply


@pytest.mark.asyncio
class TestReloadConfigTool:
    """reload_config — operator-only config hot-reload trigger (task 2007, PRD gamma).

    Unlike halt_scheduler / halt_merge_queue, this tool takes NO parameters: it
    always re-reads the process's own ORCH_CONFIG_PATH, so a reload can never
    retarget the orchestrator at another project.  It is a verbatim delegate
    to ``harness.reload_config()`` (task 2006), which does
    the actual load/apply/audit work.  Restriction from autonomous agents is by
    allow-list omission (see test_roles_operator_tools.py), not a server gate.
    """

    async def test_tool_registered(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        server: Any = dark_factory_server(queue)
        assert await server.get_tool('reload_config') is not None

    async def test_wired_path_returns_report_verbatim(self, tmp_path: Path) -> None:
        queue = EscalationQueue(tmp_path / 'esc')
        calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        canned_report = {
            'reloaded': True,
            'config_path': '/x/orchestrator.yaml',
            'applied': {'some_field': 'new_value'},
            'restart_required': {},
            'unchanged': 3,
            'error': None,
        }

        async def _reload_config(*args: Any, **kwargs: Any) -> dict[str, Any]:
            calls.append((args, kwargs))
            return canned_report

        stub_harness = StubHarnessOps(reload_config=_reload_config)
        server = dark_factory_server(queue, ops=stub_harness)

        result = await call_tool(server, 'reload_config')

        assert result == canned_report, 'must return the harness report verbatim'
        assert calls == [((), {})], 'harness.reload_config must be awaited exactly once with no arguments'


# ---------------------------------------------------------------------------
# get_warm_lane_status: the degraded answers (the live pool is exercised in
# test_harness_ops_tools_wiring.py)
# ---------------------------------------------------------------------------

_WARM_LANE_STATUS_KEYS = set(WarmLaneStatusAnswer.model_fields)


@pytest.mark.asyncio
async def test_get_warm_lane_status_without_git_authority_answers_unavailable(queue) -> None:
    answer = await call_tool(dark_factory_server(queue), 'get_warm_lane_status')

    reason = answer['unavailable_reason']
    assert isinstance(reason, str) and reason
    assert answer == {
        'enabled': False,
        'unavailable_reason': reason,
        'census': None,
        'lanes': [],
        'records_error': None,
    }


@pytest.mark.asyncio
async def test_get_warm_lane_status_with_the_pool_disabled_answers_unavailable(
    tmp_path: Path, server: Any,
) -> None:
    no_git_server = dark_factory_server(EscalationQueue(tmp_path / 'no-git-esc'))
    no_git = await call_tool(no_git_server, 'get_warm_lane_status')

    answer = await call_tool(server, 'get_warm_lane_status')

    assert set(answer) == _WARM_LANE_STATUS_KEYS
    assert answer['enabled'] is False
    assert answer['census'] is None
    assert answer['lanes'] == []
    assert answer['records_error'] is None
    assert isinstance(answer['unavailable_reason'], str) and answer['unavailable_reason']
    assert answer['unavailable_reason'] != no_git['unavailable_reason']
