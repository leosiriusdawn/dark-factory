"""Halt-owner contracts for the single-task ``_handle_*`` merge-halt handlers.

All five handlers share ONE shape: ESCALATE WITHOUT WAITING.  They are
``_handle_wip_conflict`` (BLOCKED, plus a durable ``merge_retry_pending``
stamp so the re-dispatch after resolution goes straight back to the merge),
``_handle_wip_recovery`` (DONE: the merge already landed) and the trio
``_handle_stash_failed`` / ``_handle_unmerged_state`` /
``_handle_wip_recovery_no_advance`` (BLOCKED).  Each files the halt-owning L1
through ``_file_halt_owning_l1`` and returns at once, so the slot, the lane and
the merge queue are never held on an unbounded wait (spec
``docs/task-escalation-state-spec.md`` §7.9 / §8-E3, INV-6 + INV-7; task 3537
for the trio, task 4838 for the other two).

The cancellation contract is therefore the INVERSE of task 1448's old
waiting-shape hardening: there is no in-handler await to interrupt and no
cleanup to run, so an exit must NEVER unhalt — the sole unhalt edge is the
durable record's resolution.  See the tombstone comment mid-module and
``test_trio_cancellation_never_unhalts``.

See: task 1448 (Protect merge-queue halt owner registration from workflow
cancellation), task 1765 (orphan-halt guards), task 2758 (stash_failed),
task 3537 (merge-halt trio escalates-and-blocks), task 4838 (the last two
waiting handlers converted; ``_submit_halt_escalation_and_wait`` deleted).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import subprocess
from dataclasses import replace
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _workflow_helpers import FakeBriefing, FakeMcp, FakeScheduler
from escalation.queue import EscalationQueue

from orchestrator.config import OrchestratorConfig
from orchestrator.escalation_moot import (
    MootClass,
    MootEvidence,
    MootReason,
    SubjectState,
    Verdict,
    judge,
    moot_class,
)
from orchestrator.event_store import EventType
from orchestrator.merge_halt_escalation import MERGE_HALT_CATEGORIES
from orchestrator.merge_lane.worker import MergeOutcome
from orchestrator.scheduler import TaskAssignment
from orchestrator.triage_text import clip_summary
from orchestrator.workflow import _ORPHAN_HALT_NO_QUEUE_TOKENS, TaskWorkflow, WorkflowOutcome

# medium: ``_handle_wip_conflict`` stamps ``merge_retry_pending``, which reads
# the worktree HEAD with one ``git rev-parse`` (docs/test-cost-classes.md).
pytestmark = pytest.mark.medium


class _FakeMergeWorker:
    """Minimal halt-owner state machine — same contract as MergeWorker.

    Mirrors test_halt_owner._FakeMergeWorker, ``_owner`` included so the two
    doubles of one contract read the same, and extends it to:
    - accept an optional ``reason`` keyword on ``unhalt_wip``
    - record the most-recent reason as ``last_unhalt_reason`` for assertion
    - offer :meth:`force_owner` for the two rows that need a FOREIGN owner
    """

    def __init__(self) -> None:
        self._halted = False
        self._owner: str | None = None
        self.last_unhalt_reason: str | None = None

    @property
    def is_wip_halted(self) -> bool:
        return self._halted

    @property
    def halt_owner_esc_id(self) -> str | None:
        return self._owner

    def halt_for_wip(self, reason: str) -> None:
        self._halted = True
        self._owner = None

    def set_halt_owner(self, esc_id: str) -> None:
        assert self._owner is None, (
            f'halt owner already set to {self._owner!r}, '
            f'refusing to overwrite with {esc_id!r}'
        )
        self._owner = esc_id

    def force_owner(self, esc_id: str) -> None:
        """Plant *esc_id* as the owner, bypassing the collision assertion.

        The foreign-owner rows need a halt ALREADY owned by someone else
        before the code under test runs — the one state :meth:`set_halt_owner`
        exists to refuse.  A named seam says that; a write to this double's
        ``_owner`` said only "reached inside".

        Deliberately a METHOD and not a writable public owner attribute: the
        real worker exposes ``halt_owner_esc_id`` read-only, and a
        double carrying a public owner slot would model a surface production
        does not have.
        """
        self._owner = esc_id

    def is_halt_owner(self, esc_id: str) -> bool:
        return self._owner is not None and self._owner == esc_id

    def unhalt_wip(self, reason: str | None = None) -> None:
        self.last_unhalt_reason = reason
        self._halted = False
        self._owner = None


@pytest.fixture
def fake_worker() -> _FakeMergeWorker:
    return _FakeMergeWorker()


def _non_git_worktree(tmp_path: Path) -> Path:
    """A worktree directory that is not a git checkout.

    ``_handle_wip_conflict`` stamps ``merge_retry_pending``, which runs
    ``git rev-parse HEAD`` in ``self.worktree``.  With ``worktree=None`` that
    read the HEAD of whatever checkout pytest started in; pointing it here
    makes the stamp skip deterministically (rc != 0).  Only
    ``test_wip_conflict_stamps_merge_retry_pending`` builds a real repo.
    """
    path = tmp_path / 'not-a-repo'
    path.mkdir(exist_ok=True)
    return path


@pytest.fixture
def workflow(
    tmp_path: Path,
    fake_worker: _FakeMergeWorker,
    mock_orch_config: MagicMock,
) -> TaskWorkflow:
    """Minimal TaskWorkflow wired for halt-owner cancellation tests.

    Uses a real EscalationQueue (rooted at tmp_path) so submit/make_id work
    end-to-end.  Everything else is a no-op stub — these tests exercise only
    the four _handle_* methods, not the full workflow.run() cycle.
    """
    queue = EscalationQueue(tmp_path / 'escalations')
    assignment = TaskAssignment(
        task_id='1448-test',
        task={
            'id': '1448-test',
            'title': 'Test task for halt-owner regression',
            'description': 'Halt owner release on cancellation',
            'status': 'pending',
            'metadata': {},
            'dependencies': [],
        },
        modules=[],  # empty → _resolve_module_configs returns [] without calling config.for_module
    )
    git_ops = MagicMock()
    escalation_event = asyncio.Event()
    wf = TaskWorkflow(
        assignment=assignment,
        config=mock_orch_config,
        git_ops=git_ops,
        scheduler=FakeScheduler(),  # type: ignore[arg-type]
        briefing=FakeBriefing(),    # type: ignore[arg-type]
        mcp=FakeMcp(),              # type: ignore[arg-type]
        escalation_queue=queue,
        escalation_event=escalation_event,
        merge_worker=fake_worker,
    )
    wf.worktree = _non_git_worktree(tmp_path)
    return wf


@pytest.fixture
def workflow_no_esc(
    tmp_path: Path,
    fake_worker: _FakeMergeWorker,
    mock_orch_config: MagicMock,
) -> TaskWorkflow:
    """Same as workflow but with escalation_queue=None (config-absent deployment).

    Mirrors test_workflow_train_halt_owner.workflow_no_esc for the single-task
    handler paths.
    """
    assignment = TaskAssignment(
        task_id='1765-noesc',
        task={
            'id': '1765-noesc',
            'title': 'Single-task tip — no escalation queue',
            'description': 'Degrade gracefully when esc_queue=None',
            'status': 'in-progress',
            'metadata': {},
            'dependencies': [],
        },
        modules=[],
    )
    git_ops = MagicMock()
    escalation_event = asyncio.Event()
    wf = TaskWorkflow(
        assignment=assignment,
        config=mock_orch_config,
        git_ops=git_ops,
        scheduler=FakeScheduler(),  # type: ignore[arg-type]
        briefing=FakeBriefing(),    # type: ignore[arg-type]
        mcp=FakeMcp(),              # type: ignore[arg-type]
        escalation_queue=None,
        escalation_event=escalation_event,
        merge_worker=fake_worker,
    )
    wf.worktree = _non_git_worktree(tmp_path)
    return wf


# ---------------------------------------------------------------------------
# Helper: poll until a condition is met or raise on timeout
# ---------------------------------------------------------------------------

async def _poll_until(condition, *, timeout: float = 2.0, interval: float = 0.01) -> None:
    """Yield to the event loop until condition() is truthy or timeout expires."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not condition():
        if loop.time() > deadline:
            pytest.fail(f'Timed out after {timeout}s waiting for condition')
        await asyncio.sleep(interval)


# ---------------------------------------------------------------------------
# task 2758: stash_failed halt-escalation text (_build_wip_halt_escalation_text)
# ---------------------------------------------------------------------------

def test_build_wip_halt_escalation_text_stash_failed(workflow: TaskWorkflow) -> None:
    """stash_failed renders a DEDICATED main-checkout-hygiene halt escalation:
    category=='stash_failed', with a summary + detail that name the dirty
    tracked files and frame the incident as a project_root park/hygiene fault
    requiring manual intervention.

    RED: the builder has no stash_failed branch today, so status falls through
    to the else (wip_halted) arm → category=='wip_conflict' and the dirty
    files are never rendered.
    """
    category, summary, detail = workflow._build_wip_halt_escalation_text(
        'stash_failed',
        MergeOutcome(status='stash_failed', dirty_files=['README.md', 'write_queue.db']),
        branch_name='task/x',
    )

    assert category == 'stash_failed'

    # Summary names at least the first dirty file.
    assert 'README.md' in summary, f'summary should name the dirty file(s): {summary!r}'

    # Detail lists every dirty file and frames it as a main-checkout hygiene fault.
    assert 'README.md' in detail and 'write_queue.db' in detail
    detail_l = detail.lower()
    assert 'park' in detail_l or 'stash' in detail_l, (
        f'detail should describe the failed park/stash: {detail!r}'
    )
    assert 'project_root' in detail
    # Infrastructure / hygiene incident → route to a human.
    assert 'manual' in detail_l


def test_build_wip_halt_escalation_text_stash_failed_empty_dirty_files(
    workflow: TaskWorkflow,
) -> None:
    """An empty dirty_files list (side channel was unset) renders the
    stash_failed escalation text without crashing."""
    category, summary, detail = workflow._build_wip_halt_escalation_text(
        'stash_failed',
        MergeOutcome(status='stash_failed', dirty_files=[]),
        branch_name='task/x',
    )

    assert category == 'stash_failed'
    assert isinstance(summary, str) and summary
    assert isinstance(detail, str) and detail


# ---------------------------------------------------------------------------
# Tombstone (tasks 3537 and 4838): the four deleted `*_releases_halt_on_cancel`
# tests.
#
# `test_handle_wip_conflict_releases_halt_on_cancel`,
# `test_handle_wip_recovery_releases_halt_on_cancel`,
# `test_handle_wip_recovery_no_advance_releases_halt_on_cancel` and
# `test_handle_unmerged_state_releases_halt_on_cancel` used to live here.  They
# cancelled the handler mid-await and asserted
# `last_unhalt_reason == 'workflow_cancelled'` with the owner cleared — task
# 1448's cancellation-orphan hardening of the old WAITING shape, and the precise
# OPPOSITE of spec §7.9, which requires the handlers to exit WITHOUT ever
# running that cleanup.  Task 3537 retired the trio's pair; task 4838 converted
# `_handle_wip_conflict` and `_handle_wip_recovery` to the same non-waiting
# shape, retired their pair, and deleted `_submit_halt_escalation_and_wait`.
# With no in-handler await left there is nothing to interrupt and no cleanup
# path to run, so keeping these tests would force the very unhalt edge the spec
# forbids.
#
# Their replacement — the INVERSE pin, `test_trio_cancellation_never_unhalts`,
# run over all five handlers — lives with the other boundary-#13 tests at the
# bottom of this module.
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Step 9: submit failure must not register a halt owner
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_failure_does_not_register_halt_owner(
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """If escalation_queue.submit() raises, set_halt_owner must never be called.

    The helper orders: submit → set_halt_owner.  A registered owner with no
    pending escalation cannot be resolved by _on_escalation_resolved, so the
    halt would be permanent.  This pin ensures submit-first ordering is
    preserved through any future refactor of _file_halt_owning_l1.

    The test replaces submit with a function that raises RuntimeError and calls
    _handle_wip_conflict directly (no asyncio.Task wrapper) — the RuntimeError
    must propagate and halt_owner_esc_id must remain None.

    The shared filer ``_file_halt_owning_l1`` -> ``_submit_halt_owning_escalation``
    preserves the submit-before-set_halt_owner ordering that gives this
    property for free.
    """
    # Inject a failing submit — no halt_for_wip call needed, we're only testing
    # that a submit failure cannot corrupt the halt-owner state.
    assert workflow.escalation_queue is not None
    original_submit = workflow.escalation_queue.submit

    def _raise_on_submit(esc):
        raise RuntimeError('disk full')

    workflow.escalation_queue.submit = _raise_on_submit  # type: ignore[method-assign]

    try:
        with pytest.raises(RuntimeError, match='disk full'):
            await workflow._handle_wip_conflict(
                MergeOutcome(status='wip_halted', overlap_files=['x.py']),
                'task/1448',
            )
    finally:
        workflow.escalation_queue.submit = original_submit  # type: ignore[method-assign]

    # (a) No halt owner must have been registered — submit raised before set_halt_owner.
    assert fake_worker.halt_owner_esc_id is None, (
        'halt_owner_esc_id must remain None when submit() raises — '
        'a registered owner with no pending escalation blocks the merge queue forever'
    )
    # (b) Merge queue must remain un-halted — unhalt_wip was never called.
    assert fake_worker.is_wip_halted is False, (
        'is_wip_halted must be False when submit() raises — '
        'no escalation was registered so the halt state must be clean'
    )


# ---------------------------------------------------------------------------
# Task 1765: HALT-WITHOUT-OWNER guard — submit failure releases orphan halt
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_submit_halt_owning_escalation_releases_orphan_halt_on_submit_failure(
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """If submit() raises while a merger halt is engaged (ownerless), the helper
    must release the orphan halt before re-raising.

    Without the guard (pre-fix), submit raises and propagates before
    set_halt_owner; the halt stays engaged with no owner — silently blocking
    all merges on the lane until force_unhalt_merge_queue.

    Must FAIL today (pre-fix): _submit_halt_owning_escalation has no guard.
    """
    from escalation.models import Escalation

    # Pre-engage the merger halt (ownerless — mirrors _map_advance_failure).
    fake_worker.halt_for_wip('wip_overlap')
    assert fake_worker.is_wip_halted
    assert fake_worker.halt_owner_esc_id is None

    # Monkeypatch submit to raise.
    assert workflow.escalation_queue is not None
    original_submit = workflow.escalation_queue.submit

    def _raise_on_submit(esc):
        raise RuntimeError('disk full')

    workflow.escalation_queue.submit = _raise_on_submit  # type: ignore[method-assign]

    # Build a minimal Escalation to pass to the helper.
    esc = Escalation(
        id=workflow.escalation_queue.make_id(workflow.task_id),
        task_id=workflow.task_id,
        agent_role='orchestrator',
        severity='blocking',
        category='wip_conflict',
        summary='WIP overlap test',
        level=1,
    )

    try:
        with pytest.raises(RuntimeError, match='disk full'):
            workflow._submit_halt_owning_escalation(esc)
    finally:
        workflow.escalation_queue.submit = original_submit  # type: ignore[method-assign]

    # (a) Halt must be released — no silent orphan halt.
    assert fake_worker.is_wip_halted is False, (
        'is_wip_halted must be False after submit() raises — '
        'orphan halt guard must release it before re-raising'
    )
    # (b) Owner must still be None (set_halt_owner was never reached).
    assert fake_worker.halt_owner_esc_id is None, (
        'halt_owner_esc_id must remain None — set_halt_owner was never reached'
    )
    # (c) Unhalt reason must be set (guard fired).
    assert fake_worker.last_unhalt_reason is not None, (
        'last_unhalt_reason must be set — guard must call unhalt_wip with a reason'
    )


@pytest.mark.asyncio
async def test_handle_wip_conflict_releases_orphan_halt_on_submit_failure(
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """A pre-engaged merger halt is released when submit() raises inside
    _handle_wip_conflict, via the new guard in _submit_halt_owning_escalation.

    The guard in the shared helper ``_submit_halt_owning_escalation`` closes
    the gap for every single-task handler and for the train path, which all
    file through ``_file_halt_owning_l1``.

    Must FAIL today (pre-fix): no guard in _submit_halt_owning_escalation.
    """
    # Pre-engage the merger halt (ownerless).
    fake_worker.halt_for_wip('wip_overlap')
    assert fake_worker.is_wip_halted

    # Monkeypatch submit to raise.
    assert workflow.escalation_queue is not None
    original_submit = workflow.escalation_queue.submit

    def _raise_on_submit(esc):
        raise RuntimeError('disk full')

    workflow.escalation_queue.submit = _raise_on_submit  # type: ignore[method-assign]

    try:
        with pytest.raises(RuntimeError, match='disk full'):
            await workflow._handle_wip_conflict(
                MergeOutcome(status='wip_halted', overlap_files=['x.py']),
                'task/1765',
            )
    finally:
        workflow.escalation_queue.submit = original_submit  # type: ignore[method-assign]

    # Orphan halt must be released.
    assert fake_worker.is_wip_halted is False, (
        'is_wip_halted must be False after submit() raises — orphan halt released'
    )
    assert fake_worker.halt_owner_esc_id is None, (
        'halt_owner_esc_id must remain None — set_halt_owner was never reached'
    )
    assert fake_worker.last_unhalt_reason is not None, (
        'last_unhalt_reason must be set — guard fired on ownerless orphan halt'
    )


@pytest.mark.asyncio
async def test_submit_failure_does_not_release_foreign_owned_halt(
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """Guard is a no-op when the halt is already owned by a FOREIGN escalation.

    Pins the ``halt_owner_esc_id is None`` conjunct: the guard must only release
    genuine ownerless orphans — never steal or clear a foreign owner's halt.

    Mirrors test_consumer_halt_already_owned_skips_escalate (which guards the
    same probe predicate in the consumer).

    This test is a green pin — it passes before and after the fix because the
    guard must not fire when the halt is already owned.
    """
    from escalation.models import Escalation

    # Pre-engage the halt AND set a FOREIGN owner (bypass the assertion in set_halt_owner).
    fake_worker.halt_for_wip('wip_overlap')
    fake_worker.force_owner('esc-other-1')
    assert fake_worker.is_wip_halted
    assert fake_worker.halt_owner_esc_id == 'esc-other-1'

    # Monkeypatch submit to raise.
    assert workflow.escalation_queue is not None
    original_submit = workflow.escalation_queue.submit

    def _raise_on_submit(esc):
        raise RuntimeError('disk full')

    workflow.escalation_queue.submit = _raise_on_submit  # type: ignore[method-assign]

    esc = Escalation(
        id=workflow.escalation_queue.make_id(workflow.task_id),
        task_id=workflow.task_id,
        agent_role='orchestrator',
        severity='blocking',
        category='wip_conflict',
        summary='Foreign owner test',
        level=1,
    )

    try:
        with pytest.raises(RuntimeError, match='disk full'):
            workflow._submit_halt_owning_escalation(esc)
    finally:
        workflow.escalation_queue.submit = original_submit  # type: ignore[method-assign]

    # (a) Foreign owner must be preserved — guard must NOT fire.
    assert fake_worker.halt_owner_esc_id == 'esc-other-1', (
        f'halt_owner_esc_id must remain "esc-other-1", got {fake_worker.halt_owner_esc_id!r}'
    )
    # (b) Halt must remain engaged.
    assert fake_worker.is_wip_halted is True, (
        'is_wip_halted must be True — guard must NOT release a foreign-owned halt'
    )
    # (c) Unhalt must NOT have fired.
    assert fake_worker.last_unhalt_reason is None, (
        'last_unhalt_reason must be None — guard was a no-op for foreign-owned halt'
    )


# ---------------------------------------------------------------------------
# Task 1765 (fold-in): orphan-halt warning when escalation_queue=None
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('handler_id,expected_outcome', [
    ('wip_conflict', WorkflowOutcome.BLOCKED),
    ('wip_recovery', WorkflowOutcome.DONE),
    ('wip_recovery_no_advance', WorkflowOutcome.BLOCKED),
    ('unmerged_state', WorkflowOutcome.BLOCKED),
    ('stash_failed', WorkflowOutcome.BLOCKED),
], ids=['wip_conflict', 'wip_recovery', 'wip_recovery_no_advance', 'unmerged_state', 'stash_failed'])
async def test_handler_warns_on_orphan_halt_when_no_escalation_queue(
    handler_id: str,
    expected_outcome: WorkflowOutcome,
    workflow_no_esc: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Each of the four single-task handlers logs a distinct orphan-halt WARNING
    when escalation_queue=None and the merger pre-engaged the halt.

    The train path's ``_escalate_train_halt`` already logs this diagnostic
    (workflow.py:5752-5758). The four single-task handlers currently have
    ``if self.escalation_queue:`` with NO else, so a merger-engaged halt is
    left ownerless and silent when escalation_queue=None.

    Must FAIL today (pre-fix): no ``else:`` branch in the four handlers.

    After step-4 impl, each handler emits a WARNING containing both:
      - 'orphan halt'  (distinguishes from the pre-existing 'creating level-1
                        escalation' warning each handler already emits before the if)
      - 'unhalt_merge_queue'
    Control flow is unchanged: each handler still returns its existing outcome.
    """
    assert workflow_no_esc.escalation_queue is None

    # Pre-engage the merger halt (ownerless — mirrors _map_advance_failure precondition).
    fake_worker.halt_for_wip('wip_overlap')
    assert fake_worker.is_wip_halted
    assert fake_worker.halt_owner_esc_id is None

    with caplog.at_level(logging.WARNING):
        if handler_id == 'wip_conflict':
            outcome = await workflow_no_esc._handle_wip_conflict(
                MergeOutcome(status='wip_halted', overlap_files=['x.py']),
                'task/1765',
            )
        elif handler_id == 'wip_recovery':
            outcome = await workflow_no_esc._handle_wip_recovery(
                MergeOutcome(
                    status='done_wip_recovery',
                    recovery_branch='wip/r',
                    merge_sha='deadbeef',
                ),
            )
        elif handler_id == 'wip_recovery_no_advance':
            outcome = await workflow_no_esc._handle_wip_recovery_no_advance(
                MergeOutcome(
                    status='wip_recovery_no_advance',
                    recovery_branch='wip/r',
                ),
            )
        elif handler_id == 'stash_failed':
            outcome = await workflow_no_esc._handle_stash_failed(
                MergeOutcome(status='stash_failed', dirty_files=['README.md']),
                'task/1765',
            )
        else:  # unmerged_state
            outcome = await workflow_no_esc._handle_unmerged_state(
                MergeOutcome(status='unmerged_state'),
                'task/1765',
            )

    # (a) A WARNING must be emitted containing the orphan-halt diagnostic tokens.
    # Assert against _ORPHAN_HALT_NO_QUEUE_TOKENS (the stable constant defined
    # alongside _warn_orphan_halt_no_queue) so a prose change in the helper
    # is caught at the constant definition rather than silently breaking tests.
    warning_messages = [
        r.getMessage() for r in caplog.records
        if r.levelno >= logging.WARNING
    ]
    orphan_warnings = [
        msg for msg in warning_messages
        if all(tok in msg for tok in _ORPHAN_HALT_NO_QUEUE_TOKENS)
    ]
    assert orphan_warnings, (
        f'handler {handler_id!r}: expected a WARNING containing all tokens in '
        f'_ORPHAN_HALT_NO_QUEUE_TOKENS={_ORPHAN_HALT_NO_QUEUE_TOKENS!r}, '
        f'but got: {warning_messages!r}'
    )

    # (b) Control flow unchanged — returns the expected outcome.
    assert outcome == expected_outcome, (
        f'handler {handler_id!r}: expected {expected_outcome!r}, got {outcome!r}'
    )

    # (c) Halt remains engaged — documented degraded behavior when esc_queue is None.
    # No escalation was filed, no owner was registered, and only
    # force_unhalt_merge_queue can recover the lane. The handler must NOT
    # silently clear the halt here; that would hide the production queue blockage.
    assert fake_worker.is_wip_halted, (
        f'handler {handler_id!r}: is_wip_halted must stay True when escalation_queue '
        'is None — no esc was filed and no auto-recovery path exists; '
        'operator must run force_unhalt_merge_queue'
    )


# ---------------------------------------------------------------------------
# Task 3537 / boundary #13, extended by task 4838: every single-task
# merge-halt handler ESCALATES WITHOUT WAITING.
#
# Spec docs/task-escalation-state-spec.md §7.9 / §8-E3, INV-6
# (status-matches-liveness) and INV-7 (holds-owned-and-bounded).
#
# The handlers used to file an L1 and then
# `await self._submit_halt_escalation_and_wait(esc)` — an UNBOUNDED wait while
# holding the slot, the locks, the lane and the merge queue (INV-7/S5).  They
# now share `_escalate_train_halt`'s non-waiting shape: defensive owner
# re-check -> `_submit_halt_owning_escalation` -> return.  The four that did
# not land the merge park the row via `_mark_blocked(..., skip_escalation=True)`
# (`_handle_wip_conflict` first stamps `merge_retry_pending`, its durable
# retry obligation); `_handle_wip_recovery` returns DONE because the merge is
# already on main.
# ---------------------------------------------------------------------------

def _invoke_halt_handler(workflow: TaskWorkflow, handler_id: str):
    """Return the un-awaited coroutine for one single-task merge-halt handler."""
    if handler_id == 'wip_halted':
        return workflow._handle_wip_conflict(
            MergeOutcome(status='wip_halted', overlap_files=['x.py']),
            'task/x',
        )
    if handler_id == 'done_wip_recovery':
        return workflow._handle_wip_recovery(
            MergeOutcome(
                status='done_wip_recovery',
                recovery_branch='wip/r1',
                merge_sha='deadbeef',
            ),
        )
    if handler_id == 'stash_failed':
        return workflow._handle_stash_failed(
            MergeOutcome(status='stash_failed', dirty_files=['README.md']),
            'task/x',
        )
    if handler_id == 'unmerged_state':
        return workflow._handle_unmerged_state(
            MergeOutcome(status='unmerged_state'), 'task/1448',
        )
    if handler_id == 'wip_recovery_no_advance':
        return workflow._handle_wip_recovery_no_advance(
            MergeOutcome(
                status='wip_recovery_no_advance', recovery_branch='wip/r2',
            ),
        )
    raise AssertionError(f'unknown merge-halt handler {handler_id!r}')


#: ``(handler_id, expected outcome, expected escalation category, token
#: required in the summary)``
#:
#: The category is NOT the handler name: ``_build_wip_halt_escalation_text``
#: maps ``wip_halted``, ``done_wip_recovery`` and ``wip_recovery_no_advance``
#: to ``'wip_conflict'``.  Assert what the shared builder actually produces —
#: the rehydration filter and ``_on_escalation_resolved`` both key on that
#: category, not on the status.
_HALT_HANDLERS = [
    ('wip_halted', WorkflowOutcome.BLOCKED, 'wip_conflict', 'x.py'),
    ('done_wip_recovery', WorkflowOutcome.DONE, 'wip_conflict', 'wip/r1'),
    ('stash_failed', WorkflowOutcome.BLOCKED, 'stash_failed', 'README.md'),
    ('unmerged_state', WorkflowOutcome.BLOCKED, 'unmerged_state', 'UU/AA/DD'),
    ('wip_recovery_no_advance', WorkflowOutcome.BLOCKED, 'wip_conflict', 'wip/r2'),
]

_HALT_HANDLER_IDS = [row[0] for row in _HALT_HANDLERS]

#: A representative ``_build_train_state()`` payload (escalation.models.TrainState).
_TRAIN_STATE = {
    'id': 'T7',
    'order': 2,
    'parked_members': ['alpha', 'beta'],
    'failing_member': '1448',
}


def _assert_row_matches_outcome(
    workflow: TaskWorkflow, handler_id: str, expected_outcome: WorkflowOutcome,
) -> None:
    """The row write that matches the slot exit: blocked for BLOCKED, none for DONE."""
    assert isinstance(workflow.scheduler, FakeScheduler)
    written = workflow.scheduler.statuses.get(workflow.task_id, [])
    if expected_outcome == WorkflowOutcome.BLOCKED:
        assert 'blocked' in written, (
            f'{handler_id}: returning BLOCKED exits the slot, so the task row '
            f'must be parked blocked; got {written!r}'
        )
    else:
        assert 'blocked' not in written, (
            f'{handler_id}: the merge landed, so the handler must not park the '
            f'row blocked; got {written!r}'
        )
        assert workflow._merge_sha == 'deadbeef', (
            f'{handler_id}: the on-main SHA must be captured for the done '
            f'transition, got {workflow._merge_sha!r}'
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'handler_id,expected_outcome,expected_category,summary_token',
    _HALT_HANDLERS, ids=_HALT_HANDLER_IDS,
)
async def test_trio_escalates_and_blocks_without_waiting(
    handler_id: str,
    expected_outcome: WorkflowOutcome,
    expected_category: str,
    summary_token: str,
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """Boundary #13, full contract, for each single-task merge-halt handler.

    ``asyncio.wait_for`` makes a regression back to an unbounded wait fail
    loudly as a timeout rather than hanging the suite.
    """
    # Merger pre-engaged the (ownerless) halt, mirroring _map_advance_failure.
    fake_worker.halt_for_wip(handler_id)
    assert fake_worker.is_wip_halted
    assert fake_worker.halt_owner_esc_id is None

    # (a) bounded — returns without anything releasing an escalation event
    outcome = await asyncio.wait_for(
        _invoke_halt_handler(workflow, handler_id), timeout=2,
    )
    assert outcome == expected_outcome
    assert workflow._escalation_event is not None
    assert not workflow._escalation_event.is_set(), (
        'the handler must return on its own, not because something released '
        'the escalation event (INV-7: no unbounded hold of slot/lane/queue)'
    )

    # (b) exactly ONE human-facing L1, at the category the shared builder emits
    assert workflow.escalation_queue is not None
    pending = workflow.escalation_queue.get_pending()
    assert len(pending) == 1, (
        f'{handler_id}: expected exactly one escalation (the handler owns the '
        f'human-facing record; _mark_blocked(skip_escalation=True) must not '
        f'double-file), got {pending!r}'
    )
    esc = pending[0]
    assert esc.level == 1
    assert esc.category == expected_category
    assert summary_token in esc.summary, (
        f'{handler_id}: summary must name {summary_token!r}: {esc.summary!r}'
    )

    # (c) halt still asserted and owned by that escalation — the sole unhalt
    #     edge is the durable record's resolution (harness
    #     _on_escalation_resolved -> is_halt_owner -> unhalt_wip).
    assert fake_worker.is_wip_halted is True, (
        f'{handler_id}: the halt must survive the handler returning — the tree '
        f'is still dirty and only a human resolving the L1 may clear it'
    )
    assert fake_worker.halt_owner_esc_id == esc.id

    # (d) INV-6: the row write matches the slot exit
    _assert_row_matches_outcome(workflow, handler_id, expected_outcome)

    # (e) §7.9 constraint (a): nothing on this exit path unhalts
    assert fake_worker.last_unhalt_reason is None, (
        f'{handler_id}: the exit path must NEVER unhalt (got reason '
        f'{fake_worker.last_unhalt_reason!r}) — the halt is released only by '
        f'the durable record being resolved'
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'handler_id,expected_outcome,expected_category,summary_token',
    _HALT_HANDLERS, ids=_HALT_HANDLER_IDS,
)
async def test_trio_never_refiles_sibling_halt_category(
    handler_id: str,
    expected_outcome: WorkflowOutcome,
    expected_category: str,
    summary_token: str,
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """§7.9 constraint (c): recovery never re-files a sibling HALT-CATEGORY
    record — but it does still file a plain one for THIS task.

    Rehydration selects the halt owner most-recent-wins across the halt
    categories, so a second record IN A HALT CATEGORY would make a restart
    re-own the WRONG escalation.  Mirrors the defensive re-check
    ``_escalate_train_halt`` used to carry inline (now shared: it delegates to
    ``_file_halt_owning_l1`` too).

    Filing NOTHING is not the answer either (review amendment): a BLOCKED
    caller tails into ``_mark_blocked(skip_escalation=True)``, so the task
    would be parked ``blocked`` with ZERO escalations referencing it — a
    LEAVE-shaped row for the ground-truth sweep, while resolving the SIBLING's
    L1 unhalts the queue with no edge back to this task.  That is a silent
    permanent strand.  So the branch files a NON-OWNING record naming the
    owner (``task_failure``; ``cleanup_needed`` for the DONE exit, see
    ``test_done_recovery_record_is_flagged_not_mooted_on_its_done_subject``):
    invisible to rehydration's filter and to the owner check, but
    discoverable and resolvable for this task.
    """
    fake_worker.halt_for_wip(handler_id)
    fake_worker.force_owner('esc-foreign-1')

    outcome = await asyncio.wait_for(
        _invoke_halt_handler(workflow, handler_id), timeout=2,
    )

    # (a) still a truthful slot exit
    assert outcome == expected_outcome
    _assert_row_matches_outcome(workflow, handler_id, expected_outcome)

    # (b) exactly ONE record, and NOT in a halt category
    assert workflow.escalation_queue is not None
    pending = workflow.escalation_queue.get_pending()
    assert len(pending) == 1, (
        f'{handler_id}: expected exactly one non-owning record for this task '
        f'(zero would strand it blocked-with-no-escalation; two would be the '
        f'duplicate filing), got {pending!r}'
    )
    record = pending[0]
    assert record.level == 1, f'{handler_id}: the record must be human-facing'
    assert record.category not in MERGE_HALT_CATEGORIES, (
        f'{handler_id}: a sibling already owns the halt — a second record in '
        f'halt category {record.category!r} would join rehydration\'s '
        f'most-recent-wins candidate set and make a restart re-own the wrong '
        f'escalation'
    )
    assert 'esc-foreign-1' in record.detail, (
        f'{handler_id}: the record must name the owning escalation so a human '
        f'can see what actually releases the halt: {record.detail!r}'
    )

    # (c) the foreign owner is untouched, and the halt is neither stolen nor released
    assert fake_worker.halt_owner_esc_id == 'esc-foreign-1'
    assert fake_worker.is_wip_halted is True
    assert fake_worker.last_unhalt_reason is None


@pytest.mark.parametrize('train_state', [None, _TRAIN_STATE], ids=['single_task', 'train'])
def test_file_halt_owning_l1_threads_train_state(
    train_state,
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """The shared helper is ALSO the train path's filing block.

    ``_escalate_train_halt``'s inline copy of the owner-re-check ->
    ``Escalation(...)`` -> ``_submit_halt_owning_escalation`` sequence was
    deleted in favour of this helper (review amendment: two copies of a
    load-bearing ordering contract drift).  The only thing the train copy added
    was the ``train_state=`` payload, so pin that it survives the delegation —
    the train-path tests assert ownership and outcome, but never this field.
    """
    fake_worker.halt_for_wip('stash_failed')

    workflow._file_halt_owning_l1(
        'stash_failed', 'summary', 'detail', train_state=train_state,
    )

    assert workflow.escalation_queue is not None
    pending = workflow.escalation_queue.get_pending()
    assert len(pending) == 1
    assert pending[0].train_state == train_state
    # ...and the ordering contract still holds: submitted, THEN owned.
    assert fake_worker.halt_owner_esc_id == pending[0].id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'handler_id,expected_outcome,expected_category,summary_token',
    _HALT_HANDLERS, ids=_HALT_HANDLER_IDS,
)
async def test_trio_cancellation_never_unhalts(
    handler_id: str,
    expected_outcome: WorkflowOutcome,
    expected_category: str,
    summary_token: str,
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """Cancelling AROUND a merge-halt handler can never un-halt the queue.

    The INVERSE of the four deleted ``*_releases_halt_on_cancel`` tests (see the
    tombstone comment above ``test_submit_failure_does_not_register_halt_owner``).
    The halt is engaged because project_root is dirty / unmergeable, so
    releasing it on a teardown would let the whole fleet merge over that tree.
    Whether the handler completed first or was interrupted, the halt must stay
    engaged and ``unhalt_wip`` must never have been called.
    """
    fake_worker.halt_for_wip(handler_id)

    task = asyncio.create_task(_invoke_halt_handler(workflow, handler_id))
    # Let the handler get as far as owning the halt, so the cancel lands at or
    # after the point where the OLD shape would have been parked on its wait.
    await _poll_until(lambda: fake_worker.halt_owner_esc_id is not None)

    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task

    assert fake_worker.last_unhalt_reason is None, (
        f'{handler_id}: cancellation must NEVER unhalt the merge queue over a '
        f'dirty project_root (got reason {fake_worker.last_unhalt_reason!r}) — '
        f'the only unhalt edge is the durable L1 being resolved (spec §7.9)'
    )
    assert fake_worker.is_wip_halted is True, (
        f'{handler_id}: the halt must remain engaged after cancellation'
    )
    assert fake_worker.halt_owner_esc_id is not None, (
        f'{handler_id}: the halt owner registration must survive cancellation — '
        f'clearing it would strand the halt with nothing to resolve it'
    )


def _init_git_repo(path: Path) -> str:
    """``git init`` *path* with one commit; return its HEAD sha."""
    def _git(*args: str) -> str:
        return subprocess.run(
            ['git', *args], cwd=path, check=True, capture_output=True, text=True,
        ).stdout.strip()

    path.mkdir(parents=True, exist_ok=True)
    _git('init', '-q')
    _git('config', 'user.email', 'test@example.com')
    _git('config', 'user.name', 'test')
    (path / 'f.txt').write_text('x\n')
    _git('add', 'f.txt')
    _git('commit', '-q', '-m', 'init')
    return _git('rev-parse', 'HEAD')


@pytest.mark.asyncio
async def test_wip_conflict_stamps_merge_retry_pending(
    tmp_path: Path,
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """``_handle_wip_conflict``'s retry is DURABLE, not an in-slot wait.

    The merge did not land, so the task owes a merge resubmission once the
    halt-owning record is resolved.  The handler persists that obligation as
    ``metadata.merge_retry_pending`` before parking the row, which is what lets
    the re-dispatch resume straight to the merge via
    ``_resume_merge_retry_if_pending`` (and survive a restart, which the old
    in-RAM wait did not).
    """
    head = _init_git_repo(tmp_path / 'wt')
    workflow.worktree = tmp_path / 'wt'
    fake_worker.halt_for_wip('wip_halted')

    outcome = await _invoke_halt_handler(workflow, 'wip_halted')

    assert outcome == WorkflowOutcome.BLOCKED
    assert isinstance(workflow.scheduler, FakeScheduler)
    stamps = [
        md['merge_retry_pending']
        for _tid, md in workflow.scheduler.update_task_calls
        if isinstance(md, dict) and 'merge_retry_pending' in md
    ]
    assert stamps, (
        'the handler must persist a merge_retry_pending stamp through '
        f'scheduler.update_task; calls: {workflow.scheduler.update_task_calls!r}'
    )
    assert stamps[-1]['branch_head'] == head


@pytest.mark.asyncio
@pytest.mark.parametrize('level', [1, 2], ids=['l1', 'promoted_l2'])
@pytest.mark.parametrize(
    'state', [SubjectState.DONE, SubjectState.DONE_MERGED], ids=['done', 'done_merged'],
)
@pytest.mark.parametrize('foreign_owner', [False, True], ids=['owning', 'foreign_owner'])
async def test_done_recovery_record_is_flagged_not_mooted_on_its_done_subject(
    workflow: TaskWorkflow, fake_worker: _FakeMergeWorker,
    state: SubjectState, level: int, foreign_owner: bool,
) -> None:
    """``_handle_wip_recovery``'s record outlives its DONE task.

    The handler returns DONE (the merge landed) while the L1 it filed is the
    only notice that names the ``wip/recovery-*`` branch holding the user's
    WIP.  The open-record moot sweep
    (``orchestrator/src/orchestrator/escalation_moot_sweep.py::MootSweep``)
    judges that record against a done subject; it must FLAG it for a human,
    never CLOSE it.  Read from the CODE default
    ``escalation_revalidation_allowlist``, so a widening of that default
    trips this pin.

    Two rows, because the record differs by who owns the halt:

    * ``owning`` — the record is the halt-owning ``wip_conflict`` L1; a CLOSE
      would unhalt the merge queue with no human ruling.
    * ``foreign_owner`` — a sibling already owns the halt, so
      ``_file_halt_owning_l1`` files a NON-owning record.  Its category must
      still be outside the allowlist (``task_failure`` is inside it): a CLOSE
      would archive the only notice that the WIP needs reapplying.
    """
    fake_worker.halt_for_wip('done_wip_recovery')
    if foreign_owner:
        fake_worker.force_owner('esc-foreign-1')
    outcome = await _invoke_halt_handler(workflow, 'done_wip_recovery')
    assert outcome == WorkflowOutcome.DONE

    assert workflow.escalation_queue is not None
    pending = workflow.escalation_queue.get_pending()
    assert len(pending) == 1, pending
    record = replace(pending[0], level=level)
    allowlist = OrchestratorConfig.model_fields['escalation_revalidation_allowlist'].default

    evidence = MootEvidence(
        subjects={workflow.task_id: state}, members={},
        pending_parents={}, successor_owned=frozenset(),
    )
    verdict = judge(record, evidence, allowlist)
    assert (verdict.verdict, verdict.reason) == (
        Verdict.FLAG, MootReason.CLASS_NOT_COVERED,
    ), (
        f'the moot judge returned {verdict!r} for the {record.category} record '
        f'on a {state} subject (foreign_owner={foreign_owner}). A CLOSE means '
        'MootSweep would resolve it: for the halt-owning record '
        'Harness._on_escalation_resolved would then unhalt the queue over '
        'project_root with no human ruling; for the non-owning record the only '
        'notice naming the WIP recovery branch would be archived'
    )
    assert moot_class(record, allowlist) is MootClass.UNCOVERED
    assert 'wip/r1' in record.summary + record.detail


@pytest.mark.asyncio
@pytest.mark.parametrize('foreign_owner', [False, True], ids=['owning', 'foreign_owner'])
async def test_merge_halt_record_emits_escalation_created(
    workflow: TaskWorkflow, fake_worker: _FakeMergeWorker, foreign_owner: bool,
) -> None:
    """Every record ``_file_halt_owning_l1`` files emits ``escalation_created``.

    The event's readers (``orchestrator/src/orchestrator/evals/reviewer_trial/mining.py``
    and ``shared/src/shared/run_events.py``) see a merge-halt L1 only through
    it.  Emitted from the one shared filing helper, so all six callers (five
    handlers plus ``_escalate_train_halt``) and both branches get it.
    """
    workflow.event_store = MagicMock()
    fake_worker.halt_for_wip('wip_halted')
    if foreign_owner:
        fake_worker.force_owner('esc-foreign-1')

    await _invoke_halt_handler(workflow, 'wip_halted')

    assert workflow.escalation_queue is not None
    pending = workflow.escalation_queue.get_pending()
    assert len(pending) == 1, pending
    created = [
        c.kwargs['data'] for c in workflow.event_store.emit.call_args_list
        if c.args and c.args[0] == EventType.escalation_created
    ]
    assert created == [{
        'escalation_id': pending[0].id,
        'category': pending[0].category,
        'severity': pending[0].severity,
        'level': 1,
        'summary': clip_summary(pending[0].summary),
    }], workflow.event_store.emit.call_args_list


# ---------------------------------------------------------------------------
# Task 4838 (#4256 item 3): no merge-halt block spawns a dry-run investigation.
#
# The block's cause is project_root, outside the task worktree, so a
# worktree-scoped unblock investigation cannot unblock it and would race the
# worktree teardown.
# ---------------------------------------------------------------------------

def _record_dry_run_spawns(
    monkeypatch: pytest.MonkeyPatch, workflow: TaskWorkflow,
) -> list[dict]:
    """Spy on ``orchestrator.workflow.run_dry_run_unblock`` with unblock_auto ON.

    Same seam as orchestrator/tests/test_block_disposition.py (it overrides
    the conftest autouse no-op the same way).  ``unblock_auto.enabled`` is
    True so the spawn guard in ``_spawn_dry_run_unblock`` would otherwise fire.
    """
    from orchestrator.config import UnblockAutoConfig

    calls: list[dict] = []

    async def _spy(**kwargs) -> None:
        calls.append(kwargs)

    monkeypatch.setattr('orchestrator.workflow.run_dry_run_unblock', _spy)
    workflow.config.unblock_auto = UnblockAutoConfig(enabled=True)
    return calls


async def _drain_spawned(workflow: TaskWorkflow) -> None:
    """Yield to the loop so any created investigation task gets to run."""
    for _ in range(3):
        await asyncio.sleep(0)
    pending = list(workflow._background_tasks)
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


@pytest.mark.asyncio
async def test_dry_run_spy_sees_a_plain_block(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workflow: TaskWorkflow,
) -> None:
    """Control for the test below: the same setup DOES see a plain block's spawn.

    Without it, a spy that could never fire would pass the negative test
    vacuously.
    """
    _init_git_repo(tmp_path / 'wt')
    workflow.worktree = tmp_path / 'wt'
    calls = _record_dry_run_spawns(monkeypatch, workflow)

    await workflow._mark_blocked('control block', skip_escalation=True)
    await _drain_spawned(workflow)

    assert len(calls) == 1, f'the spy must see a default block spawn: {calls!r}'


_BLOCKED_HALT_HANDLERS = [
    row for row in _HALT_HANDLERS if row[1] == WorkflowOutcome.BLOCKED
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'handler_id,expected_outcome,expected_category,summary_token',
    _BLOCKED_HALT_HANDLERS, ids=[row[0] for row in _BLOCKED_HALT_HANDLERS],
)
async def test_merge_halt_block_spawns_no_dry_run_investigation(
    handler_id: str,
    expected_outcome: WorkflowOutcome,
    expected_category: str,
    summary_token: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workflow: TaskWorkflow,
    fake_worker: _FakeMergeWorker,
) -> None:
    """A merge-halt block never spawns a worktree-scoped dry-run investigation.

    The cause is in project_root: an investigation of the task worktree
    cannot clear it, and it would race the worktree's teardown.
    """
    _init_git_repo(tmp_path / 'wt')
    workflow.worktree = tmp_path / 'wt'
    calls = _record_dry_run_spawns(monkeypatch, workflow)
    fake_worker.halt_for_wip(handler_id)

    outcome = await _invoke_halt_handler(workflow, handler_id)
    await _drain_spawned(workflow)

    assert outcome == expected_outcome
    assert calls == [], (
        f'{handler_id}: a merge-halt block must not spawn run_dry_run_unblock; '
        f'got {calls!r}'
    )
