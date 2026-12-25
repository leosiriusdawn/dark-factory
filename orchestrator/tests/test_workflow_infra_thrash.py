"""Tests for Fix 2 — anti-thrash guard on repeated infra-issue resumes.

Mirrors the style of ``test_workflow_no_plan_cycle.py``: builds a minimal
``TaskWorkflow`` with mocks and drives ``_check_infra_resume_thrash``
directly to assert state transitions. Counters live inside the typed
``metadata.retry_ledger`` blob (:class:`shared.task_metadata.RetryLedger`).

The counter is keyed by the iteration log's work-entry count (canonical
"agent ran real work" signal): only growth in that count resets it to 1.
Bookkeeping lines (rebases, re-derives, stale-base re-verifies) and commits
that write no work entry, such as a steward fix-commit, leave it counting.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _iteration_log_fixtures import work_entries
from _orch_helpers import MOCK_WORKFLOW_PROJECT_ROOT, pydantic_spec
from _workflow_helpers import (
    FakeMetadataBackend,
    assert_escalated_naming_the_lost_counter,
    wire_metadata_backend,
)
from _write_authority_floor import DONE_PROVENANCE_KEY, metadata_with_write_authority_records
from escalation.models import Escalation
from shared.defects import DEFECTS_METADATA_KEY

from orchestrator.artifacts import (
    InterIterationRebase,
    IterationEntry,
    PlanStepRederive,
    StaleBaseReverify,
    TaskArtifacts,
)
from orchestrator.config import OrchestratorConfig
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome


@dataclass
class _Fixture:
    wf: TaskWorkflow
    update_task: AsyncMock
    scheduler: MagicMock
    mark_blocked: AsyncMock
    iteration_log: list[IterationEntry]
    queue: MagicMock


def _esc(
    *,
    task_id: str = '99',
    category: str = 'infra_issue',
    status: str = 'resolved',
    level: int = 0,
    resolved_at: str | None = '2026-04-27T12:00:00Z',
) -> Escalation:
    return Escalation(
        id=f'esc-{task_id}-1',
        task_id=task_id,
        agent_role='implementer',
        severity='blocking',
        category=category,
        summary='infra blocker',
        detail='infra detail',
        status=status,
        level=level,
        resolved_at=resolved_at,
    )


def _make(
    *,
    task_id: str = '99',
    metadata: dict | None = None,
    iteration_log: list[IterationEntry] | None = None,
    resolved_l0s: list[Escalation] | None = None,
    update_task_raises: bool = False,
    get_task_raises: bool = False,
    max_consecutive_infra_resumes: int = 3,
    no_queue: bool = False,
) -> _Fixture:
    assignment = MagicMock()
    assignment.task_id = task_id
    assignment.task = {
        'id': task_id, 'title': 'T', 'description': 'd',
        'metadata': metadata or {},
    }
    assignment.modules = ['mod_a']

    _spec = pydantic_spec(OrchestratorConfig)
    config = MagicMock(spec_set=_spec)
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.lock_depth = 2
    config.steward_completion_timeout = 300.0
    config.project_root = MOCK_WORKFLOW_PROJECT_ROOT
    config.max_consecutive_infra_resumes = max_consecutive_infra_resumes

    if update_task_raises:
        update_task = AsyncMock(side_effect=RuntimeError('mcp down'))
    else:
        update_task = AsyncMock(return_value=True)

    scheduler = MagicMock()
    scheduler.update_task = update_task
    scheduler.set_task_status = AsyncMock()
    scheduler.get_status = AsyncMock(return_value='in-progress')
    if get_task_raises:
        scheduler.get_task = AsyncMock(side_effect=RuntimeError('mcp down'))
    else:
        scheduler.get_task = AsyncMock(return_value={'id': task_id, 'metadata': metadata or {}})

    git_ops = MagicMock()
    git_ops.get_main_sha = AsyncMock(return_value='SHA-A')

    if no_queue:
        queue = None
    else:
        queue = MagicMock()
        queue.get_by_task = MagicMock(return_value=resolved_l0s or [])

    wf = TaskWorkflow(
        assignment=assignment,
        config=config,
        git_ops=git_ops,
        scheduler=scheduler,
        briefing=MagicMock(),
        mcp=MagicMock(),
        escalation_queue=queue,  # type: ignore[arg-type]
    )

    # Stub artifacts.read_iteration_entries() — no real .task/ directory needed.
    iter_log = list(iteration_log or [])
    wf.artifacts = MagicMock()
    wf.artifacts.read_iteration_entries = MagicMock(return_value=(iter_log, []))

    # Stub _mark_blocked — we only care about how _check_infra_resume_thrash
    # routes.
    mark_blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    wf._mark_blocked = mark_blocked  # type: ignore[method-assign]

    return _Fixture(
        wf=wf,
        update_task=update_task,
        scheduler=scheduler,
        mark_blocked=mark_blocked,
        iteration_log=iter_log,
        queue=queue,  # type: ignore[arg-type]
    )


def _persisted_metadata(update_task: AsyncMock) -> dict:
    assert update_task.await_args is not None
    args, kwargs = update_task.await_args
    return kwargs.get('metadata') or args[1]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_counter_increments_on_consecutive_infra_resumes_no_iter_growth():
    """Same iteration-log size + infra_issue category → counter increments."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 1,
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),  # still 5
        resolved_l0s=[_esc(category='infra_issue')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    # Below threshold → fall through (None).
    assert outcome is None
    md = _persisted_metadata(f.update_task)
    ledger = md['retry_ledger']
    assert ledger['consecutive_infra_resume_failures'] == 2
    assert ledger['last_infra_resume_iteration_count'] == 5
    f.mark_blocked.assert_not_awaited()


@pytest.mark.asyncio
async def test_counter_resets_to_one_when_iteration_log_grows():
    """Steward fix-commit advanced the iteration log → counter resets."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 2,
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(8),  # grew 5 → 8
        resolved_l0s=[_esc(category='infra_issue')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    md = _persisted_metadata(f.update_task)
    ledger = md['retry_ledger']
    assert ledger['consecutive_infra_resume_failures'] == 1, (
        f'Counter must reset to 1 on iteration-log growth: {md}'
    )
    assert ledger['last_infra_resume_iteration_count'] == 8


@pytest.mark.asyncio
async def test_counter_resets_to_zero_on_non_infra_category():
    """task_failure / design_concern / etc. → reset to zero."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 2,
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),  # unchanged
        resolved_l0s=[_esc(category='task_failure')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    md = _persisted_metadata(f.update_task)
    ledger = md['retry_ledger']
    assert ledger['consecutive_infra_resume_failures'] == 0
    assert ledger['last_infra_resume_iteration_count'] == 5


@pytest.mark.asyncio
async def test_counter_promotes_to_l1_at_threshold():
    """Counter reaches max_consecutive_infra_resumes → escalate_to_human=True."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 2,  # one below default 3
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),  # unchanged
        resolved_l0s=[_esc(category='infra_issue')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome == WorkflowOutcome.BLOCKED
    f.mark_blocked.assert_awaited_once()
    args, kwargs = f.mark_blocked.await_args
    assert kwargs.get('escalate_to_human') is True
    assert 'counter=3' in args[0] or 'thrash' in args[0].lower()


@pytest.mark.asyncio
async def test_threshold_is_configurable_below_default():
    """Lowering max_consecutive_infra_resumes promotes earlier."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 1,  # one below threshold=2
                'last_infra_resume_iteration_count': 0,
            },
        },
        iteration_log=[],
        resolved_l0s=[_esc(category='infra_issue')],
        max_consecutive_infra_resumes=2,
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome == WorkflowOutcome.BLOCKED
    _, kwargs = f.mark_blocked.await_args
    assert kwargs.get('escalate_to_human') is True


@pytest.mark.asyncio
async def test_no_queue_skips_classification_and_resets_counter():
    """Eval mode (no escalation queue) cannot classify the L0 → reset."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 2,
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),
        no_queue=True,
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    md = _persisted_metadata(f.update_task)
    assert md['retry_ledger']['consecutive_infra_resume_failures'] == 0


@pytest.mark.asyncio
async def test_persistence_failure_escalates_to_human():
    """If scheduler.update_task raises, the counter can't be trusted to have
    landed — escalate to a human immediately rather than logging and
    proceeding (a lost increment would let the infra-resume loop under-fire).

    This is true even below threshold: persist failure always escalates,
    regardless of the counter values themselves.
    """
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 0,
                'last_infra_resume_iteration_count': 0,
            },
        },
        iteration_log=work_entries(1),
        resolved_l0s=[_esc(category='infra_issue')],
        update_task_raises=True,
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome == WorkflowOutcome.BLOCKED
    f.mark_blocked.assert_awaited_once()
    _, kwargs = f.mark_blocked.await_args
    assert kwargs.get('escalate_to_human') is True


@pytest.mark.asyncio
async def test_corrupt_counter_metadata_treated_as_zero():
    """Non-int counter (e.g. legacy task) must not crash the helper.

    RetryLedger validation fails on the whole blob (not just the bad field),
    so the ledger resets to all-zeros rather than raising — same outcome as
    the old per-field ``int()`` parsing, reached via whole-ledger reset.
    """
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 'three',  # corrupt
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),
        resolved_l0s=[_esc(category='infra_issue')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    md = _persisted_metadata(f.update_task)
    assert md['retry_ledger']['consecutive_infra_resume_failures'] == 1


@pytest.mark.asyncio
async def test_non_dict_retry_ledger_treated_as_fresh_ledger():
    """A non-dict ``retry_ledger`` blob (hand-edited/legacy corruption) must
    not crash the helper via ``TypeError`` from ``RetryLedger(**raw)``.

    Unlike ``test_corrupt_counter_metadata_treated_as_zero`` (a dict with a
    bad field, caught by ``ValidationError``), this seeds ``retry_ledger``
    itself as a bare string — ``**raw`` would raise ``TypeError`` if not
    guarded by an isinstance(dict) check. Must reset to a fresh all-zero
    ledger instead of propagating the exception.
    """
    f = _make(
        metadata={'retry_ledger': 'garbage'},
        iteration_log=work_entries(5),
        resolved_l0s=[_esc(category='infra_issue')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    md = _persisted_metadata(f.update_task)
    assert md['retry_ledger']['consecutive_infra_resume_failures'] == 1
    assert md['retry_ledger']['last_infra_resume_iteration_count'] == 5


@pytest.mark.asyncio
async def test_list_retry_ledger_treated_as_fresh_ledger():
    """Same as above but for a list-shaped ``retry_ledger`` blob."""
    f = _make(
        metadata={'retry_ledger': ['not', 'a', 'dict']},
        iteration_log=work_entries(5),
        resolved_l0s=[_esc(category='infra_issue')],
    )

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    md = _persisted_metadata(f.update_task)
    assert md['retry_ledger']['consecutive_infra_resume_failures'] == 1


@pytest.mark.asyncio
async def test_picks_most_recent_resolved_l0_by_resolved_at():
    """Multiple resolved L0s: use the most recent one for category."""
    older = _esc(category='task_failure', resolved_at='2026-04-27T10:00:00Z')
    newer = _esc(category='infra_issue', resolved_at='2026-04-27T12:00:00Z')
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 2,  # threshold=3 default
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),
        resolved_l0s=[older, newer],  # in any order
    )

    outcome = await f.wf._check_infra_resume_thrash()

    # Newer == infra_issue → counter increments to 3 → threshold hit.
    assert outcome == WorkflowOutcome.BLOCKED
    f.mark_blocked.assert_awaited_once()
    _, kwargs = f.mark_blocked.await_args
    assert kwargs.get('escalate_to_human') is True


@pytest.mark.asyncio
async def test_metadata_round_trips_via_scheduler_update():
    """Persisted metadata is the same dict layout the helper expects on
    the next invocation — defends against typo regressions on the metadata
    keys."""
    f = _make(
        metadata={},
        iteration_log=work_entries(3),
        resolved_l0s=[_esc(category='infra_issue')],
    )

    await f.wf._check_infra_resume_thrash()

    md = _persisted_metadata(f.update_task)
    ledger = md['retry_ledger']
    # Both keys must be present and machine-readable on the next call.
    assert isinstance(ledger['consecutive_infra_resume_failures'], int)
    assert isinstance(ledger['last_infra_resume_iteration_count'], int)
    assert ledger['consecutive_infra_resume_failures'] == 1
    assert ledger['last_infra_resume_iteration_count'] == 3


@pytest.mark.asyncio
async def test_persists_memory_hints_from_fresh_backend_metadata():
    """memory_hints added by Stage-2 reconciliation after load survive the write.

    The in-memory copy (self.task['metadata']) does NOT have memory_hints;
    the backend's current metadata DOES.  After _check_infra_resume_thrash the
    backend holds BOTH the incremented counter AND its memory_hints, and the
    in-memory mirror has picked the hints up from the fresh read.
    """
    hints = {'entities': ['E1'], 'queries': ['q1']}
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 1,
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),  # unchanged → infra_issue increments
        resolved_l0s=[_esc(category='infra_issue')],
    )
    backend = FakeMetadataBackend({'memory_hints': hints})
    wire_metadata_backend(f.scheduler, backend, seed=f.wf.task['metadata'], grants=True)

    outcome = await f.wf._check_infra_resume_thrash()

    # Below threshold (2 < 3) → fall through.
    assert outcome is None
    assert backend.blob['retry_ledger']['consecutive_infra_resume_failures'] == 2
    assert backend.blob['memory_hints'] == hints
    assert f.wf.task['metadata']['memory_hints'] == hints


@pytest.mark.asyncio
async def test_get_task_failure_falls_back_to_in_memory_metadata_and_warns(caplog: pytest.LogCaptureFixture) -> None:
    """If scheduler.get_task raises, fall back to in-memory metadata.

    The counter must still advance (no exception escapes), and a WARNING must
    be emitted mentioning the failure so operators can see the degraded path.
    """
    import logging

    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 0,
                'last_infra_resume_iteration_count': 0,
            },
            'memory_hints': {'entities': ['E1']},
        },
        get_task_raises=True,
        iteration_log=work_entries(1),
        resolved_l0s=[_esc(category='infra_issue')],
    )

    with caplog.at_level(logging.WARNING):
        outcome = await f.wf._check_infra_resume_thrash()

    # Must not raise; must fall through (1 < 3 threshold).
    assert outcome is None
    # update_task must still be called once — persistence happens on the fallback path.
    f.update_task.assert_awaited_once()
    md = _persisted_metadata(f.update_task)
    assert list(md) == ['retry_ledger']
    assert md['retry_ledger']['consecutive_infra_resume_failures'] == 1, (
        f'Counter must advance on fallback path; got {md}'
    )
    # The mirror keeps the in-memory memory_hints: the read fell back to them.
    assert f.wf.task['metadata']['memory_hints'] == {'entities': ['E1']}
    # A WARNING with the specific refresh-failure message must be logged.
    warning_texts = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any(
        'failed to refresh metadata before infra-resume thrash' in t
        for t in warning_texts
    ), (
        f'Expected warning about get_task refresh failure; got: {warning_texts}'
    )


# --- Row 9 (task 9178): bookkeeping entries are not agent progress ---------

_BOOKKEEPING_ENTRIES = (
    InterIterationRebase(
        iteration=3, event_label='rebase', old_base='a' * 40, new_base='b' * 40,
        distance_commits=1, cohort='continuous', summary='rebased',
    ),
    PlanStepRederive(iteration=3, rederived_steps=('step-1',), summary='re-derived'),
    StaleBaseReverify(
        verify_attempt=1, old_base='b' * 40, main='c' * 40, distance_commits=2, summary='stale',
    ),
)


@pytest.mark.asyncio
class TestInfraThrashCountsWorkEntries:
    """Row 9: rebase, rederive and stale-base entries are not agent progress."""

    _THRESHOLD = 3
    _LAST_COUNT = 3

    def _workflow(self, tmp_path: Path, *entries):
        f = _make(
            metadata={'retry_ledger': {
                'consecutive_infra_resume_failures': self._THRESHOLD - 1,
                'last_infra_resume_iteration_count': self._LAST_COUNT,
            }},
            resolved_l0s=[_esc(category='infra_issue')],
            max_consecutive_infra_resumes=self._THRESHOLD,
        )
        worktree = tmp_path / 'wt'
        worktree.mkdir()
        artifacts = TaskArtifacts(worktree)
        artifacts.init('99', 'T', 'd', base_commit='base')
        for entry in entries:
            artifacts.append_iteration_entry(entry)
        f.wf.artifacts = artifacts
        return f

    async def test_bookkeeping_growth_is_not_progress(self, tmp_path):
        work = work_entries(self._LAST_COUNT)
        f = self._workflow(tmp_path, *work, *_BOOKKEEPING_ENTRIES)

        outcome = await f.wf._check_infra_resume_thrash()

        assert outcome == WorkflowOutcome.BLOCKED
        f.mark_blocked.assert_awaited_once()
        assert f.mark_blocked.await_args.kwargs.get('escalate_to_human') is True

    async def test_one_more_work_entry_resets_the_counter(self, tmp_path):
        work = work_entries(self._LAST_COUNT + 1)
        f = self._workflow(tmp_path, *work, *_BOOKKEEPING_ENTRIES)

        outcome = await f.wf._check_infra_resume_thrash()

        assert outcome is None
        f.mark_blocked.assert_not_awaited()
        ledger = _persisted_metadata(f.update_task)['retry_ledger']
        assert ledger['consecutive_infra_resume_failures'] == 1
        assert ledger['last_infra_resume_iteration_count'] == self._LAST_COUNT + 1



@pytest.mark.asyncio
async def test_a_refused_counter_write_escalates_to_human():
    """Boundary row 7: a store that refuses the infra-resume counter write is a lost increment."""
    f = _make(
        metadata={
            'retry_ledger': {
                'consecutive_infra_resume_failures': 0,
                'last_infra_resume_iteration_count': 0,
            },
        },
        iteration_log=work_entries(1),
        resolved_l0s=[_esc(category='infra_issue')],
    )
    backend = FakeMetadataBackend.refusing(f.wf.task_id)
    f.update_task.side_effect = backend.update_task

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome == WorkflowOutcome.BLOCKED
    assert_escalated_naming_the_lost_counter(f.mark_blocked, backend, 'infra-resume thrash counter')


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [
    pytest.param((DEFECTS_METADATA_KEY,), id='defects'),
    pytest.param((DONE_PROVENANCE_KEY,), id='done_provenance'),
    pytest.param((DEFECTS_METADATA_KEY, DONE_PROVENANCE_KEY), id='both'),
])
async def test_counter_write_on_a_task_carrying_defect_records_lands(held):
    """esc-11735: the counter write must not carry the write-authority records the store refuses.

    Each single-record seed reproduces its own refusal code against a
    whole-blob write: ``defect_records_via_update_task`` (the code esc-11735
    observed) and ``done_provenance_via_update_task``.
    """
    f = _make(
        metadata={
            **metadata_with_write_authority_records(held),
            'retry_ledger': {
                'consecutive_infra_resume_failures': 1,
                'last_infra_resume_iteration_count': 5,
            },
        },
        iteration_log=work_entries(5),
        resolved_l0s=[_esc(category='infra_issue')],
    )
    backend = FakeMetadataBackend()
    wire_metadata_backend(f.scheduler, backend, seed=f.wf.task['metadata'], grants=True)
    before = copy.deepcopy(backend.blob)

    outcome = await f.wf._check_infra_resume_thrash()

    assert outcome is None
    f.mark_blocked.assert_not_awaited()
    assert backend.blob['retry_ledger']['consecutive_infra_resume_failures'] == 2
    assert {k: v for k, v in backend.blob.items() if k != 'retry_ledger'} == {
        k: v for k, v in before.items() if k != 'retry_ledger'
    }
