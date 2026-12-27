"""Tests for ``TaskWorkflow._run_single_session`` — the SIMPLE_TASK (Lever C) and LEAF_OWNER paths."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import pydantic_spec
from _plan_model_helpers import read_model
from _workflow_helpers import FakeMetadataBackend, wire_metadata_backend
from shared.cli_result import AgentResult, CliSubtype
from shared.execution_path import ExecutionPath
from shared.task_text_fingerprint import task_text_fingerprint

from orchestrator.agents.roles import ROLES, SIMPLE_TASK, AgentRole
from orchestrator.artifacts import PlanConfirmation, TaskArtifacts
from orchestrator.config import OrchestratorConfig, RidersConfig
from orchestrator.defect_tests import PlanCheckSite
from orchestrator.event_store import EventType
from orchestrator.execution_path import SelectionReason
from orchestrator.leaf_owner_path_config import LeafOwnerPathConfig
from orchestrator.requeue_cause import RequeueCause
from orchestrator.scheduler import BlastRadiusResult, TerminalExitRejection, files_to_modules
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome


@dataclass
class _Fixture:
    wf: TaskWorkflow
    artifacts: TaskArtifacts
    handle_blast_radius_expansion: AsyncMock
    update_task: AsyncMock
    invocation_count: list[int]
    event_emit: MagicMock
    set_task_status: AsyncMock
    invoked_roles: list[AgentRole]
    detect_committed_work: AsyncMock
    build_simple_task_prompt: AsyncMock
    build_leaf_owner_prompt: AsyncMock
    handle_unactionable: AsyncMock
    # Opt-in merge-faithful backend (task 3579); None unless the test passed one.
    metadata_backend: FakeMetadataBackend | None = None


def _make_result(
    *,
    success: bool = True,
    output: str = 'done',
    cost_usd: float = 0.10,
    turns: int = 5,
    duration_ms: int = 1000,
    subtype: str | None = None,
    api_error_status: int | None = None,
    timed_out: bool = False,
    transcript_turns: int | None = None,
    output_tokens: int | None = None,
) -> AgentResult:
    return AgentResult(
        success=success,
        output=output,
        cost_usd=cost_usd,
        duration_ms=duration_ms,
        turns=turns,
        session_id='sid',
        structured_output=None,
        subtype=subtype if subtype is not None else ('success' if success else 'error'),
        stderr='',
        account_name='test',
        timed_out=timed_out,
        schema_salvaged=False,
        api_error_status=api_error_status,
        transcript_turns=transcript_turns,
        output_tokens=output_tokens,
    )


def _make(
    *,
    worktree: Path,
    project_root: Path,
    task_id: str = '500',
    plan_to_write: dict | None = None,
    invoke_outcome: AgentResult | None = None,
    write_unactionable: bool = False,
    blast_radius_grants: bool = True,
    task_metadata: dict | None = None,
    modules: list[str] | None = None,
    metadata_backend: FakeMetadataBackend | None = None,
) -> _Fixture:
    worktree.mkdir(parents=True, exist_ok=True)
    project_root.mkdir(parents=True, exist_ok=True)

    artifacts = TaskArtifacts(worktree)
    artifacts.init(task_id, 'Document foo', 'd', base_commit='base123')

    # `files` first so a caller-supplied task_metadata CAN override it (task
    # 3579 needs to seed a dispatch-time files list); the three existing
    # task_metadata= callers pass routing/complexity only, never files.
    task_md = {'files': ['mod_a/foo.py'], **(task_metadata or {})}

    assignment = MagicMock()
    assignment.task_id = task_id
    assignment.task = {
        'id': task_id,
        'title': 'Document foo',
        'description': 'Add a docstring to foo.',
        'metadata': task_md,
    }
    assignment.modules = list(modules) if modules is not None else ['mod_a']

    _spec = pydantic_spec(OrchestratorConfig)
    config = MagicMock(spec_set=_spec)
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.lock_depth = 2
    config.steward_completion_timeout = 300.0
    config.project_root = project_root
    config.simple_task_enabled = True
    config.budgets.simple_task = 1.50
    config.max_turns.simple_task = 30
    config.leaf_owner_path = LeafOwnerPathConfig()

    handle_blast_radius_expansion = AsyncMock(
        return_value=BlastRadiusResult(applied=blast_radius_grants),
    )
    update_task = AsyncMock(return_value=True)
    scheduler = MagicMock()
    scheduler.set_task_status = AsyncMock()
    scheduler.handle_blast_radius_expansion = handle_blast_radius_expansion
    scheduler.update_task = update_task
    if metadata_backend is not None:
        handle_blast_radius_expansion, update_task = wire_metadata_backend(
            scheduler, metadata_backend,
            seed=task_md, grants=blast_radius_grants,
        )

    git_ops = MagicMock()
    git_ops.is_ancestor = AsyncMock(return_value=True)
    git_ops.get_main_sha = AsyncMock(return_value='mainsha')

    build_simple_task_prompt = AsyncMock(return_value='simple-task-prompt')
    build_leaf_owner_prompt = AsyncMock(return_value='leaf-owner-prompt')
    briefing = MagicMock()
    briefing.build_simple_task_prompt = build_simple_task_prompt
    briefing.build_leaf_owner_prompt = build_leaf_owner_prompt

    wf = TaskWorkflow(
        assignment=assignment,
        config=config,
        git_ops=git_ops,
        scheduler=scheduler,
        briefing=briefing,
        mcp=MagicMock(),
    )
    wf.artifacts = artifacts
    wf.worktree = worktree

    invocation_count = [0]
    invoked_roles: list[AgentRole] = []

    async def _fake_invoke(role, prompt, worktree_arg, **_kwargs):
        invocation_count[0] += 1
        invoked_roles.append(role)
        await prompt()
        # Side-effects to simulate the agent: write plan + mark done.
        if plan_to_write is not None:
            artifacts.artifact_path('plan.json').write_text(json.dumps(plan_to_write))
        if write_unactionable:
            artifacts.write_unactionable_task(reason='spec broken', evidence='nope')
        if invoke_outcome is not None:
            return invoke_outcome
        return _make_result()

    wf._invoke = _fake_invoke  # type: ignore[assignment]
    handle_unactionable = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
    wf._handle_unactionable_task_report = handle_unactionable
    wf._mark_blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)  # type: ignore[assignment]
    detect_committed_work = AsyncMock(return_value=[])
    wf._detect_committed_branch_work = detect_committed_work
    wf._escalation_rulings = AsyncMock(return_value=())

    event_emit = MagicMock()
    wf.event_store = MagicMock()
    wf.event_store.emit = event_emit

    return _Fixture(
        wf=wf,
        artifacts=artifacts,
        handle_blast_radius_expansion=handle_blast_radius_expansion,
        update_task=update_task,
        invocation_count=invocation_count,
        event_emit=event_emit,
        set_task_status=scheduler.set_task_status,
        invoked_roles=invoked_roles,
        detect_committed_work=detect_committed_work,
        build_simple_task_prompt=build_simple_task_prompt,
        build_leaf_owner_prompt=build_leaf_owner_prompt,
        handle_unactionable=handle_unactionable,
        metadata_backend=metadata_backend,
    )


def _good_plan() -> dict:
    return {
        'task_id': '500',
        'title': 'Document foo',
        'analysis': 'Add a docstring',
        'files': ['mod_a/foo.py'],
        'prerequisites': [],
        'steps': [
            {'id': 'step-1', 'type': 'impl', 'description': 'add docstring',
             'status': 'done', 'commit': 'abc123'},
        ],
    }


@pytest.mark.asyncio
async def test_simple_task_success_returns_planned(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=_good_plan(),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome == WorkflowOutcome.PLANNED
    assert f.invocation_count == [1]
    plan = f.artifacts.read_plan()
    assert plan['_session_id'] == f.wf.session_id
    assert plan['_task_text_fp'] == task_text_fingerprint('Add a docstring to foo.', None)
    assert read_model(f.artifacts).lifecycle.confirmation is PlanConfirmation.INJECTED

    skip_calls = [
        c for c in f.event_emit.call_args_list
        if c.args and c.args[0] == EventType.phase_skipped
    ]
    assert len(skip_calls) == 1
    data = skip_calls[0].kwargs['data']
    assert data['reason'] == 'architect_skipped_simple_task'
    assert data['classifier_signals']['title'] == 'Document foo'

    # optimistic_path stamped for auto-eval, as a narrow single-key merge
    # write (task 3579) — a positional payload, NOT the whole metadata blob.
    update_calls = [
        c for c in f.update_task.call_args_list
        if len(c.args) >= 2
        and isinstance(c.args[1], dict)
        and c.args[1].get('optimistic_path') == 'simple_task'
        and c.kwargs.get('metadata_mode') == 'merge'
    ]
    assert update_calls
    # Single-key payload: a regression that re-broadens it to a whole blob
    # would clobber sibling keys such as metadata.files.
    assert set(update_calls[-1].args[1]) == {'optimistic_path'}


@pytest.mark.asyncio
async def test_simple_task_no_plan_falls_through(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=None,  # agent doesn't write plan.json
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome is None


@pytest.mark.asyncio
async def test_simple_task_no_steps_done_falls_through(tmp_path: Path):
    plan = _good_plan()
    plan['steps'][0]['status'] = 'pending'  # nothing marked done
    plan['steps'][0]['commit'] = None

    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=plan,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome is None


@pytest.mark.asyncio
async def test_simple_task_unactionable_returns_blocked(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        write_unactionable=True,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome == WorkflowOutcome.BLOCKED
    f.handle_unactionable.assert_awaited_once()


@pytest.mark.asyncio
async def test_simple_task_invoke_failure_falls_through(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(success=False, output=''),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome is None


def _saturation_stamp_calls(update_task: AsyncMock) -> list:
    """Every scheduler.update_task call that is a merge-mode routing write
    flipping ``simple_saturated`` True — i.e. the ``_stamp_single_session_saturated``
    write, positional payload ``{'routing': {..., 'simple_saturated': True}}``
    with ``metadata_mode='merge'``."""
    return [
        c for c in update_task.call_args_list
        if len(c.args) >= 2
        and isinstance(c.args[1], dict)
        and isinstance(c.args[1].get('routing'), dict)
        and c.args[1]['routing'].get('simple_saturated') is True
        and c.kwargs.get('metadata_mode') == 'merge'
    ]


@pytest.mark.asyncio
async def test_simple_task_max_turns_stamps_saturated(tmp_path: Path):
    """A SIMPLE_TASK invocation that ends at max_turns (subtype
    ``error_max_turns`` → classify MAX_TURNS) falls through to the architect
    path AND stamps ``metadata.routing.simple_saturated=True`` via a merge-mode
    routing write, so subsequent dispatches skip the simple path (task ν)."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(
            success=False, subtype='error_max_turns', output='',
        ),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    stamp_calls = _saturation_stamp_calls(f.update_task)
    assert stamp_calls, (
        'expected a merge-mode routing stamp with simple_saturated=True'
    )
    # _invoke is stubbed so no _record_routing_decision write intervenes —
    # the stamp is the sole routing write.
    assert stamp_calls[0].args[0] == f.wf.task_id
    # The persistence-independent in-memory flip is what makes the very next
    # in-dispatch _select_execution_path read skip SIMPLE_TASK — assert it landed
    # regardless of the (here-succeeding) scheduler write.
    assert f.wf.task['metadata']['routing']['simple_saturated'] is True


@pytest.mark.asyncio
async def test_simple_task_max_turns_in_memory_stamp_survives_write_failure(
    tmp_path: Path,
):
    """The saturation stamp is best-effort: when the merge-mode scheduler write
    raises, ``_run_single_session`` still falls through, returning None (the exception is
    swallowed inside ``_stamp_single_session_saturated``, never propagated to crash the
    fall-through to the architect) AND the persistence-independent in-memory
    ``self.task['metadata']['routing']['simple_saturated']`` flip still lands —
    so the very next in-dispatch gate read observes the retired label (task ν)."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(
            success=False, subtype='error_max_turns', output='',
        ),
    )
    # On the max_turns failure path the ONLY update_task call is the stamp
    # write, so a blanket side_effect targets exactly that write.
    f.update_task.side_effect = RuntimeError('scheduler write failed')

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    assert f.wf.task['metadata']['routing']['simple_saturated'] is True


@pytest.mark.asyncio
async def test_simple_task_max_turns_already_saturated_no_double_write(
    tmp_path: Path,
):
    """``_stamp_single_session_saturated`` is idempotent: when the task is ALREADY
    saturated, a fresh max_turns failure early-returns before touching the
    scheduler — no double merge-write occurs — and the pre-existing in-memory
    flag is preserved (task ν)."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        task_metadata={'routing': {'simple_saturated': True}},
        invoke_outcome=_make_result(
            success=False, subtype='error_max_turns', output='',
        ),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    # Idempotent early-return: no scheduler write at all on this failure path.
    f.update_task.assert_not_awaited()
    assert not _saturation_stamp_calls(f.update_task)
    assert f.wf.task['metadata']['routing']['simple_saturated'] is True


@pytest.mark.asyncio
async def test_simple_task_generic_failure_does_not_stamp(tmp_path: Path):
    """A non-max_turns SIMPLE_TASK failure (subtype ``error_empty_output`` →
    classify EMPTY_OUTPUT) falls through WITHOUT stamping saturation — only a
    demonstrated turn-cap exhaustion retires the simple label (task ν)."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(
            success=False, subtype='error_empty_output', output='',
        ),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    assert not _saturation_stamp_calls(f.update_task)


_SERVER_ERROR_RESULTS = [
    pytest.param(
        _make_result(success=False, output='API Error: 529', subtype='', turns=0,
                     cost_usd=0.0, api_error_status=529),
        id='fast_529',
    ),
    pytest.param(
        _make_result(success=False, output='', subtype='error_empty_output', turns=0,
                     cost_usd=0.0, api_error_status=529, timed_out=True,
                     transcript_turns=0),
        id='flushed_529_kill',
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('result', _SERVER_ERROR_RESULTS)
async def test_simple_task_server_error_requeues(tmp_path: Path, result: AgentResult):
    """A provider 5xx re-pends the row onto the transient lane instead of
    falling through to the architect in the same dispatch, straight back into
    the outage (plans/server-side-api-error-handling-prd.md decision 9)."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=result,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is WorkflowOutcome.REQUEUED
    assert f.invocation_count == [1]
    f.set_task_status.assert_awaited_once_with(f.wf.task_id, 'pending')
    report = f.wf._terminal_report
    assert report is not None
    assert report.api_error_status == 529
    assert report.requeue_cause is RequeueCause.PROVIDER_SERVER_ERROR
    assert 'agent API error: HTTP 529' in report.reason
    assert not _saturation_stamp_calls(f.update_task)


@pytest.mark.asyncio
async def test_simple_task_server_error_on_a_done_row_drops_the_requeue(tmp_path: Path):
    """A row already done refuses the re-pend; the work landed, so the slot
    exits DONE rather than falling through to the architect."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(
            success=False, output='API Error: 529', subtype='', turns=0,
            cost_usd=0.0, api_error_status=529,
        ),
    )
    f.set_task_status.side_effect = TerminalExitRejection(
        task_id=f.wf.task_id,
        old_status='done',
        target_status='pending',
        raw='terminal-exit gate',
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is WorkflowOutcome.DONE
    assert f.invocation_count == [1]


@pytest.mark.asyncio
async def test_simple_task_max_turns_with_incidental_5xx_still_saturates(tmp_path: Path):
    """The turn ceiling outranks a 5xx that rode along: the run did real work,
    so the simple label is retired and the 5xx buys no requeue."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(
            success=False, subtype='error_max_turns', output='', turns=30,
            output_tokens=900, api_error_status=503,
        ),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    assert _saturation_stamp_calls(f.update_task)
    f.set_task_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_simple_task_client_error_falls_through(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_make_result(
            success=False, output='API Error: 429', subtype='', turns=0,
            cost_usd=0.0, api_error_status=429,
        ),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    f.set_task_status.assert_not_awaited()


@pytest.mark.asyncio
async def test_simple_task_invoke_exception_falls_through(tmp_path: Path):
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path / 'proj')

    async def _raising(*args, **kwargs):
        raise RuntimeError('transient')

    f.wf._invoke = _raising  # type: ignore[assignment]

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome is None


@pytest.mark.asyncio
async def test_simple_task_blocking_dependency_falls_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=_good_plan(),
    )

    async def _reports_blocking_dependency(*args, **kwargs):
        f.artifacts.write_blocking_dependency(
            depends_on_task_id='499', reason='needs 499 first',
            main_sha_at_report='mainsha',
        )
        return _make_result()

    monkeypatch.setattr(f.wf, '_invoke', _reports_blocking_dependency)

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome is None


@pytest.mark.asyncio
async def test_blast_radius_expansion_invoked_when_files_grow(tmp_path: Path):
    plan = _good_plan()
    plan['files'] = ['mod_b/x.py']  # different module from mod_a

    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=plan,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)
    assert outcome == WorkflowOutcome.PLANNED
    f.handle_blast_radius_expansion.assert_awaited_once()


def _conflicting_plan() -> dict:
    plan = _good_plan()
    plan['files'] = ['mod_b/x.py']  # a module the task does not hold
    return plan


@pytest.mark.asyncio
async def test_simple_task_lock_conflict_requeues(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=_conflicting_plan(), blast_radius_grants=False,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome == WorkflowOutcome.REQUEUED
    f.handle_blast_radius_expansion.assert_awaited_once()
    assert f.wf.modules == ['mod_a']
    assert not [
        c for c in f.update_task.call_args_list
        if len(c.args) >= 2
        and isinstance(c.args[1], dict)
        and 'optimistic_path' in c.args[1]
    ]
    assert not [
        c for c in f.event_emit.call_args_list
        if c.args and c.args[0] == EventType.phase_skipped
        and c.kwargs['data']['reason'] == 'architect_skipped_simple_task'
    ]


@pytest.mark.asyncio
async def test_simple_task_lock_conflict_with_dead_repend_requeues(tmp_path: Path):
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=_conflicting_plan(), blast_radius_grants=False,
    )
    f.handle_blast_radius_expansion.return_value = BlastRadiusResult(
        applied=False,
        repend_error=RuntimeError(
            'set_task_status(500, pending) failed after 4 transient retries',
        ),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome == WorkflowOutcome.REQUEUED


@pytest.mark.asyncio
async def test_selects_simple_task_for_a_clean_simple_task(tmp_path: Path):
    """The dispatch-time selector picks SIMPLE_TASK for a clean author-declared
    simple task: no initial_plan, simple_task_enabled, no auto_eval_redo /
    force_full_path / hard-blocker, and NOT saturated."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        task_metadata={'complexity': 'simple'},
    )
    f.wf.initial_plan = None

    assert f.wf._select_execution_path().path is ExecutionPath.SIMPLE_TASK


@pytest.mark.asyncio
async def test_does_not_select_simple_task_when_saturated(tmp_path: Path):
    """Once ``metadata.routing.simple_saturated`` is stamped (task ν), the selector
    skips SIMPLE_TASK even for an otherwise-clean simple task — the demonstrated-
    wrong label is not re-trusted, so the full architect path runs."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        task_metadata={'complexity': 'simple', 'routing': {'simple_saturated': True}},
    )
    f.wf.initial_plan = None

    assert f.wf._select_execution_path().path is not ExecutionPath.SIMPLE_TASK


@pytest.mark.parametrize(('last_step_status', 'path', 'reason'), [
    ('done', ExecutionPath.PIPELINE, SelectionReason.PLAN_FINISHED),
    ('pending', ExecutionPath.SIMPLE_TASK, SelectionReason.DECLARED),
], ids=['finished', 'unfinished'])
def test_a_redispatch_over_a_finished_plan_resumes_it_instead_of_rerunning_the_session(
    tmp_path: Path, last_step_status: str, path: ExecutionPath, reason: SelectionReason,
):
    """A stamped plan with every step done, left by an earlier dispatch, is resumed through the
    pipeline's revalidation; a fresh session's create_plan would overwrite it."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        task_metadata={'complexity': 'simple'},
    )
    f.wf.initial_plan = None
    plan = _good_plan()
    plan['steps'].append({'id': 'step-2', 'type': 'impl', 'description': 'more', 'status': last_step_status})
    f.artifacts.write_plan(plan)
    f.artifacts.confirm_injected_plan()
    f.artifacts.stamp_plan_provenance('earlier-session')

    selection = f.wf._select_execution_path()

    assert (selection.path, selection.reason) == (path, reason)


@pytest.mark.asyncio
async def test_optimistic_stamp_preserves_narrowed_files(tmp_path: Path):
    """Task 3579: the optimistic_path stamp must not write back the stale
    dispatch-time metadata blob — at shallow-merge mode its ``files`` key
    overwrites the NARROWED set ``_reconcile_scope_locks`` just persisted."""
    plan = _good_plan()
    plan['files'] = ['mod_a/src/foo.py']
    backend = FakeMetadataBackend()

    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=plan,
        task_metadata={'files': ['mod_a/src/foo.py', 'mod_b/src/bar.py']},
        modules=['mod_a/src', 'mod_b/src'],
        metadata_backend=backend,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome == WorkflowOutcome.PLANNED
    # The reconcile ran and persisted the narrowed set.
    assert backend.blast_radius_calls
    assert backend.blast_radius_calls[-1][2] == ['mod_a/src/foo.py']
    # ...and the stamp did NOT revert it.
    assert backend.blob['files'] == ['mod_a/src/foo.py']
    # The stamp itself still landed, in the backend and in memory — so a
    # failure above is the clobber, not a missing stamp.
    assert backend.blob['optimistic_path'] == 'simple_task'
    assert f.wf.task['metadata']['optimistic_path'] == 'simple_task'


@pytest.mark.asyncio
async def test_unchanged_lock_set_heals_wiped_metadata_files(tmp_path: Path):
    """Task 3113: a SIMPLE_TASK whose plan modules equal the held lock set,
    dispatched with a wiped ``metadata.files``, leaves the plan boundary with
    the scope restored from plan.files — and task 4031's ``plan_text_fp``
    mirror survives that heal write."""
    plan = _good_plan()
    held = files_to_modules(plan['files'], 2)
    backend = FakeMetadataBackend()

    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=plan,
        task_metadata={'files': []},
        modules=held,
        metadata_backend=backend,
    )
    assert set(f.wf.modules) == set(files_to_modules(plan['files'], f.wf.config.lock_depth))

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome == WorkflowOutcome.PLANNED
    assert backend.blast_radius_calls == []
    assert backend.blob['files'] == plan['files']
    assert backend.blob['plan_text_fp'] == task_text_fingerprint(
        'Add a docstring to foo.', None,
    )


@pytest.mark.asyncio
async def test_optimistic_stamp_preserves_widened_files(tmp_path: Path):
    """Task 3579, the other direction: the stale dispatch-time blob written
    back at shallow-merge mode also re-NARROWS a scope the reconcile just
    widened."""
    plan = _good_plan()
    plan['files'] = ['mod_a/src/foo.py', 'mod_b/src/bar.py']
    backend = FakeMetadataBackend()

    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=plan,
        task_metadata={'files': ['mod_a/src/foo.py']},
        modules=['mod_a/src'],
        metadata_backend=backend,
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome == WorkflowOutcome.PLANNED
    assert backend.blast_radius_calls
    assert backend.blast_radius_calls[-1][2] == [
        'mod_a/src/foo.py', 'mod_b/src/bar.py',
    ]
    assert backend.blob['files'] == ['mod_a/src/foo.py', 'mod_b/src/bar.py']
    assert backend.blob['optimistic_path'] == 'simple_task'
    assert f.wf.task['metadata']['optimistic_path'] == 'simple_task'


@pytest.mark.asyncio
async def test_optimistic_stamp_mirrors_in_memory_when_persist_fails(
    tmp_path: Path,
):
    """Task 3579: the in-memory mirror sits OUTSIDE the scheduler-write try, so
    a failed persist must still leave optimistic_path readable in-process (the
    harness auto-eval hook reads it there) and must not change the outcome."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        plan_to_write=_good_plan(),
    )
    f.wf.scheduler.update_task = AsyncMock(  # type: ignore[attr-defined]
        side_effect=RuntimeError('backend down'),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    # Non-vacuity: the raising write really was attempted.
    assert f.wf.scheduler.update_task.await_count >= 1  # type: ignore[attr-defined]
    assert outcome == WorkflowOutcome.PLANNED
    assert f.wf.task['metadata']['optimistic_path'] == 'simple_task'


@pytest.mark.asyncio
async def test_optimistic_stamp_survives_non_dict_metadata(tmp_path: Path):
    """Task 3579: the mirror normalises a None/non-dict metadata before
    assigning. ``setdefault`` would return the existing None and raise
    TypeError — which, sitting outside the try, would escape this
    fire-and-forget stamp into its caller."""
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path / 'proj')

    for corrupt in (None, '{"files": []}', ['not', 'a', 'dict']):
        f.wf.task['metadata'] = corrupt

        await f.wf._stamp_optimistic_path('simple_task')

        assert f.wf.task['metadata'] == {'optimistic_path': 'simple_task'}


# --- The leaf-owner path through the same runner (task 5372) ----------------

_LEAF: dict = {'execution_path': 'leaf_owner'}


def _leaf(tmp_path: Path, **kwargs) -> _Fixture:
    return _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        task_metadata={**_LEAF, **kwargs.pop('task_metadata', {})}, **kwargs,
    )


def _routing_flag_stamps(update_task: AsyncMock, flag: str) -> list:
    """Every merge-mode routing write flipping *flag* True."""
    return [
        c for c in update_task.call_args_list
        if len(c.args) >= 2
        and isinstance(c.args[1], dict)
        and isinstance(c.args[1].get('routing'), dict)
        and c.args[1]['routing'].get(flag) is True
        and c.kwargs.get('metadata_mode') == 'merge'
    ]


def _budget_failure() -> AgentResult:
    return _make_result(success=False, subtype=CliSubtype.ERROR_MAX_BUDGET_USD.value, output='')


def _max_turns_failure() -> AgentResult:
    return _make_result(success=False, subtype='error_max_turns', output='')


@pytest.mark.asyncio
async def test_leaf_owner_success_returns_planned(tmp_path: Path):
    f = _leaf(tmp_path, plan_to_write=_good_plan())
    check_plan = AsyncMock(return_value=None)
    f.wf._check_plan = check_plan

    outcome = await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    assert outcome == WorkflowOutcome.PLANNED
    assert f.invoked_roles == [ROLES['leaf_owner']]
    f.build_leaf_owner_prompt.assert_awaited_once()
    f.build_simple_task_prompt.assert_not_awaited()
    check_plan.assert_awaited_once_with(PlanCheckSite.LEAF_OWNER, repaired=False)
    assert [
        c for c in f.update_task.call_args_list
        if len(c.args) >= 2 and c.args[1] == {'optimistic_path': 'leaf_owner'}
        and c.kwargs.get('metadata_mode') == 'merge'
    ]
    assert f.wf.task['metadata']['optimistic_path'] == 'leaf_owner'
    skip_reasons = [
        c.kwargs['data']['reason'] for c in f.event_emit.call_args_list
        if c.args and c.args[0] == EventType.phase_skipped
    ]
    assert skip_reasons == ['architect_skipped_leaf_owner']
    assert read_model(f.artifacts).lifecycle.confirmation is PlanConfirmation.INJECTED


@pytest.mark.asyncio
async def test_the_simple_path_runs_the_simple_task_role(tmp_path: Path):
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path / 'proj', plan_to_write=_good_plan())

    assert await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK) == WorkflowOutcome.PLANNED

    assert f.invoked_roles == [SIMPLE_TASK]
    f.build_leaf_owner_prompt.assert_not_awaited()


@pytest.mark.asyncio
async def test_leaf_owner_max_turns_stamps_its_own_saturation_flag(tmp_path: Path):
    f = _leaf(tmp_path, invoke_outcome=_max_turns_failure())

    outcome = await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    assert outcome is None
    assert _routing_flag_stamps(f.update_task, 'leaf_owner_saturated')
    assert not _routing_flag_stamps(f.update_task, 'simple_saturated')
    routing = f.wf.task['metadata']['routing']
    assert routing['leaf_owner_saturated'] is True
    assert routing['simple_saturated'] is False


@pytest.mark.asyncio
async def test_leaf_owner_budget_exhaustion_stamps_its_saturation_flag(tmp_path: Path):
    f = _leaf(tmp_path, invoke_outcome=_budget_failure())

    outcome = await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    assert outcome is None
    assert _routing_flag_stamps(f.update_task, 'leaf_owner_saturated')
    assert f.wf.task['metadata']['routing']['leaf_owner_saturated'] is True


@pytest.mark.asyncio
async def test_simple_task_budget_exhaustion_now_stamps_saturation(tmp_path: Path):
    """The deliberate widening (task 5372): a dollar cap saturates like a turn cap."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
        invoke_outcome=_budget_failure(),
    )

    outcome = await f.wf._run_single_session(ExecutionPath.SIMPLE_TASK)

    assert outcome is None
    assert _routing_flag_stamps(f.update_task, 'simple_saturated')
    assert not _routing_flag_stamps(f.update_task, 'leaf_owner_saturated')


@pytest.mark.asyncio
async def test_leaf_owner_timeout_stamps_nothing(tmp_path: Path):
    f = _leaf(tmp_path, invoke_outcome=_make_result(success=False, timed_out=True, output=''))

    outcome = await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    assert outcome is None
    assert not _routing_flag_stamps(f.update_task, 'leaf_owner_saturated')
    assert not _routing_flag_stamps(f.update_task, 'simple_saturated')


@pytest.mark.asyncio
async def test_leaf_owner_unactionable_returns_blocked(tmp_path: Path):
    f = _leaf(tmp_path, write_unactionable=True)

    outcome = await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    assert outcome == WorkflowOutcome.BLOCKED
    f.handle_unactionable.assert_awaited_once()


@pytest.mark.parametrize('path', [ExecutionPath.SIMPLE_TASK, ExecutionPath.LEAF_OWNER], ids=str)
@pytest.mark.asyncio
async def test_an_already_done_report_routes_to_its_handler(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: ExecutionPath,
):
    f = _leaf(tmp_path) if path is ExecutionPath.LEAF_OWNER else _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj',
    )
    already_done = AsyncMock(return_value=WorkflowOutcome.DONE)
    f.wf._handle_already_done_report = already_done

    async def _reports_already_done(*args, **kwargs):
        f.artifacts.write_already_done(commit='mainsha', evidence='on main')
        return _make_result()

    monkeypatch.setattr(f.wf, '_invoke', _reports_already_done)

    assert await f.wf._run_single_session(path) == WorkflowOutcome.DONE
    already_done.assert_awaited_once()


@pytest.mark.asyncio
async def test_leaf_owner_blocking_dependency_falls_through(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    f = _leaf(tmp_path, plan_to_write=_good_plan())

    async def _reports_blocking_dependency(*args, **kwargs):
        f.artifacts.write_blocking_dependency(
            depends_on_task_id='499', reason='needs 499 first',
            main_sha_at_report='mainsha',
        )
        return _make_result()

    monkeypatch.setattr(f.wf, '_invoke', _reports_blocking_dependency)

    assert await f.wf._run_single_session(ExecutionPath.LEAF_OWNER) is None


@pytest.mark.asyncio
async def test_leaf_owner_plan_without_a_done_step_falls_through(tmp_path: Path):
    plan = _good_plan()
    plan['steps'][0]['status'] = 'pending'
    plan['steps'][0]['commit'] = None
    f = _leaf(tmp_path, plan_to_write=plan)

    assert await f.wf._run_single_session(ExecutionPath.LEAF_OWNER) is None


@pytest.mark.asyncio
async def test_committed_branch_work_reaches_the_leaf_owner_briefing(tmp_path: Path):
    committed = [{'sha': 'a' * 40, 'subject': 'step-1 landed'}]
    f = _leaf(tmp_path, plan_to_write=_good_plan())
    f.detect_committed_work.return_value = committed

    await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    build = f.build_leaf_owner_prompt
    assert build.await_args is not None
    assert build.await_args.kwargs['committed_work'] == committed


@pytest.mark.asyncio
async def test_a_failing_committed_work_probe_degrades_to_no_commits(tmp_path: Path):
    f = _leaf(tmp_path, plan_to_write=_good_plan())
    f.detect_committed_work.side_effect = RuntimeError('committed-work probe failed')

    outcome = await f.wf._run_single_session(ExecutionPath.LEAF_OWNER)

    assert outcome == WorkflowOutcome.PLANNED
    build = f.build_leaf_owner_prompt
    assert build.await_args is not None
    assert build.await_args.kwargs['committed_work'] == []


@pytest.mark.asyncio
async def test_the_pipeline_is_not_a_single_session_path(tmp_path: Path):
    f = _make(worktree=tmp_path / 'wt', project_root=tmp_path / 'proj')

    with pytest.raises(ValueError, match='pipeline'):
        await f.wf._run_single_session(ExecutionPath.PIPELINE)
    assert f.invoked_roles == []


# --- Rider offers (task 8438, plans/followup-riders-prd.md sketch row 20) ---


@pytest.mark.asyncio
@pytest.mark.parametrize('path', [ExecutionPath.SIMPLE_TASK, ExecutionPath.LEAF_OWNER])
async def test_a_single_session_host_is_offered_no_riders(tmp_path: Path, path: ExecutionPath):
    """Riders ride the pipeline's plan boundary only: a single-session host never reads the pool."""
    f = _make(
        worktree=tmp_path / 'wt', project_root=tmp_path / 'proj', plan_to_write=_good_plan(),
        task_metadata=_LEAF if path is ExecutionPath.LEAF_OWNER else None,
    )
    f.wf.config.riders = RidersConfig(enabled=True)
    read_tasks = AsyncMock(return_value=[])
    f.wf.scheduler.read_tasks = read_tasks
    f.wf._check_plan = AsyncMock(return_value=None)

    outcome = await f.wf._run_single_session(path)

    assert outcome == WorkflowOutcome.PLANNED
    read_tasks.assert_not_awaited()
    rider_events = {EventType.rider_offered, EventType.rider_offers_skipped}
    assert [c for c in f.event_emit.call_args_list if c.args and c.args[0] in rider_events] == []
