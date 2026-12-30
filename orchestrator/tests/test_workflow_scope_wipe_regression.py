"""A diverged ``metadata.files`` is healed FROM plan.files at the plan boundary (task 3113).

Two reify shapes reached a dispatch whose ``metadata.files`` no longer
described the plan: 5367 with an EMPTY record (the sha-less done reconcile
wiped it) and 5602 with a non-empty but WRONG one.  Both re-dispatched with
the held lock set already equal to the plan's, so the scope-reconciliation
choke point took its unchanged-module branch and persisted nothing, and the
MERGE-entry tripwire fired.

The heal's predicate is module-set divergence between ``metadata.files`` and
plan.files, not emptiness, and it restores from plan.files, the authoritative
source.  It belongs to the plan boundary alone: the scope grant persists its
own file-level set, so a diverged record is written once on either path.
The dispatch that adopts a crash-recovered plan is also a plan boundary
(task 15529).
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _allowlist_widening import WIDENED_ENTRY, widen_allowlist
from _orch_helpers import pydantic_spec
from _workflow_helpers import PLAN, AgentStub, FakeBriefing, FakeScheduler, agent_side_artifacts
from _workflow_run import WorkflowRun
from escalation.classify import SCOPE_DIVERGENCE_SUGGESTED_ACTION
from escalation.queue import EscalationQueue
from shared.cli_result import AgentResult
from shared.locking import strip_directory_locks

from orchestrator.agents.review_briefing import ReviewBriefing
from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import OrchestratorConfig
from orchestrator.escalation_moot import MootClass, moot_class
from orchestrator.module_charter import derive_modules
from orchestrator.requeue_cause import RequeueCause
from orchestrator.scheduler import BlastRadiusResult, TaskAssignment
from orchestrator.task_write import MetadataWriteFailed
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome, WorkflowState

pytestmark = pytest.mark.medium

_LOCK_DEPTH = 2
_TASK_ID = '5602'
_HINTS = {'entities': ['E1'], 'queries': ['q1']}
_PLAN_FILES = [
    'src/a/x.py', 'src/a/y.py', 'src/b/z.py', 'src/b/w.py',
    'tests/c/test_x.py', 'tests/c/test_z.py',
]


def _modules(files: list[str]) -> list[str]:
    return derive_modules(files, _LOCK_DEPTH, task_id=_TASK_ID)


def _make(
    tmp_path: Path, *, metadata: dict, modules: list[str],
    scheduler: FakeScheduler | None = None,
) -> tuple[TaskWorkflow, FakeScheduler]:
    assignment = MagicMock()
    assignment.task_id = _TASK_ID
    assignment.task = {
        'id': _TASK_ID, 'title': 'T', 'description': 'd', 'metadata': dict(metadata),
    }
    assignment.modules = list(modules)

    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.lock_depth = _LOCK_DEPTH
    config.project_root = tmp_path / 'proj'

    fs = scheduler if scheduler is not None else FakeScheduler()
    fs.task_data[_TASK_ID] = {'id': _TASK_ID, 'metadata': dict(metadata)}
    wf = TaskWorkflow(
        assignment=assignment, config=config, git_ops=MagicMock(),
        scheduler=fs, briefing=MagicMock(), mcp=MagicMock(),
    )
    assert wf.config.lock_depth == _LOCK_DEPTH
    wf.modules = list(modules)
    return wf, fs


def _persisted(fs: FakeScheduler) -> dict:
    (call,) = fs.update_task_calls
    payload = call[1]
    assert isinstance(payload, dict)
    return payload


@pytest.mark.asyncio
async def test_unchanged_lock_set_heals_wiped_metadata_files(tmp_path: Path):
    wf, fs = _make(
        tmp_path, metadata={'files': [], 'memory_hints': _HINTS},
        modules=_modules(_PLAN_FILES),
    )

    result = await wf._reconcile_plan_scope(list(_PLAN_FILES))

    assert result.applied
    assert fs.blast_radius_calls == []
    assert _persisted(fs) == {'files': _PLAN_FILES}
    assert wf.task['metadata']['files'] == _PLAN_FILES
    assert wf.task['metadata']['memory_hints'] == _HINTS


@pytest.mark.asyncio
async def test_unchanged_lock_set_heals_non_empty_but_divergent_files(tmp_path: Path):
    """The 5602 shape: a well-formed 4-file guess against a 6-file plan."""
    guess = ['src/a/x.py', 'src/a/y.py', 'src/b/z.py', 'docs/notes/guess.py']
    assert guess
    assert set(_modules(guess)) != set(_modules(_PLAN_FILES))
    wf, fs = _make(
        tmp_path, metadata={'files': guess, 'memory_hints': _HINTS},
        modules=_modules(_PLAN_FILES),
    )

    result = await wf._reconcile_plan_scope(list(_PLAN_FILES))

    assert result.applied
    assert fs.blast_radius_calls == []
    assert _persisted(fs)['files'] == _PLAN_FILES


@pytest.mark.asyncio
async def test_module_equivalent_metadata_is_not_rewritten(tmp_path: Path):
    subset = ['src/a/x.py', 'src/b/z.py', 'tests/c/test_x.py']
    assert set(_modules(subset)) == set(_modules(_PLAN_FILES))
    wf, fs = _make(
        tmp_path, metadata={'files': subset}, modules=_modules(_PLAN_FILES),
    )

    result = await wf._reconcile_plan_scope(list(_PLAN_FILES))

    assert result.applied
    assert fs.update_task_calls == []


@pytest.mark.asyncio
async def test_empty_plan_and_empty_metadata_writes_nothing(tmp_path: Path):
    assert _modules([]) == []
    wf, fs = _make(tmp_path, metadata={'files': []}, modules=[])

    result = await wf._reconcile_plan_scope([])

    assert result.applied
    assert fs.update_task_calls == []
    assert fs.blast_radius_calls == []


@pytest.mark.asyncio
async def test_module_change_still_routes_through_blast_radius_only(tmp_path: Path):
    held = _modules(['src/a/x.py'])
    assert set(held) != set(_modules(_PLAN_FILES))
    wf, fs = _make(tmp_path, metadata={'files': []}, modules=held)

    result = await wf._reconcile_plan_scope(list(_PLAN_FILES))

    assert result.applied
    assert [persist for _cur, _need, persist in fs.blast_radius_calls] == [_PLAN_FILES]
    assert fs.update_task_calls == []
    assert wf.modules == _modules(_PLAN_FILES)


@pytest.mark.asyncio
async def test_wiped_record_no_longer_trips_merge_entry_tripwire(tmp_path: Path):
    wiped = {'files': [], 'memory_hints': _HINTS}
    wf, fs = _make(tmp_path, metadata=wiped, modules=_modules(_PLAN_FILES))
    queue = EscalationQueue(tmp_path / 'escalations')
    wf.escalation_queue = queue
    wf.plan = {'files': list(_PLAN_FILES)}

    await wf._reconcile_plan_scope(list(_PLAN_FILES))
    fs.task_data[_TASK_ID] = {'id': _TASK_ID, 'metadata': _persisted(fs)}
    await wf._check_scope_invariant()

    assert queue.get_by_task(_TASK_ID) == []

    fs.task_data[_TASK_ID] = {'id': _TASK_ID, 'metadata': dict(wiped)}
    await wf._check_scope_invariant()

    (esc,) = queue.get_by_task(_TASK_ID)
    assert 'plan.files/metadata.files divergence detected' in esc.summary
    assert esc.suggested_action == SCOPE_DIVERGENCE_SUGGESTED_ACTION
    assert moot_class(esc, frozenset()) is MootClass.LANDING_KEYED


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [
    MetadataWriteFailed.unreachable(_TASK_ID, ConnectionError('fused-memory down')),
    MetadataWriteFailed.refused(
        _TASK_ID, {'error': 'refused', 'error_type': 'LockCharterViolation'},
    ),
], ids=['unreachable', 'refused'])
async def test_heal_write_failure_is_fail_open(
    tmp_path: Path, failure: MetadataWriteFailed,
):
    """A repair must never fail a plan; the MERGE-entry tripwire stays the backstop."""
    held = _modules(_PLAN_FILES)
    scheduler = FakeScheduler()
    scheduler.update_task_refusal = failure
    wf, _ = _make(tmp_path, metadata={'files': []}, modules=held, scheduler=scheduler)

    result = await wf._reconcile_plan_scope(list(_PLAN_FILES))

    assert result.applied
    assert wf.modules == held
    assert wf.task['metadata']['files'] == []


@pytest.mark.asyncio
async def test_scope_grant_on_a_diverged_record_writes_files_once(tmp_path: Path):
    wf, fs = _make(
        tmp_path, metadata={'files': [], 'memory_hints': _HINTS},
        modules=_modules(_PLAN_FILES),
    )
    wf.artifacts = TaskArtifacts(tmp_path / 'wt')
    wf.artifacts.init(_TASK_ID, 'T', 'd')

    result = await wf._set_task_scope(list(_PLAN_FILES))

    assert result.applied
    assert fs.blast_radius_calls == []
    assert _persisted(fs) == {'files': _PLAN_FILES}
    assert wf.task['metadata']['memory_hints'] == _HINTS


_RUN_TASK_ID = PLAN['task_id']
_FALLBACK_LOCK = [f'task-{_RUN_TASK_ID}']


class _ScopeRecordingStub(AgentStub):
    """AgentStub that records ``(lock set, metadata.files)`` as the workflow holds them at each implementer dispatch."""

    def __init__(self) -> None:
        super().__init__()
        self.workflow: TaskWorkflow | None = None
        self.implementer_scopes: list[tuple[list[str], list[str]]] = []

    async def invoke_agent(
        self, prompt: str, system_prompt: str, cwd: Path, *args, **kwargs,
    ) -> AgentResult:
        if self._detect_role(system_prompt) == 'implementer':
            assert self.workflow is not None
            metadata = self.workflow.task.get('metadata') or {}
            self.implementer_scopes.append(
                (sorted(self.workflow.modules), list(metadata.get('files') or [])),
            )
        return await super().invoke_agent(prompt, system_prompt, cwd, *args, **kwargs)


class _RecoveredPlanRun(WorkflowRun[FakeBriefing]):
    """A real run that adopts the shared confirmed PLAN as a crash-recovered plan, holding *held* with a blanked metadata.files."""

    def __init__(self, tmp_path: Path, monkeypatch, *, held: list[str]) -> None:
        self.stub = _ScopeRecordingStub()
        assignment = TaskAssignment(
            task_id=_RUN_TASK_ID,
            task={
                'id': _RUN_TASK_ID, 'title': 'X', 'description': 'Y', 'status': 'pending',
                'metadata': {'files': []}, 'dependencies': [],
            },
            modules=list(held),
        )
        super().__init__(
            tmp_path, monkeypatch, self.stub, FakeBriefing(), assignment,
            briefing=ReviewBriefing.DIFF_ONLY, router_enabled=False,
        )
        self.stub.workflow = self.workflow
        self.workflow.initial_plan = {**PLAN, '_session_id': 'old'}
        self.workflow.initial_plan_origin = 'recovered'

    def plan_modules(self) -> list[str]:
        return derive_modules(
            PLAN['files'], self.workflow.config.lock_depth, task_id=_RUN_TASK_ID,
        )


@pytest.mark.asyncio
class TestAnAdoptedRecoveredPlanReconcilesItsScope:
    @pytest.mark.defect('followup:3837:d4ce03bda9e151a4')
    async def test_a_cold_cache_acquires_the_plan_modules_before_the_round(
        self, tmp_path: Path, monkeypatch,
    ):
        run = _RecoveredPlanRun(tmp_path, monkeypatch, held=_FALLBACK_LOCK)

        outcome = await run.run()

        assert outcome == WorkflowOutcome.DONE
        first_locks, _files = run.stub.implementer_scopes[0]
        assert first_locks == sorted(run.plan_modules())
        assert run.scheduler.blast_radius_calls[0] == (
            _FALLBACK_LOCK, run.plan_modules(), PLAN['files'],
        )

    async def test_a_warm_cache_heals_the_blanked_record_before_the_round(
        self, tmp_path: Path, monkeypatch,
    ):
        held = list(PLAN['files'])
        run = _RecoveredPlanRun(tmp_path, monkeypatch, held=held)
        assert run.plan_modules() == held, 'root-level files are their own lock keys'

        outcome = await run.run()

        assert outcome == WorkflowOutcome.DONE
        assert run.scheduler.blast_radius_calls == []
        _locks, first_files = run.stub.implementer_scopes[0]
        assert first_files == PLAN['files']
        assert (_RUN_TASK_ID, {'files': PLAN['files']}) in run.scheduler.update_task_calls

    async def test_a_lock_conflict_requeues_before_any_round(
        self, tmp_path: Path, monkeypatch,
    ):
        run = _RecoveredPlanRun(tmp_path, monkeypatch, held=_FALLBACK_LOCK)
        run.scheduler.blast_radius_result = BlastRadiusResult(applied=False)

        report = await run.workflow.run()

        assert report.outcome == WorkflowOutcome.REQUEUED
        assert report.reason == 'plan_blast_radius_lock_conflict'
        assert report.phase == WorkflowState.PLAN
        assert report.requeue_cause is RequeueCause.MODULE_LOCK_CONFLICT
        assert run.stub.implementer_scopes == []
        assert 'pending' in run.scheduler.statuses[_RUN_TASK_ID]


_WIDENED_PLAN_FILES = [*PLAN['files'], WIDENED_ENTRY]


class _WidenedPlanStub(_ScopeRecordingStub):
    """The architect plans the shared PLAN plus an entry only a widened allowlist classifies as a file, which the implementer creates."""

    async def _architect(self, cwd: Path) -> AgentResult:
        result = await super()._architect(cwd)
        artifacts = agent_side_artifacts(cwd)
        artifacts.write_plan({**artifacts.read_plan(), 'files': list(_WIDENED_PLAN_FILES)})
        return result

    async def _implementer(self, cwd: Path) -> AgentResult:
        widened = cwd / WIDENED_ENTRY
        widened.parent.mkdir(parents=True, exist_ok=True)
        widened.write_text('widened\n')
        return await super()._implementer(cwd)


@pytest.mark.asyncio
async def test_a_record_an_allowlist_widening_made_stale_heals_at_the_plan_boundary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    """Task 3263: the record and the held locks omit an entry the old allowlist classified as a directory."""
    stale = strip_directory_locks(_WIDENED_PLAN_FILES)
    stub = _WidenedPlanStub()
    assignment = TaskAssignment(
        task_id=_RUN_TASK_ID,
        task={
            'id': _RUN_TASK_ID, 'title': 'X', 'description': 'Y', 'status': 'pending',
            'metadata': {'files': stale}, 'dependencies': [],
        },
        modules=stale,
    )
    run = WorkflowRun(
        tmp_path, monkeypatch, stub, FakeBriefing(), assignment,
        briefing=ReviewBriefing.DIFF_ONLY, router_enabled=False,
    )
    stub.workflow = run.workflow
    depth = run.workflow.config.lock_depth
    assert derive_modules(stale, depth, task_id=_RUN_TASK_ID) == stale, 'root-level files are their own lock keys'
    widen_allowlist(monkeypatch)
    plan_modules = derive_modules(_WIDENED_PLAN_FILES, depth, task_id=_RUN_TASK_ID)

    outcome = await run.run()

    assert outcome == WorkflowOutcome.DONE
    assert run.scheduler.blast_radius_calls == [(stale, plan_modules, _WIDENED_PLAN_FILES)]
    first_locks, _files = stub.implementer_scopes[0]
    assert first_locks == sorted(plan_modules)
