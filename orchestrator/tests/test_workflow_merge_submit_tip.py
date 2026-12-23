"""A workflow merge request carries its branch tip (task 10465, Part A).

``TaskWorkflow._submit_to_merge_queue`` reads the worktree HEAD once, after the
task-1923 rebind, and passes it as ``MergeRequest.snapshot_tip``.  Every test
here drives that real submit path over a real git repo and the harness's own
journaled queue, then reads public observables: the queued request, the
``merge_queued`` / ``merge_finalized`` / ``merge_deduplicated`` events, the
merge journal, and the in-flight registry after restart recovery.

The restart shape these pin is the 2026-11-14 finding: a recovered workflow
record carried no tip, so a re-run workflow could not classify against the
recovered slot and enqueued a twin beside it, and the MCP door's C3 gate
deduplicated blind onto it.  Slots the workflow itself acquires still carry no
tip (task 6515 / plans/one-merge-request-per-task-prd.md D7).
"""

from __future__ import annotations

import asyncio
import contextlib
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _git_fixtures import seed_repo
from _orch_helpers import pydantic_spec, wait_responsive
from _poll_responsive import poll_responsive
from _recording_event_store import _RecordingEventStore
from _workflow_helpers import _make_git_ops

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import intake, tip_relation
from orchestrator.merge_lane.queue_store import (
    JournaledMergeQueue,
    MergeQueueStore,
    recover_pending_merges,
)
from orchestrator.merge_lane.types import (
    InFlightMergeRegistry,
    MergeOutcome,
    MergeRequest,
    QueuedBranch,
)
from orchestrator.workflow import TaskWorkflow
from orchestrator.workflow_types import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

TASK = '7'
FULL_BRANCH = f'task/{TASK}'


# ---------------------------------------------------------------------------
# Real-git scene
# ---------------------------------------------------------------------------


async def _git(cwd: Path, *args: str) -> str:
    proc = await asyncio.create_subprocess_exec(
        'git', *args, cwd=cwd,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    assert proc.returncode == 0, f'git {args} failed: {err.decode()}'
    return out.decode().strip()


async def _commit(cwd: Path, name: str) -> str:
    (cwd / f'{name}.txt').write_text(f'{name}\n')
    await _git(cwd, 'add', f'{name}.txt')
    await _git(cwd, 'commit', '-q', '-m', name)
    return await _git(cwd, 'rev-parse', 'HEAD')


class _Scene:
    """A repo with main, plus a task/<id> worktree one commit ahead of it."""

    def __init__(self, repo: Path, worktree: Path, journal: Path) -> None:
        self.repo = repo
        self.worktree = worktree
        self.journal = journal
        self.git_ops: GitOps = _make_git_ops(repo)
        self.config = _spec_config(repo)
        self.events = _RecordingEventStore()

    async def head(self) -> str:
        return await _git(self.worktree, 'rev-parse', 'HEAD')

    async def rebase_onto_newer_main(self, name: str) -> str:
        await _commit(self.repo, name)
        await _git(self.worktree, 'rebase', '-q', 'main')
        return await self.head()

    def queue(self, store: MergeQueueStore | None = None) -> JournaledMergeQueue:
        return JournaledMergeQueue(store or MergeQueueStore(self.journal))

    def workflow(
        self, queue: asyncio.Queue, registry: InFlightMergeRegistry,
    ) -> TaskWorkflow:
        assignment = MagicMock()
        assignment.task_id = TASK
        assignment.task = {'id': TASK, 'title': 'T', 'description': 'd'}
        assignment.modules = []
        wf = TaskWorkflow(
            assignment=assignment,
            config=self.config,
            git_ops=self.git_ops,
            scheduler=MagicMock(),
            briefing=MagicMock(),
            mcp=MagicMock(),
            merge_queue=queue,
            merge_inflight_registry=registry,
        )
        wf.worktree = self.worktree
        wf.plan = {}
        wf.event_store = self.events
        return wf

    async def recover(
        self, registry: InFlightMergeRegistry,
    ) -> tuple[dict, JournaledMergeQueue]:
        """Recover the journal into *registry* and a fresh queue, as a restart does."""
        store = MergeQueueStore(self.journal)
        queue = self.queue(store)
        report = await recover_pending_merges(
            store, queue, self.git_ops, self.config, self.events,
            main_branch='main', branch_prefix='task/',
            registry=registry,
            enqueue_merge_request=intake.enqueue_merge_request,
            select_recovery_winner=tip_relation.select_recovery_winner,
        )
        return report, queue

    def dedup_count(self) -> int:
        return sum(
            1 for kind, fields in self.events.events
            if kind == 'merge_deduplicated' and fields['data'].get('source') == 'workflow'
        )

    def event_data(self, kind: str) -> list[dict]:
        return [fields['data'] for k, fields in self.events.events if k == kind]


def _spec_config(repo: Path) -> MagicMock:
    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.git.branch_prefix = 'task/'
    config.git.main_branch = 'main'
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.max_review_cycles = 2
    config.max_amendment_rounds = 1
    config.lock_depth = 2
    config.steward_completion_timeout = 300.0
    config.project_root = repo
    config.narrow_merge_gate.enabled = False  # intake reads no git to pick a lane
    return config


def _git_sync(cwd: Path, *args: str) -> None:
    subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def scene(tmp_path: Path) -> _Scene:
    repo = seed_repo(tmp_path / 'repo')
    (repo / '.git' / 'info' / 'exclude').write_text('.worktrees/\n')
    worktree = repo / '.worktrees' / TASK
    _git_sync(repo, 'worktree', 'add', '-q', '-b', FULL_BRANCH, str(worktree), 'main')
    (worktree / 'task-work.txt').write_text('task-work\n')
    _git_sync(worktree, 'add', 'task-work.txt')
    _git_sync(worktree, 'commit', '-q', '-m', 'task-work')
    return _Scene(repo, worktree, tmp_path / 'merge_queue.json')


# ---------------------------------------------------------------------------
# The one route into the workflow's private submit
# ---------------------------------------------------------------------------


@contextlib.asynccontextmanager
async def _submitting(wf: TaskWorkflow) -> AsyncIterator[asyncio.Task[WorkflowOutcome]]:
    """Run the workflow's submit as a task; cancel it on exit if still parked.

    A submit cancelled while parked on its future leaves its journal record in
    place (queue_store.py::survives_restart: the future itself is not settled).
    """
    task = asyncio.create_task(wf._submit_to_merge_queue(TASK, merge_phase=True))
    try:
        yield task
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def _queued(queue: asyncio.Queue, n: int, label: str) -> None:
    await poll_responsive(lambda: queue.qsize() == n, label=label)


def _take(queue: asyncio.Queue) -> MergeRequest:
    req = queue.get_nowait()
    assert isinstance(req, MergeRequest)
    return req


def _workflow_waiter_attached(registry: InFlightMergeRegistry) -> bool:
    entry = registry.entry(TASK)
    return entry is not None and any(w.source == 'workflow' for w in entry.waiters)


async def _submit_and_park(scene: _Scene) -> None:
    """Workflow #1 submits (journaled at put), then is cancelled while parked."""
    queue = scene.queue()
    async with _submitting(scene.workflow(queue, InFlightMergeRegistry())):
        await _queued(queue, 1, 'workflow #1 request queued')


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


async def test_workflow_submit_records_branch_tip_on_merge_queued_and_merge_finalized(
    scene: _Scene,
) -> None:
    head = await scene.head()
    queue = scene.queue()
    async with _submitting(scene.workflow(queue, InFlightMergeRegistry())) as task:
        await _queued(queue, 1, 'request queued')
        req = _take(queue)

        assert req.snapshot_tip == head
        assert [d['head_sha'] for d in scene.event_data('merge_queued')] == [head]
        journaled = MergeQueueStore(scene.journal).load()
        assert [r.snapshot_tip for r in journaled] == [head]

        main_sha = await _git(scene.repo, 'rev-parse', 'main')
        req.result.set_result(MergeOutcome('done', merge_sha=main_sha))
        outcome = await wait_responsive(task, label='submit returns after done')
    assert outcome is WorkflowOutcome.DONE
    finalized = await poll_responsive(
        lambda: scene.event_data('merge_finalized'), label='merge_finalized emitted',
    )
    assert [d['snapshot_tip'] for d in finalized] == [head]


async def test_rerun_submit_at_same_tip_joins_the_journal_recovered_request(
    scene: _Scene,
) -> None:
    head = await scene.head()
    await _submit_and_park(scene)

    registry = InFlightMergeRegistry()
    report, queue = await scene.recover(registry)
    entry = registry.entry(TASK)
    assert entry is not None and entry.snapshot_tip == head, (
        'the recovered workflow slot must carry the journaled submit tip'
    )

    async with _submitting(scene.workflow(queue, registry)) as task:
        await poll_responsive(
            lambda: _workflow_waiter_attached(registry), label='workflow #2 attached',
        )
        assert queue.qsize() == 1, 'a re-run at the same tip must not enqueue a twin'
        assert scene.dedup_count() == 1

        [recovered] = report['requests']
        recovered.result.set_result(MergeOutcome('done', merge_sha=head))
        outcome = await wait_responsive(task, label='workflow #2 returns')
    assert outcome is WorkflowOutcome.DONE


async def test_rerun_submit_after_rebase_onto_newer_main_resnapshots_and_joins(
    scene: _Scene,
) -> None:
    t1 = await scene.head()
    await _submit_and_park(scene)

    registry = InFlightMergeRegistry()
    _report, queue = await scene.recover(registry)
    entry = registry.entry(TASK)
    assert entry is not None and entry.snapshot_tip == t1

    t2 = await scene.rebase_onto_newer_main('main-advance')
    async with _submitting(scene.workflow(queue, registry)):
        await poll_responsive(
            lambda: _workflow_waiter_attached(registry), label='workflow #2 attached',
        )
        entry = registry.entry(TASK)
        assert entry is not None and entry.snapshot_tip == t2, 'RESNAPSHOT to the rebased tip'
        assert queue.qsize() == 1, 'a post-rebase re-run must not enqueue a twin'
        assert scene.dedup_count() == 1


async def test_recovery_keeps_the_rebased_workflow_record_of_a_twin_pair(
    scene: _Scene,
) -> None:
    store = MergeQueueStore(scene.journal)
    queue = scene.queue(store)

    async with _submitting(scene.workflow(queue, InFlightMergeRegistry())):
        await _queued(queue, 1, 'request #1 queued')
        t2 = await scene.rebase_onto_newer_main('main-advance')
        async with _submitting(scene.workflow(queue, InFlightMergeRegistry())):
            await _queued(queue, 2, 'request #2 queued')
            _req1, req2 = _take(queue), _take(queue)

    registry = InFlightMergeRegistry()
    report, recovered_queue = await scene.recover(registry)

    assert (report['recovered'], report['coalesced']) == (1, 1)
    entry = registry.entry(TASK)
    assert entry is not None
    assert entry.request_id == req2.request_id
    assert entry.snapshot_tip == t2
    assert [_take(recovered_queue).request_id] == [req2.request_id]


async def test_mcp_submit_ahead_of_a_recovered_workflow_request_replaces_it(
    scene: _Scene,
) -> None:
    await _submit_and_park(scene)
    registry = InFlightMergeRegistry()
    report, queue = await scene.recover(registry)
    [recovered] = report['requests']

    t2 = await _commit(scene.worktree, 'more-work')
    mcp_req = MergeRequest(
        task_id=TASK,
        branch=QueuedBranch.parse(TASK, 'task/'),
        worktree=scene.worktree,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=scene.config,
        result=asyncio.get_running_loop().create_future(),
        lane='normal',
        snapshot_tip=t2,
    )
    result = await intake.dedupe_merge_request(
        queue, mcp_req, scene.events, registry, None, classifier_git_ops=scene.git_ops,
    )

    assert result.dispatched is True
    assert result.in_flight is False
    entry = registry.entry(TASK)
    assert entry is not None and entry.request_id == mcp_req.request_id
    assert recovered.result.cancelled()
