"""A dispatch that resumes straight to MERGE reconciles its plan scope before the merge-entry tripwire (task 3263).

``workflow.py::TaskWorkflow._resume_merge_retry_if_pending`` and
``workflow.py::TaskWorkflow._resume_rejoin_if_stamped`` skip the plan boundary.
A ``metadata.files`` written by ``shared.locking.strip_directory_locks`` under a
narrower ``FILE_EXTENSIONS`` omits a plan entry the widened list classifies as
a file, so the held locks, derived from that record, no longer cover the plan.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import shared.locking
from _rejoin_workflow_rig import RejoinWorkflowRig
from _workflow_helpers import FakeMetadataBackend, _init_git_repo, wire_metadata_backend
from shared.locking import is_file_path, strip_directory_locks
from shared.merge_rejoin_record import (
    MERGE_REJOIN_METADATA_KEY,
    MergeRejoinRecord,
    RejoinKind,
    RejoinStamp,
)
from shared.merge_retry_pending import MERGE_RETRY_PENDING_KEY

from orchestrator.module_charter import derive_modules
from orchestrator.requeue_cause import RequeueCause
from orchestrator.workflow import WorkflowOutcome

pytestmark = pytest.mark.medium

LOCK_DEPTH = 2
WIDENED_EXTENSION = 'widened'
WIDENED_ENTRY = 'tests/infra/run-all-classification.widened'
WIDENED_MODULE = 'tests/infra'
PLAN_FILES = ['pkg/src/pkg/mod.py', WIDENED_ENTRY]
DIVERGENCE = 'plan.files/metadata.files divergence detected'


def merge_retry_entry(head: str) -> dict:
    return {MERGE_RETRY_PENDING_KEY: {
        'branch_head': head, 'base_sha': 'x', 'resolved_at': '2026-12-26T00:00:00+00:00',
    }}


def rejoin_entry(head: str) -> dict:
    stamp = RejoinStamp(
        request_id='mr-3263abcd', outcome_kind=RejoinKind.CONTENT_CONFLICT,
        reason='conflict with main', tip=head, stamped_at='2026-12-26T10:00:00+00:00',
        files=tuple(PLAN_FILES),
    )
    return {MERGE_REJOIN_METADATA_KEY: MergeRejoinRecord(count=1, stamp=stamp).to_metadata()}


ENTRIES = [
    pytest.param(merge_retry_entry, id='merge_retry_pending'),
    pytest.param(rejoin_entry, id='merge_rejoin'),
]


def widen_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        shared.locking, 'FILE_EXTENSIONS', shared.locking.FILE_EXTENSIONS | {WIDENED_EXTENSION},
    )
    assert is_file_path(WIDENED_ENTRY)


class _Scene(RejoinWorkflowRig):
    """A stamped row whose ``metadata.files`` the real sanitizer wrote under the current allowlist."""

    def __init__(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *,
        entry: Callable[[str], dict], grants: bool,
    ) -> None:
        worktree = tmp_path / 'wt'
        _init_git_repo(worktree)
        super().__init__(
            worktree=worktree, project_root=tmp_path / 'proj',
            escalations_dir=tmp_path / 'escalations', monkeypatch=monkeypatch,
            task_files=PLAN_FILES,
        )
        assert not is_file_path(WIDENED_ENTRY)
        self.row_files = strip_directory_locks(PLAN_FILES)
        self.wf.modules = derive_modules(self.row_files, LOCK_DEPTH)
        self.artifacts.write_plan({
            'task_id': self.wf.task_id, 'title': 'T', 'files': list(PLAN_FILES), 'steps': [],
        })
        self.entry = entry(self.head)
        metadata = {'files': list(self.row_files), **self.entry}
        self.wf.task['metadata'] = dict(metadata)
        self.backend = FakeMetadataBackend(lock_depth=LOCK_DEPTH)
        scheduler = self.wf.scheduler
        assert isinstance(scheduler, MagicMock)
        wire_metadata_backend(scheduler, self.backend, seed=metadata, grants=grants)

    def escalation_summaries(self) -> list[str]:
        return [esc.summary for esc in self.escalations.get_by_task(self.wf.task_id)]


SceneFactory = Callable[..., _Scene]


@pytest.fixture(params=ENTRIES)
def make_scene(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> SceneFactory:
    def _factory(*, grants: bool) -> _Scene:
        return _Scene(tmp_path, monkeypatch, entry=request.param, grants=grants)
    return _factory


@pytest.mark.asyncio
class TestARecordTheCurrentAllowlistWrote:
    async def test_it_merges_with_the_unlisted_entry_still_omitted(self, make_scene: SceneFactory):
        scene = make_scene(grants=True)

        outcome = await scene.run()

        assert outcome == WorkflowOutcome.DONE
        assert scene.escalation_summaries() == []
        assert len(scene.requests) == 1
        assert scene.backend.blast_radius_calls == []
        assert WIDENED_ENTRY not in scene.backend.blob['files']


@pytest.mark.asyncio
class TestARecordAnAllowlistWideningMadeStale:
    async def test_the_resume_takes_the_missing_lock_and_merges(
        self, make_scene: SceneFactory, monkeypatch: pytest.MonkeyPatch,
    ):
        scene = make_scene(grants=True)
        widen_allowlist(monkeypatch)

        outcome = await scene.run()

        assert scene.escalation_summaries() == []
        assert outcome == WorkflowOutcome.DONE
        ((_held, needed, persisted),) = scene.backend.blast_radius_calls
        assert WIDENED_MODULE in needed
        assert persisted == PLAN_FILES
        assert len(scene.requests) == 1

    async def test_a_lock_conflict_requeues_without_merging(
        self, make_scene: SceneFactory, monkeypatch: pytest.MonkeyPatch,
    ):
        scene = make_scene(grants=False)
        widen_allowlist(monkeypatch)

        outcome = await scene.run()

        assert [s for s in scene.escalation_summaries() if DIVERGENCE in s] == []
        assert outcome == WorkflowOutcome.REQUEUED
        assert scene.report.requeue_cause is RequeueCause.MODULE_LOCK_CONFLICT
        assert scene.requests == []


@pytest.mark.asyncio
async def test_a_lock_conflict_keeps_the_merge_retry_obligation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
):
    scene = _Scene(tmp_path, monkeypatch, entry=merge_retry_entry, grants=False)
    widen_allowlist(monkeypatch)

    await scene.run()

    assert scene.backend.blob.get(MERGE_RETRY_PENDING_KEY) == scene.entry[MERGE_RETRY_PENDING_KEY]
