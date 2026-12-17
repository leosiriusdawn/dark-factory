"""``merge_request`` intake resolves a submitted branch name to its real ref.

Task 4841.  A branch outside the ``task/`` namespace (``docs/...``) was paired
as ``task/docs/...``, a ref that does not exist: the enqueued request named the
wrong ref, its snapshot_tip was lost, and the already_merged fast path never
saw the branch.  These are WIRING tests over the intake; the probe order itself
is pinned in shared/tests/test_branch_names.py and the resolver in
orchestrator/tests/test_merge_lane_branch_resolution.py.

The harness mirrors escalation/tests/test_merge_request_lane.py, re-declared
locally rather than imported from another test file.
"""
from __future__ import annotations

import asyncio
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _merge_tool_calls import call_merge_request
from shared.task_read import TaskFound

from escalation.queue import EscalationQueue
from escalation.server import create_server

try:
    from orchestrator.config import OrchestratorConfig  # type: ignore[reportMissingImports]
    from orchestrator.merge_lane.types import MergeOutcome
    from orchestrator.merge_lane.worker import InFlightMergeRegistry
    _ORCHESTRATOR_AVAILABLE = True
except ImportError:
    _ORCHESTRATOR_AVAILABLE = False
    OrchestratorConfig: Any = None  # type: ignore[assignment,misc]
    InFlightMergeRegistry: Any = None  # type: ignore[assignment,misc]
    MergeOutcome: Any = None  # type: ignore[assignment,misc]


pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(
        not _ORCHESTRATOR_AVAILABLE, reason='orchestrator package not installed'
    ),
    pytest.mark.medium,
]

_DOCS_BRANCH = 'docs/fallback-soundness-evidence'
_TIP = 'd' * 40


def _git_ops(tmp_path: Path, refs: dict[str, str], *, on_main: bool) -> types.SimpleNamespace:
    """A git_ops stub whose ``resolve_branch_sha`` answers only for *refs*.

    ``project_root`` exists but is no git repo, so the patch-id backstop's
    ``git cherry`` fails open and only ``is_ancestor`` decides the fast path.
    """
    repo = tmp_path / 'repo'
    repo.mkdir(parents=True, exist_ok=True)
    return types.SimpleNamespace(
        resolve_branch_sha=AsyncMock(side_effect=refs.get),
        is_ancestor=AsyncMock(return_value=on_main),
        find_inflight_merge_worktree=AsyncMock(return_value=None),
        project_root=repo,
    )


async def _submit(
    tmp_path: Path, git_ops: types.SimpleNamespace, *, task_id: str, branch: str,
) -> tuple[dict[str, Any], list]:
    """Submit one merge request and capture the ``MergeRequest`` the queue saw."""
    harness = types.SimpleNamespace(
        git_ops=git_ops,
        scheduler=types.SimpleNamespace(read_task=AsyncMock(return_value=TaskFound({'metadata': {}}))),
    )
    mq: asyncio.Queue = asyncio.Queue()
    server = create_server(
        EscalationQueue(tmp_path / 'esc'),
        merge_queue=mq,
        orch_config=OrchestratorConfig(project_root=tmp_path / 'repo'),
        harness=harness,
        merge_inflight_registry=InFlightMergeRegistry(),
    )
    captured: list = []

    async def _worker():
        req = await mq.get()
        captured.append(req)
        req.result.set_result(MergeOutcome('done', reason='test worker'))

    worker_task = asyncio.create_task(_worker())
    try:
        result = await asyncio.wait_for(
            call_merge_request(
                server,
                task_id=task_id,
                branch=branch,
                worktree=str(tmp_path / 'wt'),
                wait_secs=5,
            ),
            timeout=5.0,
        )
    finally:
        if not captured:
            worker_task.cancel()
    if captured:
        await worker_task
    return result, captured


class TestNonTaskBranchIntake:
    async def test_docs_branch_enqueues_its_real_ref_and_tip(self, tmp_path: Path):
        git_ops = _git_ops(tmp_path, {_DOCS_BRANCH: _TIP}, on_main=False)

        _, captured = await _submit(tmp_path, git_ops, task_id='docs-x', branch=_DOCS_BRANCH)

        assert captured, 'nothing was enqueued'
        assert captured[0].branch.full_name == _DOCS_BRANCH
        assert captured[0].branch.bare_id == _DOCS_BRANCH
        assert captured[0].snapshot_tip == _TIP

    async def test_landed_docs_branch_takes_the_already_merged_fast_path(
        self, tmp_path: Path,
    ):
        git_ops = _git_ops(tmp_path, {_DOCS_BRANCH: _TIP}, on_main=True)

        result, captured = await _submit(tmp_path, git_ops, task_id='docs-x', branch=_DOCS_BRANCH)

        assert result['status'] == 'already_merged', result
        assert result['commit'] == _TIP
        assert captured == []


class TestTaskBranchIntake:
    async def test_bare_task_id_still_enqueues_its_prefixed_ref(self, tmp_path: Path):
        git_ops = _git_ops(tmp_path, {'task/4841': _TIP}, on_main=False)

        _, captured = await _submit(tmp_path, git_ops, task_id='4841', branch='4841')

        assert captured, 'nothing was enqueued'
        assert captured[0].branch.full_name == 'task/4841'
        assert captured[0].branch.bare_id == '4841'
        assert captured[0].snapshot_tip == _TIP
