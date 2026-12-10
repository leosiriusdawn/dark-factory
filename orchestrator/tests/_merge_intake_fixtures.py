"""A standalone MergeIntake and its requests, for tests that drive the intake directly.

Imported by bare module name (``from _merge_intake_fixtures import ...``),
as the other ``_``-prefixed helpers here are. The intake is built from its
public constructor over a plain queue, with no merge worker behind it. Its
lifecycle is any object with the recording lifecycle's ``port()`` and
``retire``.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Protocol

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.intake_buffers import IntakeLifecycle, MergeIntake
from orchestrator.merge_lane.types import MergeRequest, QueuedBranch

__all__ = ['INTAKE_GIT', 'LifecycleDouble', 'build_intake', 'fresh_request', 'settled']

INTAKE_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)


class LifecycleDouble(Protocol):
    def port(self) -> IntakeLifecycle: ...

    def retire(self, request_id: str) -> None: ...


def build_intake(
    tmp_path: Path, lifecycle: LifecycleDouble, *,
    finalized_sink: Any = None, merge_store: Any = None,
) -> MergeIntake:
    git_ops = GitOps(INTAKE_GIT, tmp_path)
    sink_kwarg = {} if finalized_sink is None else {'finalized_sink': finalized_sink}
    return MergeIntake(
        queue=asyncio.Queue(),
        lanes=MERGE_LANES,
        lifecycle=lifecycle.port(),
        halt=HaltState(MERGE_LANES, on_resume=lambda: None),
        admission_halted=lambda: False,
        merge_store=merge_store,
        event_store=EventStore(db_path=tmp_path / 'intake.db', run_id='finalized-sink'),
        escalation_queue=None,
        git_ops=lambda: git_ops,
        frozen_requests=lambda: (),
        frozen_prefix_tip=lambda sha: sha,
        retire_item=lifecycle.retire,
        assert_merger_owns=lambda structure: None,
        is_reserved=lambda request_id: False,
        **sink_kwarg,
    )


def fresh_request(root: Path, task_id: str) -> MergeRequest:
    return MergeRequest(
        task_id=task_id,
        branch=QueuedBranch.parse(task_id, INTAKE_GIT.branch_prefix),
        worktree=root,
        pre_rebased=False,
        task_files=None,
        module_configs=[],
        config=OrchestratorConfig(project_root=root),
        result=asyncio.get_running_loop().create_future(),
        snapshot_tip='b' * 40,
    )


async def settled() -> None:
    """Let the loop run the done-callbacks a settled future scheduled."""
    for _ in range(3):
        await asyncio.sleep(0)
