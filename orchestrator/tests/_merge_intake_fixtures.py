"""A standalone MergeIntake and its requests, for tests that drive the intake directly.

Imported by bare module name (``from _merge_intake_fixtures import ...``),
as the other ``_``-prefixed helpers here are. The intake is built from its
public constructor over a plain queue, with no merge worker behind it. Its
lifecycle is a ``RecordingLifecycle``: the intake's lifecycle port over a
plain registry, which records every hop it was asked for.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from shared.branch_names import QueuedBranch

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.halt import HaltState
from orchestrator.merge_lane.intake import MERGE_LANES
from orchestrator.merge_lane.intake_buffers import IntakeLifecycle, MergeIntake
from orchestrator.merge_lane.types import ItemLifecycleState, MergeRequest

__all__ = ['INTAKE_GIT', 'RecordingLifecycle', 'build_intake', 'fresh_request', 'settled']

INTAKE_GIT = GitConfig(
    main_branch='main', branch_prefix='task/', worktree_dir='.worktrees',
    push_after_advance=False,
)


class RecordingLifecycle:
    """The lifecycle port over a plain registry, recording every hop it was asked for."""

    def __init__(self) -> None:
        self.states: dict[str, ItemLifecycleState] = {}
        self.live: dict[str, MergeRequest] = {}
        self.hops: list[tuple[str, ItemLifecycleState, ItemLifecycleState]] = []

    def current(self, request_id: str) -> ItemLifecycleState | None:
        return self.states.get(request_id)

    def register(self, request: MergeRequest, initial: ItemLifecycleState) -> str:
        assert request.request_id not in self.states, request.request_id
        self.states[request.request_id] = initial
        self.live[request.request_id] = request
        return request.request_id

    def advance_if_at(
        self, request_id: str, from_state: ItemLifecycleState, to_state: ItemLifecycleState,
        *, live_obj: MergeRequest | None = None,
    ) -> bool:
        if self.states.get(request_id) != from_state:
            return False
        self.note_transition(request_id, from_state, to_state, live_obj=live_obj)
        return True

    def note_transition(
        self, request_id: str, from_state: ItemLifecycleState, to_state: ItemLifecycleState,
        *, live_obj: MergeRequest | None = None,
    ) -> None:
        self.hops.append((request_id, from_state, to_state))
        self.states[request_id] = to_state
        if live_obj is not None:
            self.live[request_id] = live_obj

    def live_request(self, request_id: str) -> MergeRequest | None:
        return self.live.get(request_id)

    def retire(self, request_id: str) -> None:
        current = self.states.get(request_id)
        if current is not None and current != ItemLifecycleState.TERMINAL:
            self.note_transition(request_id, current, ItemLifecycleState.TERMINAL)
        self.live.pop(request_id, None)

    def port(self) -> IntakeLifecycle:
        return IntakeLifecycle(
            current=self.current,
            register=self.register,
            advance_if_at=self.advance_if_at,
            note_transition=self.note_transition,
            live_request=self.live_request,
        )


def build_intake(
    tmp_path: Path, lifecycle: RecordingLifecycle, *,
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
        is_chain_reserved=lambda request_id: False,
        is_in_scan=lambda request_id: False,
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
