"""The dashboard, the stranded sweep's resolver and the dispatch gate give one verdict on the row the claimant lease writes (task 10941).

The resolver (TaskGroundTruth) is built over the process's real Scheduler. The
merge registry contributes only through the lease's ownership, so a shape whose
in-memory holds disagree with a stale row shows that the verdict comes from the
row alone. The sweep's applier is not built here: its process-local veto
(Harness._holds_task) deliberately leaves the held_past_the_stranded_ttl shape,
as test_recovered_merge_request_ownership.py::TestRecoveredRequestOwnsItsTask::
test_sweep_leaves_a_held_task_when_the_lease_stamp_fails pins.
"""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _orch_helpers import HermeticMcpSession
from dashboard.data.tasks import task_is_stranded
from shared.task_claimant import CLAIMANT_LIVENESS, compose_claimant_run_id

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.claimant_lease import ClaimantLease, Ownership, lease_claimant_run_id
from orchestrator.config import OrchestratorConfig
from orchestrator.merge_lane.types import InFlightMergeRegistry
from orchestrator.restored_hold import RestoredHoldKind
from orchestrator.scheduler import Scheduler
from orchestrator.task_ground_truth import TaskGroundTruth

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio]

TID = '7001'
_PAST_THE_STRANDED_TTL = CLAIMANT_LIVENESS.stranded_ttl + timedelta(minutes=1)


def _now() -> datetime:
    return datetime.now(UTC)


class _OneRowSession(HermeticMcpSession):
    """Holds TID's fused-memory row: ``get_task`` answers it and ``set_task_claimant`` writes its claim columns."""

    def __init__(self) -> None:
        super().__init__()
        self.row: dict[str, Any] = {
            'id': TID,
            'title': f'Task {TID}',
            'status': 'in-progress',
            'priority': 'medium',
            'dependencies': [],
            'metadata': {'files': ['lib.py']},
            'claimant_run_id': None,
            'heartbeat_at': None,
        }

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'get_task' and arguments.get('id') == TID:
            return self._envelope(json.dumps(self.row))
        if name == 'set_task_claimant' and arguments.get('id') == TID:
            self.row.update({k: v for k, v in arguments.items() if k in ('claimant_run_id', 'heartbeat_at')})
        return await super().call_tool(name, arguments, timeout)


@dataclass
class _Scene:
    """One process's in-memory holds over TID, and the row its claimant lease writes through the real Scheduler."""

    session: _OneRowSession
    scheduler: Scheduler
    registry: InFlightMergeRegistry
    requests: list[asyncio.Future] = field(default_factory=list)

    def lease(self, *, by_workflow: frozenset[str] = frozenset(), now: Callable[[], datetime] = _now) -> ClaimantLease:
        return ClaimantLease(
            rows=self.scheduler,
            ownership=lambda: Ownership(
                held=self.scheduler.held_task_ids() | self.registry.task_ids_in_flight(),
                by_workflow=by_workflow,
            ),
            identity=lambda: lease_claimant_run_id('run'),
            workflow_identity=lambda _task_id: None,
            interval_secs=CLAIMANT_LIVENESS.heartbeat_interval.total_seconds(),
            now=now,
        )

    def hold_a_recovered_request(self) -> None:
        request = asyncio.get_running_loop().create_future()
        self.requests.append(request)
        assert self.registry.acquire(TID, TID, request, request_id='req-1', source='recovery')
        assert self.scheduler.restore_hold(
            TID, ['lib.py'], reason='recovered merge request', kind=RestoredHoldKind.RECOVERED_REQUEST,
            attempt_origin=AttemptOrigin.RECOVERED_REQUEST,
        ).acquired


async def _live_workflow(scene: _Scene) -> None:
    scene.session.row.update(
        claimant_run_id=compose_claimant_run_id('run', 't-sess', os.getpid()),
        heartbeat_at=(_now() - _PAST_THE_STRANDED_TTL).isoformat(),
    )
    await scene.lease(by_workflow=frozenset({TID})).tick()


async def _recovered_merge_request(scene: _Scene) -> None:
    scene.hold_a_recovered_request()
    await scene.lease().reconcile()


async def _dead_process(scene: _Scene) -> None:
    stamped_at = _now() - _PAST_THE_STRANDED_TTL
    lease = ClaimantLease(
        rows=scene.scheduler,
        ownership=lambda: Ownership(held=frozenset({TID})),
        identity=lambda: lease_claimant_run_id('run'),
        workflow_identity=lambda _task_id: None,
        interval_secs=CLAIMANT_LIVENESS.heartbeat_interval.total_seconds(),
        now=lambda: stamped_at,
    )
    await lease.reconcile()
    await lease.stop()


async def _held_past_the_stranded_ttl(scene: _Scene) -> None:
    scene.hold_a_recovered_request()
    stamped_at = _now() - _PAST_THE_STRANDED_TTL
    lease = scene.lease(now=lambda: stamped_at)
    await lease.reconcile()
    await lease.stop()


@dataclass(frozen=True)
class _Verdicts:
    stranded: bool
    live_claimant: bool
    dispatched: bool


_LIVE = _Verdicts(stranded=False, live_claimant=True, dispatched=False)
_DEAD = _Verdicts(stranded=True, live_claimant=False, dispatched=True)

_SHAPES: list[tuple[Callable[[_Scene], Awaitable[None]], _Verdicts]] = [
    (_live_workflow, _LIVE),
    (_recovered_merge_request, _LIVE),
    (_dead_process, _DEAD),
    (_held_past_the_stranded_ttl, _DEAD),
]


@pytest.fixture
def scene(tmp_path: Path) -> Iterator[_Scene]:
    session = _OneRowSession()
    built = _Scene(
        session=session,
        scheduler=Scheduler(OrchestratorConfig(project_root=tmp_path / 'process'), mcp_session=session),
        registry=InFlightMergeRegistry(),
    )
    yield built
    for request in built.requests:
        request.cancel()


async def _resolver_sees_a_live_claimant(scene: _Scene, tmp_path: Path) -> bool:
    git_ops = MagicMock()
    for name in ('is_ancestor', 'resolve_branch_sha', 'find_merge_marker', 'find_task_citation_commit'):
        setattr(git_ops, name, AsyncMock(return_value=None))
    truth = TaskGroundTruth(
        git_ops, scene.scheduler, None, lambda tid: tmp_path / 'worktrees' / tid,
        now_fn=_now,
    )
    report = await truth.derive_truth(TID)
    return report.live_claimant is not None


async def _gate_dispatches(row: dict[str, Any], tmp_path: Path) -> bool:
    scheduler = Scheduler(
        OrchestratorConfig(project_root=tmp_path),
        mcp_session=HermeticMcpSession(tasks=[{**row, 'status': 'pending'}]),
    )
    scheduler.finish_startup()
    assignment = await scheduler.acquire_next()
    return assignment is not None and assignment.task_id == TID


@pytest.mark.parametrize(('shape', 'expected'), _SHAPES, ids=[shape.__name__.lstrip('_') for shape, _ in _SHAPES])
async def test_every_reader_gives_the_same_verdict_on_the_lease_written_row(
    shape: Callable[[_Scene], Awaitable[None]], expected: _Verdicts, scene: _Scene, tmp_path: Path,
):
    await shape(scene)
    row = dict(scene.session.row)

    verdicts = _Verdicts(
        stranded=task_is_stranded(row, _now()),
        live_claimant=await _resolver_sees_a_live_claimant(scene, tmp_path),
        dispatched=await _gate_dispatches(row, tmp_path),
    )

    assert verdicts == expected, row
