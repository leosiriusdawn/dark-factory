"""The dashboard, the stranded sweep and the dispatch gate give one verdict on the row the claimant lease writes (task 10941).

Each reader is handed only the row, so the row alone must carry the verdict.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _claimant_lease_doubles import FakeClaimantRows
from _orch_helpers import HermeticMcpSession
from dashboard.data.tasks import task_is_stranded
from shared.task_claimant import CLAIMANT_LIVENESS, compose_claimant_run_id

from orchestrator.claimant_lease import ClaimantLease, Ownership, lease_claimant_run_id
from orchestrator.config import OrchestratorConfig
from orchestrator.merge_lane.types import InFlightMergeRegistry
from orchestrator.scheduler import Scheduler
from orchestrator.task_ground_truth import TaskGroundTruth

pytestmark = [pytest.mark.usefixtures('code_default_config'), pytest.mark.asyncio]

TID = '7001'
_PAST_THE_STRANDED_TTL = CLAIMANT_LIVENESS.stranded_ttl + timedelta(minutes=1)


def _now() -> datetime:
    return datetime.now(UTC)


def _lease(
    rows: FakeClaimantRows, ownership: Callable[[], Ownership], now: Callable[[], datetime] = _now,
) -> ClaimantLease:
    return ClaimantLease(
        rows=rows,
        ownership=ownership,
        identity=lambda: lease_claimant_run_id('run'),
        interval_secs=CLAIMANT_LIVENESS.heartbeat_interval.total_seconds(),
        now=now,
    )


async def _live_workflow(rows: FakeClaimantRows) -> None:
    rows.rows[TID] = {
        'claimant_run_id': compose_claimant_run_id('run', 't-sess', os.getpid()),
        'heartbeat_at': (_now() - _PAST_THE_STRANDED_TTL).isoformat(),
    }
    lease = _lease(rows, lambda: Ownership(held=frozenset(), by_workflow=frozenset({TID})))
    await lease.tick()


async def _recovered_merge_request(rows: FakeClaimantRows) -> None:
    registry = InFlightMergeRegistry()
    request = asyncio.get_running_loop().create_future()
    assert registry.acquire(TID, TID, request, request_id='req-1', source='recovery')
    lease = _lease(rows, lambda: Ownership(held=registry.task_ids_in_flight()))
    try:
        await lease.reconcile()
    finally:
        request.cancel()


async def _dead_process(rows: FakeClaimantRows) -> None:
    stamped_at = _now() - _PAST_THE_STRANDED_TTL
    lease = _lease(rows, lambda: Ownership(held=frozenset({TID})), now=lambda: stamped_at)
    await lease.reconcile()
    await lease.stop()


@dataclass(frozen=True)
class _Verdicts:
    stranded: bool
    live_claimant: bool
    dispatched: bool


_LIVE = _Verdicts(stranded=False, live_claimant=True, dispatched=False)
_DEAD = _Verdicts(stranded=True, live_claimant=False, dispatched=True)

_SHAPES: list[tuple[Callable[[FakeClaimantRows], Awaitable[None]], _Verdicts]] = [
    (_live_workflow, _LIVE),
    (_recovered_merge_request, _LIVE),
    (_dead_process, _DEAD),
]


def _row(rows: FakeClaimantRows) -> dict[str, Any]:
    return {
        'id': TID,
        'title': f'Task {TID}',
        'status': 'in-progress',
        'priority': 'medium',
        'dependencies': [],
        'metadata': {'files': ['lib.py']},
        'claimant_run_id': None,
        'heartbeat_at': None,
        **rows.rows.get(TID, {}),
    }


async def _sweep_sees_a_live_claimant(row: dict[str, Any], tmp_path: Path) -> bool:
    git_ops = MagicMock()
    for name in ('is_ancestor', 'resolve_branch_sha', 'find_merge_marker', 'find_task_citation_commit'):
        setattr(git_ops, name, AsyncMock(return_value=None))
    scheduler = MagicMock()
    scheduler.is_actively_held = MagicMock(return_value=False)
    scheduler.get_task = AsyncMock(return_value=row)
    truth = TaskGroundTruth(
        git_ops, scheduler, None, lambda tid: tmp_path / 'worktrees' / tid,
        now_fn=_now, merge_requests=None,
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
    shape: Callable[[FakeClaimantRows], Awaitable[None]], expected: _Verdicts, tmp_path: Path,
):
    rows = FakeClaimantRows()
    await shape(rows)
    row = _row(rows)

    verdicts = _Verdicts(
        stranded=task_is_stranded(row, _now()),
        live_claimant=await _sweep_sees_a_live_claimant(row, tmp_path),
        dispatched=await _gate_dispatches(row, tmp_path),
    )

    assert verdicts == expected, row
